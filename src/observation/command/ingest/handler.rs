use super::command::{Command, DetectorReadiness, IngestResult};
use crate::{
    Error,
    observation::{
        entity::{
            context_history::context_history::ContextValue,
            instrument::instrument::{
                FeedInput, InstrumentKey, InstrumentState, Quality, SourceChannel,
                TRADE_CACHE_LIMIT,
            },
            market_event::market_event::{MarketData, MarketVenue, UpdateKind},
            research::research::{
                Activation, DecisionSource, ResearchFacts, ResearchObservation, ResearchProfile,
                ResearchState,
            },
            signal::signal::Detector,
        },
        service::{context, flow, impact},
    },
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub struct Handler {
    instruments: Mutex<HashMap<InstrumentKey, Arc<Mutex<InstrumentState>>>>,
    research_profiles: HashMap<InstrumentKey, ResearchProfile>,
}

impl Handler {
    pub fn new(research_profiles: HashMap<InstrumentKey, ResearchProfile>) -> Self {
        Self {
            instruments: Mutex::default(),
            research_profiles,
        }
    }
    pub fn handle(&self, command: Command) -> Result<IngestResult, Error> {
        let (key, session_id) = match &command.input {
            FeedInput::Event(event) | FeedInput::TimedEvent { event, .. } => {
                (InstrumentKey::from(event.as_ref()), event.session_id)
            }
            FeedInput::SubscriptionBoundary {
                key, session_id, ..
            }
            | FeedInput::ActivateProfile {
                key, session_id, ..
            }
            | FeedInput::DeactivateProfile {
                key, session_id, ..
            }
            | FeedInput::Begin { key, session_id }
            | FeedInput::Subscribed { key, session_id }
            | FeedInput::SubscribedAt {
                key, session_id, ..
            }
            | FeedInput::Tick {
                key, session_id, ..
            }
            | FeedInput::BookRecoveryStarted { key, session_id }
            | FeedInput::BookResubscribed {
                key, session_id, ..
            }
            | FeedInput::End { key, session_id }
            | FeedInput::Gap {
                key, session_id, ..
            } => (key.clone(), *session_id),
        };
        let observed_at = match &command.input {
            FeedInput::TimedEvent { at, .. } => Some(*at),
            _ => None,
        };
        let mut instruments = self.instruments.lock().map_err(|_| Error::Integrity)?;
        let instrument = instruments
            .entry(key.clone())
            .or_insert_with(|| {
                let mut state = InstrumentState::new(session_id);
                if let Some(profile) = self.research_profiles.get(&key) {
                    state
                        .research
                        .insert(String::new(), ResearchState::new(profile.clone()));
                }
                Arc::new(Mutex::new(state))
            })
            .clone();
        drop(instruments);
        let mut guard = instrument.lock().map_err(|_| Error::Integrity)?;
        let state = &mut *guard;
        let rejected_dynamic_input =
            state
                .dynamic_boundary
                .is_some_and(|(sequence, boundary)| match &command.input {
                    FeedInput::TimedEvent { event, at } => {
                        state.dynamic_generation.is_none()
                            || event.session_id != state.session_id
                            || event.frame_sequence <= sequence
                            || *at < boundary
                    }
                    FeedInput::Event(_)
                    | FeedInput::Subscribed { .. }
                    | FeedInput::SubscribedAt { .. } => true,
                    FeedInput::Tick { at, .. } => *at < boundary,
                    _ => false,
                });
        let research_event = match &command.input {
            FeedInput::Event(event) | FeedInput::TimedEvent { event, .. }
                if !state.research.is_empty() =>
            {
                Some(event.as_ref().clone())
            }
            _ => None,
        };
        let research_received_at = research_event.as_ref().and_then(|event| event.received_at);
        let research_received = research_received_at
            .and_then(|at| i64::try_from(at.unix_timestamp_nanos().div_euclid(1_000_000)).ok());
        let research_at = match &command.input {
            FeedInput::TimedEvent { at, .. } | FeedInput::Tick { at, .. } => Some(*at),
            _ => None,
        };
        let mut research_now = BTreeMap::new();
        if state.session_id == session_id
            && !state.retired.contains(&session_id)
            && !rejected_dynamic_input
        {
            for (name, research) in &mut state.research {
                if let Some(activation) = research.activation
                    && (research_at.is_none_or(|at| at < activation.at)
                        || research_received.is_some_and(|ms| ms < activation.received_ms))
                {
                    if research_event.is_some() {
                        research.gap(SourceChannel::All);
                    }
                    continue;
                }
                let now = if research_event.is_some() && research_received.is_none() {
                    research.gap(SourceChannel::All);
                    None
                } else {
                    research.clock(research_received, research_at, research_received_at)
                };
                if let Some(now) = now {
                    research_now.insert(name.clone(), now);
                }
            }
        }
        let before = (
            state.session_id,
            state.transport_ready,
            state.book_quality,
            state.trades_quality,
            state.ticker_quality,
            state.liquidation_quality,
            state.heartbeat_quality,
        );
        let was_book_ready = state.book_quality == Quality::Ready;
        let is_tick = matches!(&command.input, FeedInput::Tick { .. });
        let mut ignored = state.retired.contains(&session_id) || rejected_dynamic_input;
        let mut reason = None;
        let mut profile_changed = false;
        if state.session_id != session_id && !ignored {
            if matches!(
                command.input,
                FeedInput::SubscriptionBoundary {
                    subscribe: false,
                    ..
                } | FeedInput::ActivateProfile { .. }
                    | FeedInput::DeactivateProfile { .. }
                    | FeedInput::Gap { .. }
                    | FeedInput::Subscribed { .. }
                    | FeedInput::SubscribedAt { .. }
                    | FeedInput::Tick { .. }
                    | FeedInput::BookRecoveryStarted { .. }
                    | FeedInput::BookResubscribed { .. }
                    | FeedInput::End { .. }
            ) {
                ignored = true;
            } else {
                let explicit = matches!(
                    command.input,
                    FeedInput::Begin { .. }
                        | FeedInput::SubscriptionBoundary {
                            subscribe: true,
                            ..
                        }
                );
                state.begin(session_id);
                state.trade_warmup_required = explicit;
            }
        }
        if !ignored {
            if let Some(at) = match &command.input {
                FeedInput::TimedEvent { at, .. }
                | FeedInput::Tick { at, .. }
                | FeedInput::SubscribedAt { at, .. }
                | FeedInput::BookResubscribed { at, .. } => Some(*at),
                _ => None,
            } {
                state.last_input_at = Some(state.last_input_at.map_or(at, |last| last.max(at)));
            }
            match command.input {
                FeedInput::SubscriptionBoundary {
                    request_id,
                    subscribe,
                    frame_sequence,
                    received_at,
                    at,
                    ..
                } => {
                    ignored = received_at.offset() != time::UtcOffset::UTC
                        || !state.subscription_boundary(request_id, subscribe, frame_sequence, at);
                    if !ignored {
                        profile_changed = true;
                        reason = Some(
                            if subscribe {
                                "Подписка подтверждена"
                            } else {
                                "Отписка подтверждена"
                            }
                            .into(),
                        );
                    }
                }
                FeedInput::ActivateProfile {
                    name,
                    config,
                    activation_id,
                    at,
                    received_ms,
                    ..
                } => {
                    let (accepted, changed) = state.activate_profile(
                        &key,
                        name,
                        config,
                        Activation {
                            id: activation_id,
                            at,
                            received_ms,
                        },
                    )?;
                    ignored = !accepted;
                    profile_changed = changed;
                }
                FeedInput::DeactivateProfile {
                    name,
                    activation_id,
                    ..
                } => {
                    profile_changed = state.deactivate_profile(&name, activation_id);
                    ignored = !profile_changed;
                }
                FeedInput::Begin { .. } => {
                    state.explicit_session = true;
                }
                FeedInput::Subscribed { .. } => state.subscribed(),
                FeedInput::SubscribedAt { at, .. } => {
                    if !state.transport_ready {
                        state.subscribed_at = Some(at);
                    }
                    state.subscribed();
                }
                FeedInput::Tick { at, .. } => {
                    let expired = state.expire(key.venue, at);
                    if state.transport_ready
                        && state.trades_quality == Quality::WarmingUp
                        && state.trade_warmup_required
                        && state.trade_warmup_trades >= 2
                        && state.trade_warmup_since.is_some_and(|start| {
                            at.saturating_duration_since(start) >= std::time::Duration::from_secs(1)
                        })
                    {
                        state.trades_quality = Quality::Ready;
                        state.trade_warmup_required = false;
                    }
                    if !expired.is_empty() {
                        reason = Some(format!("Нет свежих данных: {expired:?}"));
                    }
                }
                FeedInput::BookRecoveryStarted { .. } => {
                    state.gap(SourceChannel::Book);
                    state.book_recovery = true;
                    state.book_quality = Quality::Recovering;
                    reason = Some("Повторная подписка на стакан".into());
                }
                FeedInput::BookResubscribed { at, .. } => {
                    if state.book_recovery {
                        state.gap(SourceChannel::Book);
                        state.book_recovery = false;
                        state.book_quality = Quality::WarmingUp;
                        state.observe(SourceChannel::Book, at);
                    }
                }
                FeedInput::End { .. } => {
                    state.gap(SourceChannel::All);
                    reason = Some("Поток остановлен".into());
                }
                FeedInput::Gap { channel, .. } => {
                    state.gap(channel);
                    reason = Some(format!("Разрыв канала {channel:?}"));
                }
                FeedInput::Event(event) | FeedInput::TimedEvent { event, .. } => {
                    if !state.explicit_session {
                        state.subscribed();
                    }
                    let exchange_sequence = event.exchange_sequence;
                    let channel = match &event.data {
                        MarketData::Book(_) => SourceChannel::Book,
                        MarketData::Ticker(_) => SourceChannel::Ticker,
                        MarketData::Trade(_) => SourceChannel::Trades,
                        MarketData::Liquidation(_) => SourceChannel::Liquidations,
                        MarketData::Heartbeat { .. } => SourceChannel::Heartbeat,
                    };
                    match event.data {
                        MarketData::Book(update) => {
                            let restart = update.update_kind == UpdateKind::Snapshot
                                && update.update_id == Some(1);
                            if state.book_recovery {
                                ignored = true;
                            } else if !restart
                                && matches!((state.last_book_sequence, exchange_sequence),
                                (Some(old), Some(new)) if new < old)
                            {
                                state.gap(SourceChannel::Book);
                                reason = Some("Регресс seq стакана".into());
                            } else {
                                let repeated = !restart
                                    && update.update_id.is_some()
                                    && state
                                        .book
                                        .state()
                                        .is_some_and(|book| book.update_id == update.update_id);
                                match state.book.apply(update) {
                                    Ok(_) if repeated => {
                                        ignored = true;
                                    }
                                    Ok(_) => {
                                        state.last_book_sequence = exchange_sequence;
                                        state.book_quality = Quality::Ready;
                                    }
                                    Err(error) => {
                                        state.gap(SourceChannel::Book);
                                        state.book_quality = Quality::Recovering;
                                        reason = Some(error.to_string());
                                    }
                                }
                            }
                        }
                        MarketData::Ticker(update) => {
                            if matches!((state.last_ticker_sequence, exchange_sequence),
                                (Some(old), Some(new)) if new < old)
                            {
                                state.gap(SourceChannel::Ticker);
                                reason = Some("Регресс версии тикера".into());
                            } else if state.ticker.apply(
                                update,
                                event.exchange_time_ms,
                                event.received_at,
                            ) {
                                state.last_ticker_sequence = exchange_sequence;
                                state.ticker_quality = Quality::Ready;
                            } else {
                                state.ticker_quality = Quality::Recovering;
                                reason = Some("Тикер ждёт снимок".into());
                            }
                        }
                        MarketData::Trade(trade) => {
                            let trade_key = (
                                trade.id.clone(),
                                (event.venue == MarketVenue::Hyperliquid)
                                    .then_some(trade.executed_at_ms),
                            );
                            if let Some((first, at)) = state.trades.get(&trade_key) {
                                if first == &trade && *at == event.exchange_at {
                                    ignored = true;
                                } else {
                                    state.gap(SourceChannel::Trades);
                                    reason = Some(format!("Конфликт ID сделки {}", trade.id));
                                }
                            } else {
                                if event.venue == MarketVenue::Coinbase {
                                    if let Ok(id) = trade.id.parse::<u64>() {
                                        if state
                                            .last_coinbase_trade_id
                                            .is_some_and(|last| id > last.saturating_add(1))
                                        {
                                            state.gap(SourceChannel::Trades);
                                            reason = Some(format!(
                                                "Возможный пропуск Coinbase trade_id перед {id}"
                                            ));
                                        }
                                        state.last_coinbase_trade_id = Some(
                                            state
                                                .last_coinbase_trade_id
                                                .map_or(id, |last| last.max(id)),
                                        );
                                    } else {
                                        state.gap(SourceChannel::Trades);
                                        reason = Some("Некорректный Coinbase trade_id".into());
                                    }
                                }
                                if state.trade_order.len() >= TRADE_CACHE_LIMIT
                                    && let Some(oldest) = state.trade_order.pop_front()
                                {
                                    state.trades.remove(&oldest);
                                }
                                state.trade_order.push_back(trade_key.clone());
                                state.trades.insert(trade_key, (trade, event.exchange_at));
                                if !matches!(
                                    state.trades_quality,
                                    Quality::Degraded | Quality::Recovering | Quality::Stale
                                ) {
                                    if state.trade_warmup_required {
                                        if state.transport_ready
                                            && let Some(at) = observed_at
                                            && state.subscribed_at.is_some_and(|ack| at >= ack)
                                        {
                                            state.trade_warmup_since.get_or_insert(at);
                                            state.trade_warmup_trades =
                                                state.trade_warmup_trades.saturating_add(1);
                                        }
                                    } else {
                                        state.trades_quality = Quality::Ready;
                                    }
                                }
                            }
                        }
                        MarketData::Liquidation(_) => {
                            if !matches!(
                                state.liquidation_quality,
                                Quality::Degraded | Quality::Recovering | Quality::Stale
                            ) {
                                state.liquidation_quality = Quality::Ready;
                            }
                        }
                        MarketData::Heartbeat { last_trade_id } => {
                            if state
                                .last_heartbeat_id
                                .is_some_and(|previous| last_trade_id < previous)
                            {
                                state.gap(SourceChannel::Heartbeat);
                                state.gap(SourceChannel::Trades);
                                reason = Some("Регресс heartbeat".into());
                            } else {
                                if event.venue == MarketVenue::Coinbase
                                    && let (Some(previous), Some(observed)) =
                                        (state.last_heartbeat_id, state.last_coinbase_trade_id)
                                    && previous > observed
                                    && last_trade_id >= previous
                                {
                                    state.gap(SourceChannel::Trades);
                                    reason = Some(format!(
                                        "Heartbeat Coinbase подтверждает несверенный диапазон после {observed}: {last_trade_id}"
                                    ));
                                }
                                state.last_heartbeat_id = Some(last_trade_id);
                                state.heartbeat_quality = Quality::Ready;
                            }
                        }
                    }
                    if !ignored
                        && reason.is_none()
                        && let Some(at) = observed_at
                    {
                        state.observe(channel, at);
                        let quality = match channel {
                            SourceChannel::Trades => state.trades_quality,
                            SourceChannel::Book => state.book_quality,
                            SourceChannel::Ticker => state.ticker_quality,
                            SourceChannel::Liquidations => state.liquidation_quality,
                            SourceChannel::Heartbeat => state.heartbeat_quality,
                            SourceChannel::All => return Err(Error::Integrity),
                        };
                        if matches!(quality, Quality::Ready | Quality::WarmingUp)
                            && let Some(received) = event
                                .received_at
                                .filter(|at| at.offset() == time::UtcOffset::UTC)
                        {
                            let last = state
                                .last_successful_received_at
                                .entry(channel)
                                .or_insert(received);
                            *last = (*last).max(received);
                        }
                    }
                }
            }
        }
        let flow_usable = state.transport_ready && state.trades_quality == Quality::Ready;
        let after = (
            state.session_id,
            state.transport_ready,
            state.book_quality,
            state.trades_quality,
            state.ticker_quality,
            state.liquidation_quality,
            state.heartbeat_quality,
        );
        let request_book_recovery = !ignored
            && matches!(key.venue, MarketVenue::Bybit | MarketVenue::Coinbase)
            && state.transport_ready
            && (was_book_ready || is_tick)
            && matches!(
                state.book_quality,
                Quality::Degraded | Quality::Recovering | Quality::Stale
            );
        let request_trade_reconnect = !ignored
            && state.transport_ready
            && matches!(
                state.trades_quality,
                Quality::Degraded | Quality::Recovering | Quality::Stale
            );
        let mut research_observations = Vec::new();
        let mut research_late_trade = false;
        let mut profile_errors = BTreeMap::new();
        let source_valid = reason.is_none();
        for (name, research) in &mut state.research {
            if ignored {
                break;
            }
            let Some((now, decision_at)) = research_now.get(name).copied() else {
                continue;
            };
            if key.venue == MarketVenue::Bybit
                && state.transport_ready
                && matches!(
                    state.liquidation_quality,
                    Quality::WarmingUp | Quality::Ready
                )
            {
                research.context.liquidations_ready(now);
            }
            if source_valid && let Some(event) = research_event.as_ref() {
                match &event.data {
                    MarketData::Book(update) if state.book_quality == Quality::Ready => {
                        if update.update_kind == UpdateKind::Snapshot && update.update_id == Some(1)
                        {
                            research.books.gap(now);
                        }
                        let time = match key.venue {
                            MarketVenue::Bybit => update.engine_time_ms,
                            MarketVenue::Coinbase => event.exchange_time_ms,
                            _ => None,
                        };
                        if let Some((exchange, book)) = time.zip(state.book.state()) {
                            if research.books.record(exchange, now, book.clone()).is_err() {
                                research.books.gap(now);
                            }
                        } else {
                            research.books.untimed(now);
                        }
                    }
                    MarketData::Ticker(update) if state.ticker_quality == Quality::Ready => {
                        if update.update_kind == UpdateKind::Snapshot {
                            research.context.snapshot(now);
                        }
                        if let Some(exchange) = event.exchange_time_ms {
                            for (field, value) in [
                                (ContextValue::Mark, update.mark_price),
                                (ContextValue::Index, update.index_price),
                                (ContextValue::OpenInterest, update.open_interest),
                            ] {
                                if let Some(value) = value
                                    && research
                                        .context
                                        .record_value(field, exchange, now, value)
                                        .is_err()
                                {
                                    research.context.ticker_gap(now);
                                }
                            }
                        } else {
                            research.context.ticker_gap(now);
                        }
                    }
                    MarketData::Liquidation(value)
                        if state.liquidation_quality == Quality::Ready =>
                    {
                        let _ = research.context.record_liquidation(
                            value.executed_at_ms,
                            now,
                            value.clone(),
                        );
                    }
                    _ => {}
                }
            }
            for window in research.advance(now, flow_usable) {
                let signals = flow::detect(&window, &research.config.flow);
                if signals.is_empty()
                    && window.block_notional().is_zero()
                    && window.unknown_block_notional().is_zero()
                {
                    continue;
                }
                let assessment = signals
                    .iter()
                    .any(|signal| signal.detector == Detector::Net)
                    .then(|| impact::impact_assessment(&window, &research.books));
                research_observations.push(ResearchObservation {
                    id: if let Some(activation) = research.activation {
                        ResearchObservation::named_identity(
                            &research.config,
                            state.session_id,
                            name,
                            activation.id,
                            window.start_ms(),
                        )?
                    } else {
                        ResearchObservation::identity(
                            &research.config,
                            state.session_id,
                            window.start_ms(),
                        )?
                    },
                    profile_name: research.activation.map(|_| name.clone()),
                    activation_id: research.activation.map(|activation| activation.id),
                    key: key.clone(),
                    window_start_ms: window.start_ms(),
                    signals,
                    block_notional: window.block_notional(),
                    unknown_block_notional: window.unknown_block_notional(),
                    impact: assessment,
                    context: context::context_at(now, &research.context),
                    facts: Some(ResearchFacts {
                        profile: research.config.clone(),
                        window: window.facts()?,
                        decision_at,
                        sources: [
                            (SourceChannel::Trades, state.trades_quality),
                            (SourceChannel::Book, state.book_quality),
                            (SourceChannel::Ticker, state.ticker_quality),
                            (SourceChannel::Liquidations, state.liquidation_quality),
                            (SourceChannel::Heartbeat, state.heartbeat_quality),
                        ]
                        .map(|(channel, quality)| DecisionSource {
                            channel,
                            quality,
                            last_successful_frame: state
                                .last_successful_received_at
                                .get(&channel)
                                .copied(),
                        }),
                    }),
                });
            }
            if flow_usable
                && source_valid
                && let Some(event) = research_event.as_ref()
                && let MarketData::Trade(trade) = &event.data
            {
                match research.accept(trade.clone(), now, research_received_at) {
                    Ok(late) => research_late_trade |= late,
                    Err(error) => {
                        if name.is_empty() {
                            reason = Some(error.to_string());
                        } else {
                            profile_errors.insert(name.clone(), error.to_string());
                        }
                        research.gap(SourceChannel::Trades);
                    }
                }
            }
        }
        let mut detectors = DetectorReadiness::default();
        let mut named_detectors = BTreeMap::new();
        for (name, research) in &state.research {
            let mut ready = DetectorReadiness {
                profile_configured: true,
                ..Default::default()
            };
            if flow_usable
                && research
                    .last_received_ms
                    .is_some_and(|now| research.eligible(now))
            {
                let positive = |value: Option<rust_decimal::Decimal>| {
                    value.is_some_and(|value| value > rust_decimal::Decimal::ZERO)
                };
                ready.single_eligible = positive(research.config.flow.single);
                ready.net_eligible = positive(research.config.flow.net);
                ready.impact_eligible = ready.net_eligible
                    && state.book_quality == Quality::Ready
                    && research.books.has_time()
                    && research.config.tick_size.is_some();
            }
            if name.is_empty() {
                detectors = ready;
            } else {
                named_detectors.insert(name.clone(), ready);
            }
        }
        Ok(IngestResult {
            key,
            session_id: state.session_id,
            ignored,
            changed: before != after || profile_changed,
            transport_ready: state.transport_ready,
            book: state.book.state().cloned(),
            ticker: state.ticker.state().cloned(),
            book_quality: state.book_quality,
            trades_quality: state.trades_quality,
            ticker_quality: state.ticker_quality,
            liquidation_quality: state.liquidation_quality,
            heartbeat_quality: state.heartbeat_quality,
            flow_usable,
            book_usable: flow_usable && state.book_quality == Quality::Ready,
            request_book_recovery,
            request_trade_reconnect,
            detectors,
            named_detectors,
            profile_errors,
            reason,
            research_observations,
            research_late_trade,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MarketKind, MarketVenue};
    use std::{sync::mpsc, thread, time::Duration};

    #[test]
    fn busy_btc_does_not_block_eth() -> Result<(), Box<dyn std::error::Error>> {
        let handler = Handler::default();
        let begin = |symbol: &str| Command {
            input: FeedInput::Begin {
                key: InstrumentKey {
                    venue: MarketVenue::Bybit,
                    market: MarketKind::LinearPerpetual,
                    symbol: symbol.into(),
                },
                session_id: uuid::Uuid::nil(),
            },
        };
        let btc = handler.handle(begin("BTCUSDT"))?.key;
        let instrument = handler.instruments.lock().map_err(|_| Error::Integrity)?[&btc].clone();
        let busy = instrument.lock().map_err(|_| Error::Integrity)?;
        let (send, receive) = mpsc::channel();
        thread::scope(|scope| {
            let handler = &handler;
            scope.spawn(move || {
                let _ = send.send(handler.handle(begin("ETHUSDT")));
            });
            let result = receive.recv_timeout(Duration::from_secs(2));
            drop(busy);
            assert_eq!(result??.key.symbol, "ETHUSDT");
            Ok(())
        })
    }
}
