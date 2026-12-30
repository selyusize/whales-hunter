use super::command::{Command, IngestResult};
use crate::{
    Error,
    observation::entity::{
        instrument::instrument::{
            FeedInput, InstrumentKey, InstrumentState, Quality, SourceChannel, TRADE_CACHE_LIMIT,
        },
        market_event::market_event::{MarketData, MarketVenue, UpdateKind},
    },
};
use std::{collections::HashMap, sync::Mutex};

#[derive(Default)]
pub struct Handler {
    instruments: Mutex<HashMap<InstrumentKey, InstrumentState>>,
}

impl Handler {
    pub fn handle(&self, command: Command) -> Result<IngestResult, Error> {
        let (key, session_id) = match &command.input {
            FeedInput::Event(event) | FeedInput::TimedEvent { event, .. } => {
                (InstrumentKey::from(event.as_ref()), event.session_id)
            }
            FeedInput::Begin { key, session_id }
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
        let state = instruments
            .entry(key.clone())
            .or_insert_with(|| InstrumentState::new(session_id));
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
        let mut ignored = state.retired.contains(&session_id);
        let mut reason = None;
        if state.session_id != session_id && !ignored {
            if matches!(
                command.input,
                FeedInput::Gap { .. }
                    | FeedInput::Subscribed { .. }
                    | FeedInput::SubscribedAt { .. }
                    | FeedInput::Tick { .. }
                    | FeedInput::BookRecoveryStarted { .. }
                    | FeedInput::BookResubscribed { .. }
                    | FeedInput::End { .. }
            ) {
                ignored = true;
            } else {
                state.begin(session_id);
            }
        }
        if !ignored {
            match command.input {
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
                                match state.book.apply(update) {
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
                                    state.trades_quality = Quality::Ready;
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
        Ok(IngestResult {
            key,
            session_id: state.session_id,
            ignored,
            changed: before != after,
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
            reason,
        })
    }
}
