use crate::observation::{
    entity::{
        delivery_signal::delivery_signal::{
            Audience, Channel, DataQuality, DecimalText, Explanation, FlowBurst, HistoricalSource,
            LargeTrade, Market, Mode, Payload, Signal, SourceGeneration, TakerSide,
        },
        instrument_key::instrument_key::{Quality, SourceChannel},
        market_event::market_event::{Execution, MarketKind, MarketVenue, Side},
        research::{receipt::ObservationReceipt, research::ResearchObservation},
        signal::signal::Detector,
        subscription::subscription::{Declaration, EventType},
    },
    error::DeliveryError,
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use time::{Duration, OffsetDateTime, UtcOffset};

pub fn convert_research(
    observation: &ResearchObservation,
    receipt: &ObservationReceipt,
    generation: SourceGeneration,
    candidates: &[(String, u64)],
    declaration: &Declaration,
    audience: Audience,
) -> Result<Vec<Signal>, DeliveryError> {
    let invalid = |field| DeliveryError::Invalid(field);
    let facts = observation
        .facts
        .as_ref()
        .ok_or(invalid("decision facts"))?;
    let profile = observation
        .profile_name
        .as_deref()
        .ok_or(invalid("named profile"))?;
    let activation = observation.activation_id.ok_or(invalid("activation"))?;
    let spec = &declaration.spec;
    let key = &observation.key;
    if !generation.valid()
        || !receipt.valid()
        || receipt.session_id != generation.session
        || receipt.activation_id != Some(activation)
        || generation.activation != activation
        || receipt.key != *key
        || receipt.profile_name.as_deref() != Some(profile)
        || receipt.observation_id != observation.id
        || receipt.observation_sha256
            != hex::encode(Sha256::digest(serde_json::to_vec(observation)?))
        || observation.id
            != ResearchObservation::named_identity(
                &facts.profile,
                generation.session,
                profile,
                activation,
                observation.window_start_ms,
            )
            .map_err(|_| invalid("observation identity"))?
        || key.venue != MarketVenue::Bybit
        || key.market != MarketKind::LinearPerpetual
        || !matches!(key.symbol.as_str(), "BTCUSDT" | "ETHUSDT")
        || !spec.enabled
        || declaration.applied_revision != Some(declaration.revision)
        || candidates
            .iter()
            .filter(|(id, _)| id == &declaration.id)
            .count()
            != 1
        || !candidates
            .iter()
            .any(|(id, rev)| id == &declaration.id && *rev == declaration.revision)
        || spec.venue != key.venue
        || spec.market != Market::Linear
        || spec.profile != profile
        || !spec.symbols.contains(&key.symbol)
        || facts.profile.flow.key != *key
        || !facts.profile.valid()
    {
        return Err(invalid("research receipt or applied declaration"));
    }
    let window = &facts.window;
    let config = &facts.profile.flow;
    let decision = facts.decision_at.ok_or(invalid("exact decision time"))?;
    let decision_ms = decision.unix_timestamp_nanos().div_euclid(1_000_000);
    let start = window.window_start_ms;
    let end = start
        .checked_add(window.window_ms)
        .ok_or(invalid("window end"))?;
    if window.window_start_ms != observation.window_start_ms
        || window.window_ms != config.duration_ms
        || start.rem_euclid(config.step_ms) != 0
        || config.available_at_ms > start
        || config.trained_until_ms > start
        || config
            .trained_until_ms
            .checked_add(86_400_000)
            .is_none_or(|expires| start >= expires)
        || window.closed_at_ms < end.checked_add(750).ok_or(invalid("window deadline"))?
        || decision.offset() != UtcOffset::UTC
        || !(i128::from(window.closed_at_ms)..=i128::from(window.closed_at_ms) + 1)
            .contains(&decision_ms)
    {
        return Err(invalid("window timing"));
    }
    if observation.signals.is_empty() {
        return Ok(Vec::new());
    }
    if !window.complete
        || !window.pressure_known
        || !observation.unknown_block_notional.is_zero()
        || window.trade_count == 0
        || window.buy_notional < Decimal::ZERO
        || window.sell_notional < Decimal::ZERO
        || window.buy_notional.checked_sub(window.sell_notional) != Some(window.net_notional)
    {
        return Err(invalid("window evidence"));
    }
    let mut states = Vec::with_capacity(facts.sources.len());
    for src in facts.sources {
        let channel = match src.channel {
            SourceChannel::Trades => Channel::Trades,
            SourceChannel::Book => Channel::Book,
            SourceChannel::Ticker => Channel::Ticker,
            SourceChannel::Liquidations => Channel::Liquidations,
            SourceChannel::Heartbeat => Channel::Heartbeat,
            SourceChannel::All => return Err(invalid("source channel")),
        };
        let quality = match src.quality {
            Quality::Ready if src.last_successful_frame.is_some() => DataQuality::Complete,
            Quality::Ready => DataQuality::Degraded,
            Quality::Connecting => DataQuality::Connecting,
            Quality::WarmingUp => DataQuality::WarmingUp,
            Quality::Degraded => DataQuality::Degraded,
            Quality::Recovering => DataQuality::Recovering,
            Quality::Stale => DataQuality::Stale,
        };
        states.push(HistoricalSource {
            venue: key.venue,
            market: Market::Linear,
            symbol: key.symbol.clone(),
            channel,
            quality,
            last_successful_frame: src.last_successful_frame,
            reason: (src.quality == Quality::Ready && src.last_successful_frame.is_none())
                .then(|| "timestamp_missing".into()),
        });
    }
    if !states
        .iter()
        .any(|s| s.channel == Channel::Trades && s.quality == DataQuality::Complete)
    {
        return Err(invalid("trade source not ready"));
    }
    let baseline = hex::encode(Sha256::digest(serde_json::to_vec(&facts.profile)?));
    let parameters = BTreeMap::from([
        ("profile".into(), profile.to_owned()),
        ("baseline_id".into(), baseline.clone()),
        ("window_ms".into(), window.window_ms.to_string()),
        ("step_ms".into(), config.step_ms.to_string()),
        (
            "trained_until_ms".into(),
            config.trained_until_ms.to_string(),
        ),
        (
            "profile_available_at_ms".into(),
            config.available_at_ms.to_string(),
        ),
        ("window_start_ms".into(), start.to_string()),
        (
            "single_threshold".into(),
            config
                .single
                .map_or_else(|| "disabled".into(), |v| v.to_string()),
        ),
        (
            "net_threshold".into(),
            config
                .net
                .map_or_else(|| "disabled".into(), |v| v.to_string()),
        ),
        (
            "tick_size".into(),
            facts
                .profile
                .tick_size
                .map_or_else(|| "unknown".into(), |v| v.to_string()),
        ),
        (
            "decision_available_at".into(),
            decision
                .format(&time::format_description::well_known::Rfc3339)
                .map_err(|_| invalid("decision time"))?,
        ),
        ("research_observation_id".into(), observation.id.clone()),
    ]);
    let explanation = Explanation {
        calculation_parameters: parameters,
        source_states: states,
    };
    let ttl =
        Duration::milliseconds(i64::try_from(spec.max_age_ms).map_err(|_| invalid("max age"))?);
    let utc_ms = |ms: i64| {
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
            .map_err(|_| invalid("event time"))
    };
    let evidence_ref = receipt.evidence_ref();
    let mut output = Vec::new();
    let mut seen = BTreeSet::new();
    for signal in &observation.signals {
        let kind = match signal.detector {
            Detector::Net => EventType::FlowBurst,
            Detector::Single => EventType::LargeTrade,
        };
        if !seen.insert(kind)
            || signal.window_start_ms != start
            || signal.available_at_ms != window.closed_at_ms
            || signal.threshold <= Decimal::ZERO
            || signal.amount < signal.threshold
        {
            return Err(invalid("detector result"));
        }
        if !spec.events.contains(&kind) {
            continue;
        }
        let taker_side = match signal.side {
            Side::Buy => TakerSide::Buy,
            Side::Sell => TakerSide::Sell,
            Side::Unknown => return Err(invalid("taker side")),
        };
        let (occurred, received, payload) = match signal.detector {
            Detector::Net => {
                if config.net != Some(signal.threshold)
                    || signal.trade_id.is_some()
                    || signal.amount != window.net_notional.abs()
                    || window.net_notional.is_zero()
                    || (window.net_notional > Decimal::ZERO) != (signal.side == Side::Buy)
                {
                    return Err(invalid("flow evidence"));
                }
                let occurred = utc_ms(end)?;
                let received = window
                    .last_included_received_at
                    .ok_or(invalid("flow receipt time"))?;
                if window.last_included_received_ms.map(i128::from)
                    != Some(received.unix_timestamp_nanos().div_euclid(1_000_000))
                {
                    return Err(invalid("flow receipt time"));
                }
                let expires_at = occurred.checked_add(ttl).ok_or(invalid("expiry"))?;
                (
                    occurred,
                    received,
                    Payload::FlowBurst(FlowBurst {
                        subscription_id: declaration.id.clone(),
                        applied_revision: declaration.revision,
                        profile: profile.into(),
                        venue: key.venue,
                        market: Market::Linear,
                        symbol: key.symbol.clone(),
                        expires_at,
                        baseline_id: baseline.clone(),
                        episode_id: observation.id.clone(),
                        window_ms: u32::try_from(window.window_ms)
                            .map_err(|_| invalid("window"))?,
                        taker_side,
                        buy_usdt: DecimalText(window.buy_notional),
                        sell_usdt: DecimalText(window.sell_notional),
                        net_usdt: DecimalText(window.net_notional),
                        threshold_usdt: DecimalText(signal.threshold),
                        trade_count: window.trade_count,
                        quality: DataQuality::Complete,
                        evidence_ref: evidence_ref.clone(),
                    }),
                )
            }
            Detector::Single => {
                let trade = window
                    .largest_trade
                    .as_ref()
                    .ok_or(invalid("largest trade"))?;
                if config.single != Some(signal.threshold)
                    || signal.trade_id.as_deref() != Some(trade.id.as_str())
                    || signal.side != trade.side
                    || !matches!(trade.execution, Execution::Individual)
                    || trade.block_trade != Some(false)
                    || !(start..end).contains(&trade.executed_at_ms)
                    || trade.price.checked_mul(trade.qty) != Some(signal.amount)
                    || window.largest_notional != signal.amount
                {
                    return Err(invalid("large trade evidence"));
                }
                let occurred = utc_ms(trade.executed_at_ms)?;
                let received = window
                    .largest_trade_received_at
                    .ok_or(invalid("trade receipt time"))?;
                if window.largest_trade_received_ms.map(i128::from)
                    != Some(received.unix_timestamp_nanos().div_euclid(1_000_000))
                {
                    return Err(invalid("trade receipt time"));
                }
                let expires_at = occurred.checked_add(ttl).ok_or(invalid("expiry"))?;
                (
                    occurred,
                    received,
                    Payload::LargeTrade(LargeTrade {
                        subscription_id: declaration.id.clone(),
                        applied_revision: declaration.revision,
                        profile: profile.into(),
                        venue: key.venue,
                        market: Market::Linear,
                        symbol: key.symbol.clone(),
                        expires_at,
                        baseline_id: baseline.clone(),
                        episode_id: observation.id.clone(),
                        trade_id: trade.id.clone(),
                        taker_side,
                        price: DecimalText(trade.price),
                        qty: DecimalText(trade.qty),
                        notional_usdt: DecimalText(signal.amount),
                        threshold_usdt: DecimalText(signal.threshold),
                        quality: DataQuality::Complete,
                        evidence_ref: evidence_ref.clone(),
                    }),
                )
            }
        };
        let delivery = Signal::new(
            Mode::Live,
            audience,
            observation.id.clone(),
            occurred,
            received,
            payload,
        )?
        .with_decision_available_at(decision)?
        .with_explanation(explanation.clone())?
        .with_source_generation(generation)?
        .with_observation_receipt(receipt.clone())?;
        match spec.delivery_rejection(&delivery, decision) {
            None => output.push(delivery),
            Some("stale") => {}
            Some(reason) => return Err(invalid(reason)),
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation::entity::subscription::subscription::{RequiredQuality, Spec};
    use crate::{
        Context, DecisionSource, FlowProfile, FlowSignal, InstrumentKey, ResearchFacts,
        ResearchProfile, Trade, WindowFacts,
    };
    use uuid::Uuid;

    #[test]
    fn converts_exact_facts_for_current_candidates_only_and_keeps_stable_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = Uuid::from_u128(10);
        let activation = Uuid::from_u128(11);
        let generation = SourceGeneration {
            session,
            generation: Uuid::from_u128(12),
            activation,
        };
        let key = InstrumentKey {
            venue: MarketVenue::Bybit,
            market: MarketKind::LinearPerpetual,
            symbol: "BTCUSDT".into(),
        };
        let ms = |m: i64| {
            OffsetDateTime::UNIX_EPOCH + Duration::milliseconds(m) + Duration::nanoseconds(123456)
        };
        let profile = ResearchProfile {
            flow: FlowProfile {
                key: key.clone(),
                duration_ms: 1000,
                step_ms: 1000,
                trained_until_ms: 0,
                available_at_ms: 0,
                single: Some(Decimal::from(100)),
                net: Some(Decimal::from(100)),
            },
            tick_size: None,
        };
        let trade = Trade {
            execution: Execution::Individual,
            id: "actual".into(),
            side: Side::Buy,
            price: Decimal::from(100),
            qty: Decimal::from(2),
            executed_at_ms: 1100,
            block_trade: Some(false),
        };
        let mut observation = ResearchObservation {
            id: ResearchObservation::named_identity(&profile, session, "flow", activation, 1000)?,
            profile_name: Some("flow".into()),
            activation_id: Some(activation),
            key: key.clone(),
            window_start_ms: 1000,
            signals: vec![
                FlowSignal {
                    detector: Detector::Single,
                    side: Side::Buy,
                    amount: Decimal::from(200),
                    threshold: Decimal::from(100),
                    window_start_ms: 1000,
                    available_at_ms: 2750,
                    trade_id: Some("actual".into()),
                },
                FlowSignal {
                    detector: Detector::Net,
                    side: Side::Buy,
                    amount: Decimal::from(150),
                    threshold: Decimal::from(100),
                    window_start_ms: 1000,
                    available_at_ms: 2750,
                    trade_id: None,
                },
            ],
            block_notional: Decimal::ZERO,
            unknown_block_notional: Decimal::ZERO,
            impact: None,
            context: Context::default(),
            facts: Some(ResearchFacts {
                profile,
                window: WindowFacts {
                    window_start_ms: 1000,
                    window_ms: 1000,
                    closed_at_ms: 2750,
                    complete: true,
                    pressure_known: true,
                    buy_notional: Decimal::from(200),
                    sell_notional: Decimal::from(50),
                    net_notional: Decimal::from(150),
                    trade_count: 2,
                    largest_notional: Decimal::from(200),
                    largest_trade: Some(trade),
                    largest_trade_received_ms: Some(1100),
                    last_included_received_ms: Some(1800),
                    largest_trade_received_at: Some(ms(1100)),
                    last_included_received_at: Some(ms(1800)),
                },
                sources: [
                    SourceChannel::Trades,
                    SourceChannel::Book,
                    SourceChannel::Ticker,
                    SourceChannel::Liquidations,
                    SourceChannel::Heartbeat,
                ]
                .map(|channel| DecisionSource {
                    channel,
                    quality: if channel == SourceChannel::Trades {
                        Quality::Ready
                    } else {
                        Quality::WarmingUp
                    },
                    last_successful_frame: (channel == SourceChannel::Trades).then(|| ms(1800)),
                }),
                decision_at: Some(ms(2750)),
            }),
        };
        let receipt = ObservationReceipt {
            session_id: session,
            journal_key: Some("live/fixture.control.ndjson".into()),
            observation_id: observation.id.clone(),
            observation_sha256: hex::encode(Sha256::digest(serde_json::to_vec(&observation)?)),
            key,
            profile_name: Some("flow".into()),
            activation_id: Some(activation),
            decision_sequence: 4,
            decision_sha256: "a".repeat(64),
            result_sha256: "b".repeat(64),
        };
        let mut declaration = Declaration {
            id: "one".into(),
            owner: "fixture".into(),
            revision: 2,
            applied_revision: Some(2),
            spec: Spec {
                enabled: true,
                venue: MarketVenue::Bybit,
                market: Market::Linear,
                symbols: vec!["BTCUSDT".into()],
                profile: "flow".into(),
                events: vec![EventType::FlowBurst, EventType::LargeTrade],
                required_quality: RequiredQuality::Complete,
                max_age_ms: 1000,
            },
        };
        let routes = vec![("one".into(), 2), ("two".into(), 7)];
        // The large trade is already expired at the actual decision, but the window is not.
        let result = convert_research(
            &observation,
            &receipt,
            generation,
            &routes,
            &declaration,
            Audience::Shadow,
        )?;
        assert_eq!(result.len(), 1);
        assert!(matches!(result[0].payload(), Payload::FlowBurst(_)));
        assert_eq!(result[0].decision_available_at(), Some(ms(2750)));
        assert_eq!(result[0].observation_receipt(), Some(&receipt));
        let wire = serde_json::to_value(result[0].event_at(ms(2800))?)?;
        assert_eq!(
            wire["received_at"],
            ms(1800).format(&time::format_description::well_known::Rfc3339)?
        );
        assert_eq!(wire["data"]["net_usdt"], "150");
        assert!(
            convert_research(
                &observation,
                &receipt,
                generation,
                &[("one".into(), 2), ("one".into(), 1)],
                &declaration,
                Audience::Shadow
            )
            .is_err()
        );
        declaration.id = "two".into();
        declaration.revision = 7;
        declaration.applied_revision = Some(7);
        let later = convert_research(
            &observation,
            &receipt,
            generation,
            &routes,
            &declaration,
            Audience::Operational,
        )?;
        assert_eq!(later[0].observation_id(), result[0].observation_id());
        assert_ne!(later[0].id(), result[0].id());
        declaration.applied_revision = Some(6);
        assert!(
            convert_research(
                &observation,
                &receipt,
                generation,
                &routes,
                &declaration,
                Audience::Shadow
            )
            .is_err()
        );
        declaration.applied_revision = Some(7);
        observation.facts.as_mut().unwrap().window.buy_notional += Decimal::ONE;
        assert!(
            convert_research(
                &observation,
                &receipt,
                generation,
                &routes,
                &declaration,
                Audience::Shadow
            )
            .is_err()
        );
        Ok(())
    }
}
