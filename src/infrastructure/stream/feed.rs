use super::super::{archive::writer::RawFrame, binance, bybit, coinbase, hyperliquid};
use crate::{
    Error, Venue,
    observation::entity::{
        instrument::instrument::{FeedInput, InstrumentKey, SourceChannel},
        market_event::market_event::{MarketKind, MarketVenue},
    },
};
use serde_json::Value;
use std::{sync::Arc, time::Instant};
use uuid::Uuid;

pub(crate) enum RecoveryRequest {
    Book(String),
    Trades(String),
}

pub(super) type Sink =
    Arc<dyn Fn(FeedInput) -> Result<Option<RecoveryRequest>, Error> + Send + Sync>;

pub(super) fn keys(venue: Venue) -> [InstrumentKey; 2] {
    let (venue, market, symbols) = match venue {
        Venue::Bybit => (
            MarketVenue::Bybit,
            MarketKind::LinearPerpetual,
            ["BTCUSDT", "ETHUSDT"],
        ),
        Venue::Binance => (
            MarketVenue::Binance,
            MarketKind::LinearPerpetual,
            ["BTCUSDT", "ETHUSDT"],
        ),
        Venue::Coinbase => (
            MarketVenue::Coinbase,
            MarketKind::Spot,
            ["BTC-USD", "ETH-USD"],
        ),
        Venue::Hyperliquid => (
            MarketVenue::Hyperliquid,
            MarketKind::Perpetual,
            ["BTC", "ETH"],
        ),
    };
    symbols.map(|symbol| InstrumentKey {
        venue,
        market,
        symbol: symbol.into(),
    })
}

pub(super) fn begin(sink: &Sink, venue: Venue, session_id: Uuid) -> Result<(), Error> {
    for key in keys(venue) {
        sink(FeedInput::Begin { key, session_id })?;
    }
    Ok(())
}

pub(super) fn subscribed(
    sink: &Sink,
    venue: Venue,
    session_id: Uuid,
    at: Instant,
) -> Result<(), Error> {
    for key in keys(venue) {
        sink(FeedInput::SubscribedAt {
            key,
            session_id,
            at,
        })?;
    }
    Ok(())
}

pub(super) fn finish(
    sink: &Sink,
    venue: Venue,
    session_id: Uuid,
    reason: &str,
) -> Result<(), Error> {
    for key in keys(venue) {
        if reason == "shutdown" {
            sink(FeedInput::End { key, session_id })?;
        } else {
            sink(FeedInput::Gap {
                key,
                session_id,
                channel: SourceChannel::All,
            })?;
        }
    }
    Ok(())
}

pub(super) fn ingest(
    sink: &Sink,
    frame: &RawFrame,
    channel: &str,
    value: &Value,
    at: Instant,
    report: &mut super::report::Report,
) -> Result<Vec<RecoveryRequest>, Error> {
    let mut recoveries = Vec::new();
    let decode = match frame.venue {
        Venue::Bybit => bybit::decode::decode,
        Venue::Binance => binance::decode::decode,
        Venue::Coinbase => coinbase::decode::decode,
        Venue::Hyperliquid => hyperliquid::decode::decode,
    };
    match decode(frame) {
        Ok(events) => {
            for event in events {
                let received = frame
                    .received_at
                    .unix_timestamp_nanos()
                    .div_euclid(1_000_000);
                let lag = event
                    .exchange_time_ms
                    .and_then(|ms| i64::try_from(received - i128::from(ms)).ok());
                report.decoded(channel, &event.symbol, lag);
                if let Some(symbol) = sink(FeedInput::TimedEvent {
                    event: Box::new(event),
                    at,
                })? {
                    recoveries.push(symbol);
                }
            }
        }
        Err(error) => {
            let source = match channel {
                "publicTrade" | "aggTrade" | "matches" | "trades" => SourceChannel::Trades,
                "orderbook.50" | "level2_batch" => SourceChannel::Book,
                "tickers" => SourceChannel::Ticker,
                "allLiquidation" => SourceChannel::Liquidations,
                "heartbeat" => SourceChannel::Heartbeat,
                _ => SourceChannel::All,
            };
            let symbols = match frame.venue {
                Venue::Bybit => value["topic"]
                    .as_str()
                    .and_then(|topic| topic.rsplit_once('.'))
                    .map(|(_, s)| vec![s]),
                Venue::Binance => value["s"].as_str().map(|s| vec![s]),
                Venue::Coinbase => value["product_id"].as_str().map(|s| vec![s]),
                Venue::Hyperliquid => value["data"].as_array().and_then(|rows| {
                    rows.iter()
                        .map(|row| row["coin"].as_str())
                        .collect::<Option<Vec<_>>>()
                }),
            };
            let keys = keys(frame.venue);
            let targeted = symbols.as_ref().is_some_and(|symbols| {
                !symbols.is_empty()
                    && symbols
                        .iter()
                        .all(|symbol| keys.iter().any(|key| key.symbol == *symbol))
            });
            for key in keys {
                if targeted
                    && !symbols
                        .as_ref()
                        .is_some_and(|symbols| symbols.contains(&key.symbol.as_str()))
                {
                    continue;
                }
                report.decode_gap(channel, &key.symbol);
                if let Some(symbol) = sink(FeedInput::Gap {
                    key,
                    session_id: frame.session_id,
                    channel: source,
                })? {
                    recoveries.push(symbol);
                }
            }
            tracing::warn!(venue=%frame.venue, session_id=%frame.session_id, sequence=frame.sequence, %error, "Кадр записан, но не декодирован");
        }
    }
    Ok(recoveries)
}

pub(super) fn tick(
    sink: &Sink,
    venue: Venue,
    session_id: Uuid,
    at: Instant,
) -> Result<Vec<RecoveryRequest>, Error> {
    let mut recoveries = Vec::new();
    for key in keys(venue) {
        if let Some(symbol) = sink(FeedInput::Tick {
            key,
            session_id,
            at,
        })? {
            recoveries.push(symbol);
        }
    }
    Ok(recoveries)
}

pub(super) fn recovery_started(
    sink: &Sink,
    venue: Venue,
    symbol: &str,
    session_id: Uuid,
) -> Result<(), Error> {
    if let Some(key) = keys(venue).into_iter().find(|key| key.symbol == symbol) {
        sink(FeedInput::BookRecoveryStarted { key, session_id })?;
    }
    Ok(())
}

pub(super) fn resubscribed(
    sink: &Sink,
    venue: Venue,
    symbol: &str,
    session_id: Uuid,
    at: Instant,
) -> Result<(), Error> {
    if let Some(key) = keys(venue).into_iter().find(|key| key.symbol == symbol) {
        sink(FeedInput::BookResubscribed {
            key,
            session_id,
            at,
        })?;
    }
    Ok(())
}
