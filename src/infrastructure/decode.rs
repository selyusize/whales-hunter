use super::archive::writer::RawFrame;
use crate::{
    Venue,
    observation::entity::market_event::market_event::{
        Level, MarketData, MarketEvent, MarketKind, MarketVenue,
    },
};
use rust_decimal::Decimal;

impl From<Venue> for MarketVenue {
    fn from(venue: Venue) -> Self {
        match venue {
            Venue::Bybit => Self::Bybit,
            Venue::Binance => Self::Binance,
            Venue::Coinbase => Self::Coinbase,
            Venue::Hyperliquid => Self::Hyperliquid,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("Некорректный JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Некорректное поле: {0}")]
    Invalid(&'static str),
    #[error("Некорректное десятичное значение: {0}")]
    Decimal(#[from] rust_decimal::Error),
}

pub(crate) fn positive(value: &str) -> Result<Decimal, DecodeError> {
    let value = Decimal::from_str_exact(value)?;
    if value <= Decimal::ZERO {
        return Err(DecodeError::Invalid("price/qty"));
    }
    Ok(value)
}

pub(crate) fn nonnegative(value: &str) -> Result<Decimal, DecodeError> {
    let value = Decimal::from_str_exact(value)?;
    if value < Decimal::ZERO {
        return Err(DecodeError::Invalid("qty/openInterest"));
    }
    Ok(value)
}

pub(crate) fn levels(rows: Vec<[String; 2]>) -> Result<Vec<Level>, DecodeError> {
    rows.into_iter()
        .map(|[price, qty]| {
            Ok(Level {
                price: positive(&price)?,
                qty: nonnegative(&qty)?,
            })
        })
        .collect()
}

// У всех подписанных инструментов размер исполнения выражен в базовом активе.
pub(crate) fn event(
    frame: &RawFrame,
    symbol: &str,
    index: usize,
    time_ms: Option<i64>,
    sequence: Option<u64>,
    data: MarketData,
) -> Result<MarketEvent, DecodeError> {
    let (market, base, quote) = match (frame.venue, symbol) {
        (Venue::Binance, "BTCUSDT" | "ETHUSDT") => {
            (MarketKind::LinearPerpetual, &symbol[..3], "USDT")
        }
        (Venue::Coinbase, "BTC-USD" | "ETH-USD") => (MarketKind::Spot, &symbol[..3], "USD"),
        (Venue::Hyperliquid, "BTC" | "ETH") => (MarketKind::Perpetual, symbol, "USD"),
        _ => return Err(DecodeError::Invalid("venue/symbol")),
    };
    if time_ms.is_some_and(|t| t <= 0) {
        return Err(DecodeError::Invalid("time"));
    }
    Ok(MarketEvent {
        venue: frame.venue.into(),
        provider_id: frame.venue.into(),
        market,
        symbol: symbol.into(),
        base: base.into(),
        quote: quote.into(),
        session_id: frame.session_id,
        frame_sequence: frame.sequence,
        event_index: index,
        adapter_version: frame.adapter_version.clone(),
        received_at: Some(frame.received_at),
        exchange_at: None,
        exchange_time_ms: time_ms,
        exchange_sequence: sequence,
        data,
    })
}
