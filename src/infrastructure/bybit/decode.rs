use super::super::archive::writer::RawFrame;
use crate::{
    Venue,
    observation::entity::market_event::market_event::{
        BookUpdate, Level, Liquidation, MarketData, MarketEvent, MarketKind, MarketVenue, Side,
        TickerUpdate, Trade, UpdateKind,
    },
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("Некорректный JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Некорректное поле: {0}")]
    Invalid(&'static str),
    #[error("Некорректное десятичное значение: {0}")]
    Decimal(#[from] rust_decimal::Error),
}

#[derive(Deserialize)]
struct Packet<T> {
    ts: i64,
    #[serde(rename = "type")]
    update_type: Option<String>,
    cs: Option<u64>,
    cts: Option<i64>,
    data: T,
}

#[derive(Deserialize)]
struct TradeRow {
    #[serde(rename = "i")]
    id: String,
    #[serde(rename = "T")]
    time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "v")]
    qty: String,
    seq: Option<u64>,
    #[serde(rename = "BT")]
    block_trade: Option<bool>,
}

#[derive(Deserialize)]
struct BookRow {
    s: String,
    u: u64,
    seq: u64,
    b: Vec<[String; 2]>,
    a: Vec<[String; 2]>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TickerRow {
    symbol: String,
    mark_price: Option<String>,
    index_price: Option<String>,
    funding_rate: Option<String>,
    open_interest: Option<String>,
    single_open_interest: Option<String>,
}

#[derive(Deserialize)]
struct LiquidationRow {
    #[serde(rename = "T")]
    time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "v")]
    qty: String,
}

fn side(value: &str) -> Result<Side, DecodeError> {
    match value {
        "Buy" => Ok(Side::Buy),
        "Sell" => Ok(Side::Sell),
        _ => Err(DecodeError::Invalid("S")),
    }
}

fn update_kind(value: Option<&str>) -> Result<UpdateKind, DecodeError> {
    match value {
        Some("snapshot") => Ok(UpdateKind::Snapshot),
        Some("delta") => Ok(UpdateKind::Delta),
        _ => Err(DecodeError::Invalid("type")),
    }
}

pub(super) fn positive(value: &str) -> Result<Decimal, DecodeError> {
    let value = Decimal::from_str_exact(value)?;
    if value <= Decimal::ZERO {
        return Err(DecodeError::Invalid("price/qty"));
    }
    Ok(value)
}

fn nonnegative(value: &str) -> Result<Decimal, DecodeError> {
    let value = Decimal::from_str_exact(value)?;
    if value < Decimal::ZERO {
        return Err(DecodeError::Invalid("qty/openInterest"));
    }
    Ok(value)
}

fn levels(rows: Vec<[String; 2]>) -> Result<Vec<Level>, DecodeError> {
    rows.into_iter()
        .map(|[price, qty]| {
            Ok(Level {
                price: positive(&price)?,
                qty: nonnegative(&qty)?,
            })
        })
        .collect()
}

pub fn decode(frame: &RawFrame) -> Result<Vec<MarketEvent>, DecodeError> {
    if !matches!(frame.venue, Venue::Bybit) {
        return Err(DecodeError::Invalid("venue"));
    }
    let value: Value = serde_json::from_str(&frame.payload)?;
    if value.get("op").is_some() {
        return match (value["op"].as_str(), value["success"].as_bool()) {
            (Some("subscribe"), Some(true)) if value["req_id"] == "1" => Ok(Vec::new()),
            (Some("pong"), _) => Ok(Vec::new()),
            (Some("ping"), Some(true)) if value["ret_msg"] == "pong" => Ok(Vec::new()),
            _ => Err(DecodeError::Invalid("op")),
        };
    }
    let (channel, symbol) = value["topic"]
        .as_str()
        .and_then(|topic| topic.rsplit_once('.'))
        .ok_or(DecodeError::Invalid("topic"))?;
    let base = match symbol {
        "BTCUSDT" => "BTC",
        "ETHUSDT" => "ETH",
        _ => return Err(DecodeError::Invalid("symbol")),
    };
    let envelope = |event_index, exchange_time_ms, exchange_sequence, data| MarketEvent {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: symbol.to_owned(),
        base: base.to_owned(),
        quote: "USDT".into(),
        session_id: frame.session_id,
        frame_sequence: frame.sequence,
        event_index,
        adapter_version: frame.adapter_version.clone(),
        received_at: Some(frame.received_at),
        exchange_time_ms: Some(exchange_time_ms),
        exchange_sequence,
        data,
    };
    match channel {
        "publicTrade" => {
            let packet: Packet<Vec<TradeRow>> = serde_json::from_str(&frame.payload)?;
            packet
                .data
                .into_iter()
                .enumerate()
                .map(|(index, row)| {
                    if row.symbol != symbol || row.id.is_empty() || row.time <= 0 {
                        return Err(DecodeError::Invalid("trade"));
                    }
                    Ok(envelope(
                        index,
                        packet.ts,
                        row.seq,
                        MarketData::Trade(Trade {
                            id: row.id,
                            side: side(&row.side)?,
                            price: positive(&row.price)?,
                            qty: positive(&row.qty)?,
                            executed_at_ms: row.time,
                            block_trade: row.block_trade,
                        }),
                    ))
                })
                .collect()
        }
        "orderbook.50" => {
            let packet: Packet<BookRow> = serde_json::from_str(&frame.payload)?;
            if packet.data.s != symbol {
                return Err(DecodeError::Invalid("data.s"));
            }
            Ok(vec![envelope(
                0,
                packet.ts,
                Some(packet.data.seq),
                MarketData::Book(BookUpdate {
                    update_kind: update_kind(packet.update_type.as_deref())?,
                    update_id: packet.data.u,
                    bids: levels(packet.data.b)?,
                    asks: levels(packet.data.a)?,
                    engine_time_ms: packet.cts,
                }),
            )])
        }
        "tickers" => {
            let packet: Packet<TickerRow> = serde_json::from_str(&frame.payload)?;
            let row = packet.data;
            if row.symbol != symbol {
                return Err(DecodeError::Invalid("data.symbol"));
            }
            Ok(vec![envelope(
                0,
                packet.ts,
                packet.cs,
                MarketData::Ticker(TickerUpdate {
                    update_kind: update_kind(packet.update_type.as_deref())?,
                    mark_price: row.mark_price.as_deref().map(positive).transpose()?,
                    index_price: row.index_price.as_deref().map(positive).transpose()?,
                    funding_rate: row
                        .funding_rate
                        .as_deref()
                        .map(Decimal::from_str_exact)
                        .transpose()?,
                    open_interest: row.open_interest.as_deref().map(nonnegative).transpose()?,
                    single_open_interest: row
                        .single_open_interest
                        .as_deref()
                        .map(nonnegative)
                        .transpose()?,
                }),
            )])
        }
        "allLiquidation" => {
            let packet: Packet<Vec<LiquidationRow>> = serde_json::from_str(&frame.payload)?;
            packet
                .data
                .into_iter()
                .enumerate()
                .map(|(index, row)| {
                    if row.symbol != symbol || row.time <= 0 {
                        return Err(DecodeError::Invalid("liquidation"));
                    }
                    Ok(envelope(
                        index,
                        packet.ts,
                        None,
                        MarketData::Liquidation(Liquidation {
                            liquidated_side: side(&row.side)?,
                            bankruptcy_price: positive(&row.price)?,
                            qty: positive(&row.qty)?,
                            executed_at_ms: row.time,
                        }),
                    ))
                })
                .collect()
        }
        _ => Err(DecodeError::Invalid("channel")),
    }
}
