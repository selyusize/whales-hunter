use super::super::{
    archive::writer::RawFrame,
    decode::{DecodeError, event, levels, nonnegative, positive},
    stream::Event,
};
use crate::observation::entity::market_event::market_event::{
    BookUpdate, Execution, Level, MarketData, MarketEvent, Side, Trade, UpdateKind,
};
use serde::Deserialize;
use time::OffsetDateTime;

#[derive(Deserialize)]
struct Packet {
    product_id: String,
    sequence: Option<u64>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    time: Option<OffsetDateTime>,
    #[serde(flatten)]
    message: Message,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Message {
    Match {
        trade_id: u64,
        maker_order_id: String,
        taker_order_id: String,
        side: String,
        price: String,
        size: String,
    },
    LastMatch,
    Heartbeat {
        last_trade_id: u64,
    },
    Snapshot {
        bids: Vec<[String; 2]>,
        asks: Vec<[String; 2]>,
    },
    #[serde(rename = "l2update")]
    Update {
        changes: Vec<[String; 3]>,
    },
}

pub fn decode(frame: &RawFrame) -> Result<Vec<MarketEvent>, DecodeError> {
    let value: serde_json::Value = serde_json::from_str(&frame.payload)?;
    if value["type"] == "subscriptions" {
        return match (super::socket::protocol().parse)(&value) {
            Event::Ack(_) => Ok(Vec::new()),
            _ => Err(DecodeError::Invalid("subscriptions")),
        };
    }
    let packet: Packet = serde_json::from_value(value)?;
    let ms = packet
        .time
        .map(|t| (t.unix_timestamp_nanos() / 1_000_000) as i64);
    if ms.is_none() && !matches!(packet.message, Message::Snapshot { .. }) {
        return Err(DecodeError::Invalid("time"));
    }
    let data = match packet.message {
        Message::LastMatch => return Ok(Vec::new()),
        Message::Match {
            trade_id,
            maker_order_id,
            taker_order_id,
            side,
            price,
            size,
        } => {
            if maker_order_id.is_empty() || taker_order_id.is_empty() {
                return Err(DecodeError::Invalid("order_id"));
            }
            MarketData::Trade(Trade {
                execution: Execution::Match {
                    maker_order_id,
                    taker_order_id,
                },
                id: trade_id.to_string(),
                side: match side.as_str() {
                    "sell" => Side::Buy,
                    "buy" => Side::Sell,
                    _ => Side::Unknown,
                },
                price: positive(&price)?,
                qty: positive(&size)?,
                executed_at_ms: ms.ok_or(DecodeError::Invalid("time"))?,
                block_trade: None,
            })
        }
        Message::Heartbeat { last_trade_id } => MarketData::Heartbeat { last_trade_id },
        Message::Snapshot { bids, asks } => MarketData::Book(BookUpdate {
            update_kind: UpdateKind::Snapshot,
            update_id: None,
            bids: levels(bids)?,
            asks: levels(asks)?,
            engine_time_ms: None,
        }),
        Message::Update { changes } => {
            let mut bids = Vec::new();
            let mut asks = Vec::new();
            for [side, price, qty] in changes {
                let target = match side.as_str() {
                    "buy" => &mut bids,
                    "sell" => &mut asks,
                    _ => return Err(DecodeError::Invalid("changes.side")),
                };
                target.push(Level {
                    price: positive(&price)?,
                    qty: nonnegative(&qty)?,
                });
            }
            MarketData::Book(BookUpdate {
                update_kind: UpdateKind::Delta,
                update_id: None,
                bids,
                asks,
                engine_time_ms: None,
            })
        }
    };
    let mut result = event(frame, &packet.product_id, 0, ms, packet.sequence, data)?;
    result.exchange_at = packet.time;
    Ok(vec![result])
}
