use super::super::{
    archive::writer::RawFrame,
    decode::{DecodeError, event, positive},
    stream::Event,
};
use crate::observation::entity::market_event::market_event::{
    Execution, MarketData, MarketEvent, Side, Trade,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Row {
    coin: String,
    side: String,
    px: String,
    sz: String,
    time: i64,
    tid: u64,
    hash: String,
    users: [String; 2],
}

pub fn decode(frame: &RawFrame) -> Result<Vec<MarketEvent>, DecodeError> {
    let mut packet: serde_json::Value = serde_json::from_str(&frame.payload)?;
    match super::socket::parse(&packet) {
        Event::Ack(_) | Event::Pong => return Ok(Vec::new()),
        Event::Data(..) => {}
        Event::Rejected => return Err(DecodeError::Invalid("trades")),
    }
    let rows: Vec<Row> = serde_json::from_value(packet["data"].take())?;
    rows.into_iter()
        .enumerate()
        .map(|(index, row)| {
            if row.hash.is_empty() || row.users.iter().any(String::is_empty) {
                return Err(DecodeError::Invalid("hash/users"));
            }
            let trade = Trade {
                execution: Execution::OnChain {
                    hash: row.hash,
                    users: row.users,
                },
                id: row.tid.to_string(),
                side: match row.side.as_str() {
                    "B" => Side::Buy,
                    "A" => Side::Sell,
                    _ => Side::Unknown,
                },
                price: positive(&row.px)?,
                qty: positive(&row.sz)?,
                executed_at_ms: row.time,
                block_trade: None,
            };
            event(
                frame,
                &row.coin,
                index,
                Some(row.time),
                None,
                MarketData::Trade(trade),
            )
        })
        .collect()
}
