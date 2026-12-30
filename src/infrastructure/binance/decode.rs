use super::super::{
    archive::writer::RawFrame,
    decode::{DecodeError, event, positive},
};
use crate::observation::entity::market_event::market_event::{
    Execution, MarketData, MarketEvent, Side, Trade,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(untagged)]
enum Message {
    Aggregate {
        e: String,
        #[serde(rename = "E")]
        event_time: i64,
        s: String,
        a: u64,
        p: String,
        q: String,
        f: u64,
        l: u64,
        #[serde(rename = "T")]
        trade_time: i64,
        m: bool,
    },
    Ack {
        id: u64,
        result: (),
    },
}

pub fn decode(frame: &RawFrame) -> Result<Vec<MarketEvent>, DecodeError> {
    match serde_json::from_str(&frame.payload)? {
        Message::Ack { id: 1, result: () } => Ok(Vec::new()),
        Message::Aggregate {
            e,
            event_time,
            s,
            a,
            p,
            q,
            f,
            l,
            trade_time,
            m,
        } if e == "aggTrade" && f <= l && trade_time > 0 => {
            let trade = Trade {
                execution: Execution::Aggregate {
                    first_trade_id: f,
                    last_trade_id: l,
                },
                id: a.to_string(),
                // m=true означает, что покупатель был мейкером.
                side: if m { Side::Sell } else { Side::Buy },
                price: positive(&p)?,
                qty: positive(&q)?,
                executed_at_ms: trade_time,
                block_trade: None,
            };
            Ok(vec![event(
                frame,
                &s,
                0,
                Some(event_time),
                None,
                MarketData::Trade(trade),
            )?])
        }
        _ => Err(DecodeError::Invalid("aggTrade")),
    }
}
