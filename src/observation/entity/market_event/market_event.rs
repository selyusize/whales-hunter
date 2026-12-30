use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketVenue {
    Bybit,
    Binance,
    Coinbase,
    Hyperliquid,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    LinearPerpetual,
    Spot,
    Perpetual,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateKind {
    Snapshot,
    Delta,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "aggregation", rename_all = "snake_case")]
pub enum Execution {
    Individual,
    Match {
        maker_order_id: String,
        taker_order_id: String,
    },
    Aggregate {
        first_trade_id: u64,
        last_trade_id: u64,
    },
    OnChain {
        hash: String,
        users: [String; 2],
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    #[serde(flatten)]
    pub execution: Execution,
    pub id: String,
    pub side: Side,
    pub price: Decimal,
    pub qty: Decimal,
    pub executed_at_ms: i64,
    pub block_trade: Option<bool>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Level {
    pub price: Decimal,
    pub qty: Decimal,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BookUpdate {
    pub update_kind: UpdateKind,
    pub update_id: Option<u64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub engine_time_ms: Option<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TickerUpdate {
    pub update_kind: UpdateKind,
    pub mark_price: Option<Decimal>,
    pub index_price: Option<Decimal>,
    pub funding_rate: Option<Decimal>,
    pub open_interest: Option<Decimal>,
    pub single_open_interest: Option<Decimal>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Liquidation {
    pub liquidated_side: Side,
    pub bankruptcy_price: Decimal,
    pub qty: Decimal,
    pub executed_at_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MarketData {
    Trade(Trade),
    Heartbeat { last_trade_id: u64 },
    Book(BookUpdate),
    Ticker(TickerUpdate),
    Liquidation(Liquidation),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MarketEvent {
    pub venue: MarketVenue,
    pub provider_id: MarketVenue,
    pub market: MarketKind,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    pub session_id: Uuid,
    pub frame_sequence: u64,
    pub event_index: usize,
    pub adapter_version: String,
    #[serde(with = "time::serde::rfc3339::option")]
    pub received_at: Option<OffsetDateTime>,
    #[serde(
        default,
        with = "time::serde::rfc3339::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub exchange_at: Option<OffsetDateTime>,
    pub exchange_time_ms: Option<i64>,
    pub exchange_sequence: Option<u64>,
    pub data: MarketData,
}
