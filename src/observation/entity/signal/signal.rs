use crate::observation::entity::market_event::market_event::Side;
use rust_decimal::Decimal;
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Detector {
    Single,
    Net,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Signal {
    pub detector: Detector,
    pub side: Side,
    pub amount: Decimal,
    pub threshold: Decimal,
    pub window_start_ms: i64,
    pub available_at_ms: i64,
    pub trade_id: Option<String>,
}
