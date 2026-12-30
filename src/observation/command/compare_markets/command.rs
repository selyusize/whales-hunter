use crate::observation::entity::cross_market::cross_market::MarketSnapshot;
use serde::{Deserialize, Serialize};
#[derive(Deserialize, Serialize)]
pub struct Command {
    pub cutoff_ms: i64,
    pub markets: Vec<MarketSnapshot>,
}
