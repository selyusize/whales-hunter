use crate::observation::entity::market_event::market_event::MarketEvent;
use serde::{Deserialize, Serialize};
#[derive(Serialize, Deserialize)]
pub struct Command {
    pub cutoff_ms: i64,
    pub source_complete: bool,
    pub events: Vec<MarketEvent>,
}
