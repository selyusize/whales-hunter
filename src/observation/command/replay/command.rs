use crate::observation::entity::market_event::market_event::{MarketEvent, MarketVenue};
use crate::observation::service::{coverage::Coverage, grouping::Score};
use serde::Serialize;
use std::path::PathBuf;

pub struct Command {
    pub segments: Vec<PathBuf>,
}

pub type ReplayInput = Command;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReplayEntry {
    Event {
        event: Box<MarketEvent>,
    },
    Gap {
        venue: Option<MarketVenue>,
        segment: PathBuf,
        reason: String,
    },
}

#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct ReplayReport {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coverage: Option<Coverage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coinbase_grouping: Option<Score>,
    pub entries: Vec<ReplayEntry>,
    pub duplicate_trades: usize,
    pub conflicting_trades: usize,
}
