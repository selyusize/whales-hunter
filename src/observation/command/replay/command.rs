use crate::observation::entity::market_event::market_event::MarketEvent;
use serde::Serialize;
use std::path::PathBuf;

pub struct Command {
    pub segments: Vec<PathBuf>,
}

pub type ReplayInput = Command;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReplayEntry {
    Event { event: Box<MarketEvent> },
    Gap { segment: PathBuf, reason: String },
}

#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct ReplayReport {
    pub entries: Vec<ReplayEntry>,
    pub duplicate_trades: usize,
    pub conflicting_trades: usize,
}
