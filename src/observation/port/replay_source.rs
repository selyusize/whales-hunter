use crate::observation::entity::market_event::market_event::MarketEvent;
use std::path::Path;

pub enum SourceEntry {
    Event(Box<MarketEvent>),
    Gap(String),
}

pub trait ReplaySource {
    fn read(&self, path: &Path) -> Vec<SourceEntry>;
}
