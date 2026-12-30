use crate::observation::entity::market_event::market_event::{MarketEvent, MarketVenue};
use std::path::Path;

pub enum SourceEntry {
    Event(Box<MarketEvent>),
    Gap {
        venue: Option<MarketVenue>,
        reason: String,
    },
}

pub trait ReplaySource {
    fn read(&self, path: &Path) -> Vec<SourceEntry>;
}
