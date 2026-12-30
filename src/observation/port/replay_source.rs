use crate::observation::entity::{
    archive_segment::archive_segment::ArchiveSegment,
    market_event::market_event::{MarketEvent, MarketVenue},
};
use std::path::Path;

pub enum SourceEntry {
    Boundary(ArchiveSegment),
    Event(Box<MarketEvent>),
    Gap {
        venue: Option<MarketVenue>,
        reason: String,
    },
}

pub trait ReplaySource {
    fn read(&self, path: &Path) -> Box<dyn Iterator<Item = SourceEntry>>;
}
