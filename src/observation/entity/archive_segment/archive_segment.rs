use crate::observation::entity::market_event::market_event::MarketVenue;
use std::collections::HashMap;
use uuid::Uuid;

pub struct ArchiveSegment {
    pub venue: MarketVenue,
    pub session_id: Uuid,
    pub first: u64,
    pub last: u64,
    pub end: String,
}

#[derive(Default)]
pub struct Continuity {
    last: HashMap<MarketVenue, ArchiveSegment>,
}

impl Continuity {
    pub fn observe(&mut self, segment: ArchiveSegment) -> Option<String> {
        let venue = segment.venue;
        let previous = self.last.insert(venue, segment)?;
        let current = self.last.get(&venue)?;
        if previous.session_id != current.session_id {
            return Some(format!(
                "Смена сессии архива: {} -> {}",
                previous.session_id, current.session_id
            ));
        }
        let expected = previous.last.checked_add(1);
        if expected != Some(current.first) || previous.end != "rotation" {
            return Some(format!(
                "Разрыв между сегментами: сессия {}, предыдущий {}..{} ({}), следующий {}..{}",
                current.session_id,
                previous.first,
                previous.last,
                previous.end,
                current.first,
                current.last
            ));
        }
        None
    }
}
