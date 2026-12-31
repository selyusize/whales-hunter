use crate::observation::entity::{
    instrument_key::instrument_key::InstrumentKey, market_event::market_event::MarketEvent,
    subscription::application::Request,
};
use std::time::Instant;
use uuid::Uuid;

#[derive(Debug)]
pub enum TransportNotice {
    Connected {
        session: Uuid,
    },
    Command(crate::observation::entity::journal_input::journal_input::TransportCommand),
    Acknowledged {
        request: Request,
        accepted: bool,
        frame_sequence: u64,
        received_at: time::OffsetDateTime,
        at: Instant,
    },
    Tick {
        session: Uuid,
        at: Instant,
    },
    Data {
        key: InstrumentKey,
        session: Uuid,
        frame_sequence: u64,
        received_at: time::OffsetDateTime,
        events: Vec<MarketEvent>,
        at: Instant,
    },
    Closed {
        session: Uuid,
        last_frame: u64,
        frames_sha256: String,
        reason: &'static str,
    },
}
