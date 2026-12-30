pub use crate::observation::entity::instrument::instrument::FeedInput;
use crate::observation::entity::{
    book::book::BookState,
    instrument::instrument::{InstrumentKey, Quality},
    research::research::ResearchObservation,
    ticker::ticker::TickerState,
};
use uuid::Uuid;

pub struct Command {
    pub input: FeedInput,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct IngestResult {
    pub key: InstrumentKey,
    pub session_id: Uuid,
    pub ignored: bool,
    pub changed: bool,
    pub transport_ready: bool,
    pub book: Option<BookState>,
    pub ticker: Option<TickerState>,
    pub book_quality: Quality,
    pub trades_quality: Quality,
    pub ticker_quality: Quality,
    pub liquidation_quality: Quality,
    pub heartbeat_quality: Quality,
    pub flow_usable: bool,
    pub book_usable: bool,
    pub request_book_recovery: bool,
    pub reason: Option<String>,
    pub research_observations: Vec<ResearchObservation>,
    pub research_late_trade: bool,
}
