use crate::{
    InstrumentKey, Quality,
    observation::command::ingest::command::{DetectorReadiness, IngestResult},
};

#[derive(Clone, serde::Serialize)]
pub(crate) struct SourceStatus {
    pub key: InstrumentKey,
    pub session_id: uuid::Uuid,
    pub transport_ready: bool,
    pub trades: Quality,
    pub book: Quality,
    pub ticker: Quality,
    pub liquidations: Quality,
    pub heartbeat: Quality,
    pub flow_usable: bool,
    pub book_usable: bool,
    pub detectors: DetectorReadiness,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub named_detectors: std::collections::BTreeMap<String, DetectorReadiness>,
}

impl From<&IngestResult> for SourceStatus {
    fn from(result: &IngestResult) -> Self {
        Self {
            key: result.key.clone(),
            session_id: result.session_id,
            transport_ready: result.transport_ready,
            trades: result.trades_quality,
            book: result.book_quality,
            ticker: result.ticker_quality,
            liquidations: result.liquidation_quality,
            heartbeat: result.heartbeat_quality,
            flow_usable: result.flow_usable,
            book_usable: result.book_usable,
            detectors: result.detectors,
            named_detectors: result.named_detectors.clone(),
        }
    }
}
