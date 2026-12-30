use crate::observation::entity::market_event::market_event::Trade;
use serde::Serialize;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RecentTrade {
    pub symbol: String,
    pub exchange_sequence: u64,
    pub trade: Trade,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecentWindow {
    pub symbol: String,
    pub response_time_ms: i64,
    pub sha256: String,
    pub rows: Vec<RecentTrade>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileStatus {
    AnchorsMatched,
    MissingBoundary,
    ConflictingTrade,
    AmbiguousOrder,
    InconsistentWindow,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct ReconcileReport {
    pub symbol: String,
    pub before_id: String,
    pub after_id: String,
    pub status: ReconcileStatus,
    pub ws_gap_observed: bool,
    pub completeness_proven: bool,
    pub response_time_ms: i64,
    pub response_sha256: String,
    pub source: &'static str,
    pub returned_rows: usize,
    pub matched_rows: usize,
    pub candidates: Vec<RecentTrade>,
    pub reason: String,
}
