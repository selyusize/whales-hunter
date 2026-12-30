use crate::observation::entity::{
    instrument_key::instrument_key::InstrumentKey, market_event::market_event::Side,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionChangeKind {
    Unchanged,
    Opened,
    Increased,
    Reduced,
    Closed,
    Flipped,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PositionChange {
    pub kind: PositionChangeKind,
    pub before_qty: Decimal,
    pub after_qty: Decimal,
    pub closed_qty: Decimal,
    pub opened_qty: Decimal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionQuality {
    Unknown,
    SnapshotOnly,
    Unreconciled,
    Reconciled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PositionSnapshot {
    pub qty: Decimal,
    pub observed_ms: i64,
    pub available_ms: i64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceSource {
    PublicTrade,
    UserFills,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PositionFill {
    pub id: String,
    pub account_ref: String,
    pub key: InstrumentKey,
    pub side: Side,
    pub qty: Decimal,
    pub price: Decimal,
    pub executed_ms: i64,
    pub available_ms: i64,
    pub source: EvidenceSource,
    pub start_position: Option<Decimal>,
}

#[derive(Clone, Debug, Serialize)]
pub struct EvidenceRef {
    pub id: String,
    pub executed_ms: i64,
    pub available_ms: i64,
    pub sources: Vec<EvidenceSource>,
}

#[derive(Serialize)]
pub struct PositionReport {
    pub key: InstrumentKey,
    pub account_ref: String,
    pub cutoff_ms: i64,
    pub observed_ms: Option<i64>,
    pub available_ms: Option<i64>,
    pub quality: PositionQuality,
    pub change: Option<PositionChange>,
    pub confirmed: Option<PositionChange>,
    pub unique_fills: usize,
    pub duplicates: usize,
    pub evidence_refs: Vec<EvidenceRef>,
    pub reason: Option<String>,
}
