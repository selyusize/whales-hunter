use crate::observation::entity::market_event::market_event::{MarketKind, MarketVenue, Side};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketQuality {
    Ready,
    WarmingUp,
    Gap,
    Stale,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MarketImpulse {
    pub id: String,
    pub occurred_ms: i64,
    pub available_ms: i64,
    pub side: Side,
    pub percentile: Decimal,
    pub mid_move_bps: Decimal,
    pub dominance: Decimal,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MarketSnapshot {
    pub primary: MarketVenue,
    pub provider: String,
    pub base: String,
    pub symbol: String,
    pub quote: String,
    pub market: MarketKind,
    pub observed_ms: i64,
    pub available_ms: i64,
    pub quality: MarketQuality,
    pub clock_uncertainty_ms: u64,
    pub coverage_from_ms: Option<i64>,
    pub coverage_until_ms: Option<i64>,
    pub impulse: Option<MarketImpulse>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketComparisonKind {
    InsufficientData,
    Local,
    DerivativesAligned,
    SpotConfirmed,
    DerivativesAndSpot,
    Divergent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketEvidenceQuality {
    Ready,
    Missing,
    Unavailable,
    Conflict,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct MarketEvidence {
    pub primary: MarketVenue,
    pub provider: Option<String>,
    pub market: Option<MarketKind>,
    pub quote: Option<String>,
    pub quality: MarketEvidenceQuality,
    pub age_ms: Option<i64>,
    pub duplicate_providers: usize,
    pub full_preceding_coverage: bool,
    pub impulse: Option<MarketImpulse>,
    pub lag_exchange_ms: Option<i64>,
    pub lead_available_ms: Option<i64>,
    pub preceding_250ms: bool,
    pub preceding_1s: bool,
    pub preceding_5s: bool,
    pub ordering_uncertain: bool,
    pub clock_uncertainty_ms: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Comparison {
    pub cutoff_ms: i64,
    pub target_id: Option<String>,
    pub base: Option<String>,
    pub kind: MarketComparisonKind,
    pub independent_confirmations: usize,
    pub sources: Vec<MarketEvidence>,
}
