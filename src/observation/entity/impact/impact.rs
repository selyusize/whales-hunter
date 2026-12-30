use rust_decimal::Decimal;
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ImpactMissing {
    WindowIncomplete,
    UnknownBlockFlag,
    InstrumentMismatch,
    MissingStartBook,
    LateStartBook,
    BookGap,
    StaleBook,
    MissingEndBook,
    Arithmetic,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Impact {
    pub ofi: Decimal,
    pub normalized_ofi: Option<Decimal>,
    pub mid_move_bps: Option<Decimal>,
    pub spread_bps: Option<Decimal>,
    pub depth_imbalance: Option<Decimal>,
    pub opposing_depth_before: Option<Decimal>,
    pub opposing_depth_decrease: Option<Decimal>,
    pub flow_to_depth: Option<Decimal>,
    pub bid_depth_5bps: Option<Decimal>,
    pub ask_depth_5bps: Option<Decimal>,
    pub bid_depth_10bps: Option<Decimal>,
    pub ask_depth_10bps: Option<Decimal>,
    pub distinct_prices: usize,
    pub min_price: Option<Decimal>,
    pub max_price: Option<Decimal>,
    pub opposing_quote_shift: Option<Decimal>,
    pub replenishments: usize,
    pub replenishment_price: Option<Decimal>,
    pub unmatched_decreases: usize,
    pub largest_unmatched_decrease: Option<Decimal>,
    pub passage: bool,
    pub possible_absorption: bool,
    pub missing_depth: bool,
    pub missing_tick: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ImpactAssessment {
    pub impact: Option<Impact>,
    pub missing: Option<ImpactMissing>,
}
