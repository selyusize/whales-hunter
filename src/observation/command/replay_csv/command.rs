use crate::observation::service::baseline::WindowBaseline;
use crate::observation::service::{pilot::Outcomes, sliding::Comparison};
use rust_decimal::Decimal;
use serde::Serialize;
use std::path::PathBuf;

pub struct Command {
    pub archives: Vec<PathBuf>,
    pub coverage_manifest_sha256: Option<String>,
}

#[derive(Serialize)]
pub struct Day {
    pub symbol: String,
    pub date: String,
    pub sha256: String,
    pub rows: usize,
    pub unknown_seconds: usize,
    pub fixed_baseline: WindowBaseline,
    pub sliding_baseline: WindowBaseline,
    pub p999_trade: Decimal,
    pub large_trades: usize,
    pub qualifying_seconds: usize,
    pub missed_seconds: usize,
}

#[derive(Serialize)]
pub struct Pilot {
    pub symbol: String,
    pub date: String,
    pub trained_on: String,
    #[serde(flatten)]
    pub outcomes: Outcomes,
}

#[derive(Serialize)]
pub struct WindowComparison {
    pub symbol: String,
    pub date: String,
    pub trained_on: String,
    pub fixed: Comparison,
    pub sliding: Comparison,
    pub late_trades: Option<usize>,
}

#[derive(Serialize)]
pub struct Parameters {
    pub large_usdt: Decimal,
    pub dominance_percent: u8,
    pub quantile_per_mille: usize,
    pub cooldown_seconds: usize,
    pub price_offsets_seconds: [usize; 2],
    pub move_bps: u32,
}

#[derive(Serialize)]
pub struct Report {
    pub missing: [&'static str; 3],
    pub coverage_proven: bool,
    pub coverage_manifest_sha256: Option<String>,
    pub live_profile_ready: bool,
    pub parameters: Parameters,
    pub days: Vec<Day>,
    pub pilots: Vec<Pilot>,
    pub window_comparisons: Vec<WindowComparison>,
}
