use crate::observation::entity::{
    instrument::instrument::InstrumentKey, profile::profile::Profile, signal::signal::Signal,
    window::window::Observation,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
pub struct Command {
    pub key: InstrumentKey,
    pub from_ms: i64,
    pub until_ms: i64,
    pub allowance_ms: i64,
    pub source_complete: bool,
    pub fixed: Profile,
    pub sliding: Profile,
    pub observations: Vec<Observation>,
}

#[derive(Serialize)]
pub struct Episode {
    pub first: Signal,
    pub maximum: Signal,
    pub last_window_end_ms: i64,
    pub raw_windows: usize,
}

#[derive(Serialize)]
pub struct Series {
    pub step_ms: i64,
    pub windows: usize,
    pub complete_windows: usize,
    pub raw_signals: usize,
    pub repeated_signals: usize,
    pub late_window_rows: usize,
    pub late_duplicate_rows: usize,
    pub late_rejected_rows: usize,
    pub distinct_late_trades: usize,
    pub episodes: Vec<Episode>,
}

#[derive(Serialize)]
pub struct Report {
    pub key: InstrumentKey,
    pub from_ms: i64,
    pub until_ms: i64,
    pub fixed: Series,
    pub sliding: Series,
}
