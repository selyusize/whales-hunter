use crate::observation::entity::{
    instrument::instrument::InstrumentKey, profile::profile::Profile, signal::signal::Signal,
    window::window::Correction, window::window::Observation,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
pub struct Command {
    pub key: InstrumentKey,
    pub start_ms: i64,
    pub duration_ms: i64,
    pub step_ms: i64,
    pub source_complete: bool,
    pub allowance_ms: i64,
    pub profile: Profile,
    pub observations: Vec<Observation>,
}

#[derive(Serialize)]
pub struct Report {
    pub key: InstrumentKey,
    pub start_ms: i64,
    pub duration_ms: i64,
    pub step_ms: i64,
    pub profile: Profile,
    pub closed: bool,
    pub complete: bool,
    pub net: Decimal,
    pub block_notional: Decimal,
    pub unknown_block_notional: Decimal,
    pub pressure_known: bool,
    pub dominance: Option<Decimal>,
    pub signals: Vec<Signal>,
    pub corrections: Vec<Correction>,
    pub errors: Vec<String>,
}
