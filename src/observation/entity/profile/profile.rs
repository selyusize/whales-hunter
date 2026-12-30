use crate::observation::entity::instrument_key::instrument_key::InstrumentKey;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Profile {
    pub key: InstrumentKey,
    pub duration_ms: i64,
    pub step_ms: i64,
    pub trained_until_ms: i64,
    pub available_at_ms: i64,
    pub single: Option<Decimal>,
    pub net: Option<Decimal>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct BaselineSample {
    pub start_ms: i64,
    pub largest: Decimal,
    pub net: Decimal,
}
