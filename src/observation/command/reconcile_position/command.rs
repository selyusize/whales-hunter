use crate::observation::entity::{
    instrument_key::instrument_key::InstrumentKey,
    position::position::{PositionFill, PositionSnapshot},
};
use serde::{Deserialize, Serialize};
#[derive(Deserialize, Serialize)]
pub struct Command {
    pub account_ref: String,
    pub key: InstrumentKey,
    pub cutoff_ms: i64,
    pub source_complete: bool,
    pub before: Option<PositionSnapshot>,
    pub after: Option<PositionSnapshot>,
    pub fills: Vec<PositionFill>,
}
