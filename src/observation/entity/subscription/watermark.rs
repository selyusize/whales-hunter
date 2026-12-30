use super::subscription::topic_token;
use crate::observation::entity::instrument_key::instrument_key::InstrumentKey;
use serde::{Deserialize, Serialize};
use time::{OffsetDateTime, UtcOffset};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct Binding {
    pub id: String,
    pub revision: u64,
    pub key: InstrumentKey,
    pub profile: String,
    pub single: bool,
    pub net: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Connecting,
    WarmingUp,
    Complete,
    Degraded,
    Stale,
    Recovering,
}

impl State {
    pub fn label(self) -> &'static str {
        match self {
            Self::Connecting => "connecting",
            Self::WarmingUp => "warming_up",
            Self::Complete => "complete",
            Self::Degraded => "degraded",
            Self::Stale => "stale",
            Self::Recovering => "recovering",
        }
    }

    pub fn reason(self) -> Option<&'static str> {
        match self {
            Self::Complete => None,
            Self::Connecting => Some("transport_connecting"),
            Self::WarmingUp => Some("profile_warming_up"),
            Self::Degraded => Some("source_degraded"),
            Self::Stale => Some("source_stale"),
            Self::Recovering => Some("source_recovering"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Instrument {
    pub id: String,
    pub revision: u64,
    pub symbol: String,
    pub generation: Uuid,
    pub activation: Uuid,
    pub state: State,
    #[serde(with = "time::serde::rfc3339::option")]
    pub last_successful_frame: Option<OffsetDateTime>,
}

impl Instrument {
    pub fn valid(&self, at: OffsetDateTime) -> bool {
        topic_token(&self.id)
            && self.revision > 0
            && i64::try_from(self.revision).is_ok()
            && matches!(self.symbol.as_str(), "BTCUSDT" | "ETHUSDT")
            && !self.generation.is_nil()
            && !self.activation.is_nil()
            && (self.state != State::Complete || self.last_successful_frame.is_some())
            && self
                .last_successful_frame
                .is_none_or(|frame| frame.offset() == UtcOffset::UTC && frame <= at)
    }
}

pub enum StatusInput {
    Claim {
        session: Uuid,
    },
    Replace {
        session: Uuid,
        sequence: u64,
        captured_at: OffsetDateTime,
        rows: Vec<Instrument>,
    },
    Release {
        session: Uuid,
    },
}
