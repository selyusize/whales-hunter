use super::subscription::{RequiredQuality, Spec, topic_token};
use crate::observation::entity::delivery_signal::delivery_signal::{Channel, Payload, Signal};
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
    pub(crate) fn delivery_rejection(
        &self,
        spec: &Spec,
        signal: &Signal,
        session: uuid::Uuid,
        now: time::OffsetDateTime,
    ) -> Option<&'static str> {
        let Some(generation) = signal.source_generation() else {
            return Some("source_generation_missing");
        };
        if generation.session != session
            || generation.generation != self.generation
            || generation.activation != self.activation
        {
            return Some("source_generation_mismatch");
        }
        if matches!(signal.payload(), Payload::StreamStatus(_)) {
            return None;
        }
        if self.state != State::Complete
            && !(self.state == State::Degraded
                && spec.required_quality == RequiredQuality::Degraded)
        {
            return Some("source_not_ready");
        }
        let Some(frame) = self.last_successful_frame else {
            return Some("source_watermark_stale");
        };
        let Ok(max_age) = i64::try_from(spec.max_age_ms) else {
            return Some("source_watermark_stale");
        };
        if frame > now || now - frame > time::Duration::milliseconds(max_age) {
            return Some("source_watermark_stale");
        }
        let (venue, market, symbol, _) = signal.target();
        let historical = signal
            .explanation()
            .and_then(|explanation| {
                explanation
                    .source_states
                    .iter()
                    .filter(|source| {
                        source.venue == venue
                            && source.market == market
                            && source.symbol == symbol
                            && matches!(source.channel, Channel::Trades | Channel::All)
                    })
                    .min_by_key(|source| source.channel != Channel::Trades)
            })
            .and_then(|source| source.last_successful_frame);
        if historical.is_none_or(|last| last > frame) {
            return Some("source_watermark_stale");
        }
        None
    }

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
