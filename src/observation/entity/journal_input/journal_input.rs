use crate::{
    Error,
    observation::entity::{
        instrument::instrument::FeedInput,
        instrument_key::instrument_key::{InstrumentKey, SourceChannel},
        market_event::market_event::{MarketEvent, MarketVenue},
        research::research::ResearchProfile,
    },
};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CapturedInput {
    TransportClosed {
        session_id: Uuid,
        last_frame: u64,
        frames_sha256: String,
        reason: String,
    },
    TransportCommand {
        key: InstrumentKey,
        session_id: Uuid,
        request_id: Uuid,
        subscribe: bool,
        sent: bool,
        after_frame: u64,
        captured_at: time::OffsetDateTime,
        offset_ns: u64,
        payload: String,
    },
    SubscriptionBoundary {
        key: InstrumentKey,
        session_id: Uuid,
        request_id: Uuid,
        subscribe: bool,
        frame_sequence: u64,
        received_at: time::OffsetDateTime,
        offset_ns: u64,
    },
    ActivateProfile {
        key: InstrumentKey,
        session_id: Uuid,
        name: String,
        config: ResearchProfile,
        activation_id: Uuid,
        offset_ns: u64,
        received_ms: i64,
    },
    DeactivateProfile {
        key: InstrumentKey,
        session_id: Uuid,
        name: String,
        activation_id: Uuid,
    },
    Event {
        event: Box<MarketEvent>,
    },
    TimedEvent {
        event: Box<MarketEvent>,
        offset_ns: u64,
    },
    Begin {
        key: InstrumentKey,
        session_id: Uuid,
    },
    Subscribed {
        key: InstrumentKey,
        session_id: Uuid,
    },
    SubscribedAt {
        key: InstrumentKey,
        session_id: Uuid,
        offset_ns: u64,
    },
    Tick {
        key: InstrumentKey,
        session_id: Uuid,
        offset_ns: u64,
    },
    BookRecoveryStarted {
        key: InstrumentKey,
        session_id: Uuid,
    },
    BookResubscribed {
        key: InstrumentKey,
        session_id: Uuid,
        offset_ns: u64,
    },
    End {
        key: InstrumentKey,
        session_id: Uuid,
    },
    Gap {
        key: InstrumentKey,
        session_id: Uuid,
        channel: SourceChannel,
    },
}

#[derive(Debug)]
pub struct TransportCommand {
    pub key: InstrumentKey,
    pub session_id: Uuid,
    pub request_id: Uuid,
    pub subscribe: bool,
    pub sent: bool,
    pub after_frame: u64,
    pub captured_at: time::OffsetDateTime,
    pub at: Instant,
    pub payload: String,
}

impl CapturedInput {
    pub fn transport(command: TransportCommand, origin: Instant) -> Result<Self, Error> {
        Ok(Self::TransportCommand {
            key: command.key,
            session_id: command.session_id,
            request_id: command.request_id,
            subscribe: command.subscribe,
            sent: command.sent,
            after_frame: command.after_frame,
            captured_at: command.captured_at,
            offset_ns: u64::try_from(
                command
                    .at
                    .checked_duration_since(origin)
                    .ok_or(Error::Integrity)?
                    .as_nanos(),
            )
            .map_err(|_| Error::Integrity)?,
            payload: command.payload,
        })
    }

    pub fn capture(input: &FeedInput, origin: Instant) -> Result<Self, Error> {
        let offset = |at: Instant| -> Result<u64, Error> {
            u64::try_from(
                at.checked_duration_since(origin)
                    .ok_or(Error::Integrity)?
                    .as_nanos(),
            )
            .map_err(|_| Error::Integrity)
        };
        Ok(match input {
            FeedInput::SubscriptionBoundary {
                key,
                session_id,
                request_id,
                subscribe,
                frame_sequence,
                received_at,
                at,
            } => Self::SubscriptionBoundary {
                key: key.clone(),
                session_id: *session_id,
                request_id: *request_id,
                subscribe: *subscribe,
                frame_sequence: *frame_sequence,
                received_at: *received_at,
                offset_ns: offset(*at)?,
            },
            FeedInput::ActivateProfile {
                key,
                session_id,
                name,
                config,
                activation_id,
                at,
                received_ms,
            } => Self::ActivateProfile {
                key: key.clone(),
                session_id: *session_id,
                name: name.clone(),
                config: config.clone(),
                activation_id: *activation_id,
                offset_ns: offset(*at)?,
                received_ms: *received_ms,
            },
            FeedInput::DeactivateProfile {
                key,
                session_id,
                name,
                activation_id,
            } => Self::DeactivateProfile {
                key: key.clone(),
                session_id: *session_id,
                name: name.clone(),
                activation_id: *activation_id,
            },
            FeedInput::Event(event) => Self::Event {
                event: event.clone(),
            },
            FeedInput::TimedEvent { event, at } => Self::TimedEvent {
                event: event.clone(),
                offset_ns: offset(*at)?,
            },
            FeedInput::Begin { key, session_id } => Self::Begin {
                key: key.clone(),
                session_id: *session_id,
            },
            FeedInput::Subscribed { key, session_id } => Self::Subscribed {
                key: key.clone(),
                session_id: *session_id,
            },
            FeedInput::SubscribedAt {
                key,
                session_id,
                at,
            } => Self::SubscribedAt {
                key: key.clone(),
                session_id: *session_id,
                offset_ns: offset(*at)?,
            },
            FeedInput::Tick {
                key,
                session_id,
                at,
            } => Self::Tick {
                key: key.clone(),
                session_id: *session_id,
                offset_ns: offset(*at)?,
            },
            FeedInput::BookRecoveryStarted { key, session_id } => Self::BookRecoveryStarted {
                key: key.clone(),
                session_id: *session_id,
            },
            FeedInput::BookResubscribed {
                key,
                session_id,
                at,
            } => Self::BookResubscribed {
                key: key.clone(),
                session_id: *session_id,
                offset_ns: offset(*at)?,
            },
            FeedInput::End { key, session_id } => Self::End {
                key: key.clone(),
                session_id: *session_id,
            },
            FeedInput::Gap {
                key,
                session_id,
                channel,
            } => Self::Gap {
                key: key.clone(),
                session_id: *session_id,
                channel: *channel,
            },
        })
    }

    pub fn session(&self) -> (MarketVenue, Uuid) {
        match self {
            Self::TransportClosed { session_id, .. } => (MarketVenue::Bybit, *session_id),
            Self::Event { event } | Self::TimedEvent { event, .. } => {
                (event.venue, event.session_id)
            }
            Self::TransportCommand {
                key, session_id, ..
            }
            | Self::SubscriptionBoundary {
                key, session_id, ..
            }
            | Self::ActivateProfile {
                key, session_id, ..
            }
            | Self::DeactivateProfile {
                key, session_id, ..
            }
            | Self::Begin { key, session_id }
            | Self::Subscribed { key, session_id }
            | Self::SubscribedAt {
                key, session_id, ..
            }
            | Self::Tick {
                key, session_id, ..
            }
            | Self::BookRecoveryStarted { key, session_id }
            | Self::BookResubscribed {
                key, session_id, ..
            }
            | Self::End { key, session_id }
            | Self::Gap {
                key, session_id, ..
            } => (key.venue, *session_id),
        }
    }

    pub fn event(&self) -> Option<&MarketEvent> {
        match self {
            Self::Event { event } | Self::TimedEvent { event, .. } => Some(event.as_ref()),
            _ => None,
        }
    }

    pub fn restore(self, origin: Instant) -> Result<FeedInput, Error> {
        let instant = |offset_ns| {
            origin
                .checked_add(Duration::from_nanos(offset_ns))
                .ok_or(Error::Integrity)
        };
        Ok(match self {
            Self::TransportCommand { .. } | Self::TransportClosed { .. } => {
                return Err(Error::Integrity);
            }
            Self::SubscriptionBoundary {
                key,
                session_id,
                request_id,
                subscribe,
                frame_sequence,
                received_at,
                offset_ns,
            } => FeedInput::SubscriptionBoundary {
                key,
                session_id,
                request_id,
                subscribe,
                frame_sequence,
                received_at,
                at: instant(offset_ns)?,
            },
            Self::ActivateProfile {
                key,
                session_id,
                name,
                config,
                activation_id,
                offset_ns,
                received_ms,
            } => FeedInput::ActivateProfile {
                key,
                session_id,
                name,
                config,
                activation_id,
                at: instant(offset_ns)?,
                received_ms,
            },
            Self::DeactivateProfile {
                key,
                session_id,
                name,
                activation_id,
            } => FeedInput::DeactivateProfile {
                key,
                session_id,
                name,
                activation_id,
            },
            Self::Event { event } => FeedInput::Event(event),
            Self::TimedEvent { event, offset_ns } => FeedInput::TimedEvent {
                event,
                at: instant(offset_ns)?,
            },
            Self::Begin { key, session_id } => FeedInput::Begin { key, session_id },
            Self::Subscribed { key, session_id } => FeedInput::Subscribed { key, session_id },
            Self::SubscribedAt {
                key,
                session_id,
                offset_ns,
            } => FeedInput::SubscribedAt {
                key,
                session_id,
                at: instant(offset_ns)?,
            },
            Self::Tick {
                key,
                session_id,
                offset_ns,
            } => FeedInput::Tick {
                key,
                session_id,
                at: instant(offset_ns)?,
            },
            Self::BookRecoveryStarted { key, session_id } => {
                FeedInput::BookRecoveryStarted { key, session_id }
            }
            Self::BookResubscribed {
                key,
                session_id,
                offset_ns,
            } => FeedInput::BookResubscribed {
                key,
                session_id,
                at: instant(offset_ns)?,
            },
            Self::End { key, session_id } => FeedInput::End { key, session_id },
            Self::Gap {
                key,
                session_id,
                channel,
            } => FeedInput::Gap {
                key,
                session_id,
                channel,
            },
        })
    }
}
