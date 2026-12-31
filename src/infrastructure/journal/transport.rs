use crate::{
    Error,
    infrastructure::bybit::control::{Control, Response},
    observation::entity::{
        journal_input::journal_input::CapturedInput,
        subscription::application::{Operation, Request},
    },
};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use uuid::Uuid;

struct Pending {
    request: Request,
    queued_frame: u64,
    queued_offset: u64,
    sent: Option<(u64, u64)>,
}

struct Session {
    control: Control,
    pending: HashMap<Uuid, Pending>,
    last_command: Option<(u64, u64)>,
}

#[derive(Default)]
pub(crate) struct Proof {
    sessions: HashMap<Uuid, Session>,
    legacy_boundaries: u64,
    closed: HashMap<Uuid, u64>,
    pub sent: u64,
    pub acknowledged: u64,
}

impl Proof {
    pub fn has_commands(&self) -> bool {
        !self.sessions.is_empty()
    }

    pub fn observe(&mut self, input: &CapturedInput, origin: Instant) -> Result<bool, Error> {
        match input {
            CapturedInput::TransportClosed {
                session_id,
                last_frame,
                frames_sha256,
                reason,
            } => {
                if !super::format::valid_digest(frames_sha256)
                    || session_id.is_nil()
                    || reason.is_empty()
                    || reason.len() > 64
                    || !reason.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
                    || self.closed.len() >= 4096
                    || self
                        .sessions
                        .get(session_id)
                        .and_then(|session| session.last_command)
                        .is_some_and(|(frame, _)| frame > *last_frame)
                    || self.closed.insert(*session_id, *last_frame).is_some()
                {
                    return Err(Error::Integrity);
                }
                Ok(true)
            }
            CapturedInput::TransportCommand {
                key,
                session_id,
                request_id,
                subscribe,
                sent,
                after_frame,
                captured_at,
                offset_ns,
                payload,
            } => {
                if self.legacy_boundaries != 0
                    || self.closed.contains_key(session_id)
                    || session_id.is_nil()
                    || request_id.is_nil()
                    || captured_at.offset() != time::UtcOffset::UTC
                    || payload.len() > 1024
                    || (!self.sessions.contains_key(session_id) && self.sessions.len() >= 4096)
                {
                    return Err(Error::Integrity);
                }
                let session = self.sessions.entry(*session_id).or_insert_with(|| Session {
                    control: Control::new(*session_id),
                    pending: HashMap::new(),
                    last_command: None,
                });
                if session
                    .last_command
                    .is_some_and(|(frame, offset)| *after_frame < frame || *offset_ns < offset)
                {
                    return Err(Error::Integrity);
                }
                let at = origin
                    .checked_add(Duration::from_nanos(*offset_ns))
                    .ok_or(Error::Integrity)?;
                let request = Request {
                    key: key.clone(),
                    session: *session_id,
                    id: *request_id,
                    operation: if *subscribe {
                        Operation::Subscribe
                    } else {
                        Operation::Unsubscribe
                    },
                };
                let wire: serde_json::Value = serde_json::from_str(payload)?;
                let encoded = serde_json::to_string(&wire)?;
                if encoded.as_bytes() != payload.as_bytes() {
                    return Err(Error::Integrity);
                }
                if *sent {
                    let pending = session
                        .pending
                        .get_mut(request_id)
                        .ok_or(Error::Integrity)?;
                    if pending.request != request
                        || pending.sent.is_some()
                        || *after_frame < pending.queued_frame
                        || *offset_ns < pending.queued_offset
                        || session.control.sent(&wire)? != request
                    {
                        return Err(Error::Integrity);
                    }
                    pending.sent = Some((*after_frame, *offset_ns));
                    self.sent += 1;
                } else {
                    if session
                        .control
                        .request(request.clone(), at)?
                        .is_none_or(|expected| expected != wire)
                        || session
                            .pending
                            .insert(
                                *request_id,
                                Pending {
                                    request,
                                    queued_frame: *after_frame,
                                    queued_offset: *offset_ns,
                                    sent: None,
                                },
                            )
                            .is_some()
                    {
                        return Err(Error::Integrity);
                    }
                }
                session.last_command = Some((*after_frame, *offset_ns));
                Ok(true)
            }
            CapturedInput::SubscriptionBoundary {
                key,
                session_id,
                request_id,
                subscribe,
                frame_sequence,
                received_at,
                offset_ns,
            } => {
                if self
                    .closed
                    .get(session_id)
                    .is_some_and(|last| *frame_sequence > *last)
                {
                    return Err(Error::Integrity);
                }
                let Some(session) = self.sessions.get_mut(session_id) else {
                    if self.has_commands() {
                        return Err(Error::Integrity);
                    }
                    self.legacy_boundaries += 1;
                    return Ok(false);
                };
                let pending = session.pending.remove(request_id).ok_or(Error::Integrity)?;
                let (frame, offset) = pending.sent.ok_or(Error::Integrity)?;
                let op = if *subscribe {
                    Operation::Subscribe
                } else {
                    Operation::Unsubscribe
                };
                if pending.request.key != *key
                    || pending.request.operation != op
                    || *frame_sequence <= frame
                    || *offset_ns < offset
                    || received_at.offset() != time::UtcOffset::UTC
                {
                    return Err(Error::Integrity);
                }
                let at = origin
                    .checked_add(Duration::from_nanos(*offset_ns))
                    .ok_or(Error::Integrity)?;
                let op = if *subscribe {
                    "subscribe"
                } else {
                    "unsubscribe"
                };
                if !matches!(session.control.acknowledge(*request_id, Some(op), true, at),
                    Response::Ack {request, accepted:true} if request == pending.request)
                {
                    return Err(Error::Integrity);
                }
                self.acknowledged += 1;
                Ok(false)
            }
            _ => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::infrastructure::bybit::socket::{CHANNELS, subscription_message};
    use crate::{InstrumentKey, MarketKind, MarketVenue};

    #[test]
    fn exact_sent_command_must_precede_ack_and_cannot_be_reused() {
        let origin = Instant::now();
        let session_id = Uuid::new_v4();
        let request_id = Uuid::new_v4();
        let key = InstrumentKey {
            venue: MarketVenue::Bybit,
            market: MarketKind::LinearPerpetual,
            symbol: "BTCUSDT".into(),
        };
        let captured_at = time::OffsetDateTime::UNIX_EPOCH;
        let payload = subscription_message(
            "subscribe",
            &CHANNELS,
            &["BTCUSDT"],
            &request_id.simple().to_string(),
        )
        .to_string();
        let command =
            |sent, after_frame, offset_ns, payload: String| CapturedInput::TransportCommand {
                key: key.clone(),
                session_id,
                request_id,
                subscribe: true,
                sent,
                after_frame,
                captured_at,
                offset_ns,
                payload,
            };
        let ack = |frame_sequence, offset_ns, id| CapturedInput::SubscriptionBoundary {
            key: key.clone(),
            session_id,
            request_id: id,
            subscribe: true,
            frame_sequence,
            received_at: captured_at,
            offset_ns,
        };
        let mut proof = Proof::default();
        assert!(
            proof
                .observe(&command(false, 0, 1, payload.clone()), origin)
                .unwrap()
        );
        assert!(proof.observe(&ack(1, 2, request_id), origin).is_err());
        let mut proof = Proof::default();
        assert!(
            proof
                .observe(&command(true, 0, 1, payload.clone()), origin)
                .is_err()
        );
        let mut proof = Proof::default();
        proof
            .observe(&command(false, 0, 1, payload.clone()), origin)
            .unwrap();
        assert!(
            proof
                .observe(
                    &command(true, 1, 2, payload.replace("BTCUSDT", "ETHUSDT")),
                    origin
                )
                .is_err()
        );
        proof
            .observe(&command(true, 1, 2, payload.clone()), origin)
            .unwrap();
        assert!(
            proof
                .observe(&command(true, 1, 2, payload.clone()), origin)
                .is_err()
        );
        assert!(proof.observe(&ack(2, 3, Uuid::new_v4()), origin).is_err());
        proof.observe(&ack(2, 3, request_id), origin).unwrap();
        assert_eq!((proof.sent, proof.acknowledged), (1, 1));
        assert!(proof.observe(&ack(3, 4, request_id), origin).is_err());
        assert!(
            proof
                .observe(&command(false, 3, 4, payload), origin)
                .is_err()
        );
    }
}
