use super::format;
use crate::{
    Error, InstrumentKey, MarketEvent, MarketVenue, RawFrame, Venue,
    infrastructure::{
        archive::{
            reader::{RawSegmentEvidence, read_verified_segment},
            replay::ArchiveReplay,
        },
        bybit::{
            control::{ARCHIVE_ADAPTER_SUFFIX, Control, Response},
            decode::decode,
            socket,
        },
        stream::Event,
    },
    observation::{
        entity::{
            archive_segment::archive_segment::Continuity,
            journal_input::journal_input::CapturedInput,
            subscription::application::{Operation, Request},
        },
        port::replay_source::{ReplaySource, SourceEntry},
    },
};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    time::{Duration, Instant},
};
use time::OffsetDateTime;
use uuid::Uuid;

type Reference = (MarketVenue, Uuid, u64, usize);

struct Expected {
    digest: String,
    offset: Option<u64>,
}

struct Phase {
    request: Request,
    sent: bool,
    cursor: u64,
    offset: u64,
    payload: String,
}

struct Ack {
    request: Request,
    offset: u64,
    received_at: OffsetDateTime,
}

#[derive(Default)]
pub(crate) struct Capture {
    expected: HashMap<Reference, Expected>,
    phases: VecDeque<Phase>,
    acks: HashMap<(Uuid, u64), Ack>,
    sessions: HashSet<(MarketVenue, Uuid)>,
    last_event: HashMap<(InstrumentKey, Uuid), (u64, usize)>,
    invalid_order: bool,
    terminal: Option<(Uuid, u64, String, String)>,
}

pub(crate) struct Report {
    pub events: u64,
    pub gaps: u64,
    pub dynamic_frames: Option<u64>,
    pub dynamic_acks: Option<u64>,
    pub archive: Option<VerifiedArchive>,
}

pub(crate) struct VerifiedArchive {
    pub session_id: Uuid,
    pub raw_session_sha256: String,
    pub segments: Vec<RawSegmentEvidence>,
}

fn reference(event: &MarketEvent) -> Reference {
    (
        event.venue,
        event.session_id,
        event.frame_sequence,
        event.event_index,
    )
}

impl Capture {
    pub fn observe(&mut self, input: &CapturedInput) -> Result<(), Error> {
        self.sessions.insert(input.session());
        match input {
            CapturedInput::TransportClosed {
                session_id,
                last_frame,
                frames_sha256,
                reason,
            } => {
                if self
                    .terminal
                    .replace((
                        *session_id,
                        *last_frame,
                        frames_sha256.clone(),
                        reason.clone(),
                    ))
                    .is_some()
                {
                    return Err(Error::Integrity);
                }
            }
            CapturedInput::TransportCommand {
                key,
                session_id,
                request_id,
                subscribe,
                sent,
                after_frame,
                offset_ns,
                payload,
                ..
            } => {
                self.phases.push_back(Phase {
                    request: Request {
                        key: key.clone(),
                        session: *session_id,
                        id: *request_id,
                        operation: if *subscribe {
                            Operation::Subscribe
                        } else {
                            Operation::Unsubscribe
                        },
                    },
                    sent: *sent,
                    cursor: *after_frame,
                    offset: *offset_ns,
                    payload: payload.clone(),
                });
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
                    .acks
                    .insert(
                        (*session_id, *frame_sequence),
                        Ack {
                            request: Request {
                                key: key.clone(),
                                session: *session_id,
                                id: *request_id,
                                operation: if *subscribe {
                                    Operation::Subscribe
                                } else {
                                    Operation::Unsubscribe
                                },
                            },
                            offset: *offset_ns,
                            received_at: *received_at,
                        },
                    )
                    .is_some()
                {
                    return Err(Error::Integrity);
                }
            }
            CapturedInput::Event { .. } | CapturedInput::TimedEvent { .. } => {
                let event = input.event().ok_or(Error::Integrity)?;
                let position = (event.frame_sequence, event.event_index);
                if self
                    .last_event
                    .insert((InstrumentKey::from(event), event.session_id), position)
                    .is_some_and(|previous| position <= previous)
                {
                    self.invalid_order = true;
                }
                let offset = match input {
                    CapturedInput::TimedEvent { offset_ns, .. } => Some(*offset_ns),
                    _ => None,
                };
                if self.expected.len() as u64 >= format::MAX_RECORDS
                    || self
                        .expected
                        .insert(
                            reference(event),
                            Expected {
                                digest: format::digest(event)?,
                                offset,
                            },
                        )
                        .is_some()
                {
                    return Err(Error::Integrity);
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub fn verify(mut self, paths: Vec<PathBuf>, origin: Instant) -> Result<Report, Error> {
        if self.terminal.is_some() || !self.phases.is_empty() || !self.acks.is_empty() {
            return self.dynamic(paths, origin);
        }
        let source = ArchiveReplay(None);
        let mut continuity = Continuity::default();
        let mut events = 0;
        let mut gaps = 0;
        for path in paths {
            for entry in source.read(&path) {
                match entry {
                    SourceEntry::Boundary(boundary) => {
                        if continuity.observe(boundary).is_some() {
                            gaps += 1;
                        }
                    }
                    SourceEntry::Gap { venue: None, .. } => return Err(Error::Integrity),
                    SourceEntry::Gap { .. } => gaps += 1,
                    SourceEntry::Event(event) => {
                        self.consume(event.as_ref())?;
                        events += 1;
                    }
                }
            }
        }
        if !self.expected.is_empty() {
            return Err(Error::Integrity);
        }
        Ok(Report {
            events,
            gaps,
            dynamic_frames: None,
            dynamic_acks: None,
            archive: None,
        })
    }

    fn consume(&mut self, event: &MarketEvent) -> Result<Option<u64>, Error> {
        let expected = self.expected.remove(&reference(event)).ok_or_else(|| {
            Error::Archive(format!(
                "Сырой кадр {} не совпадает с журналом",
                event.frame_sequence
            ))
        })?;
        if expected.digest != format::digest(event)? {
            return Err(Error::Integrity);
        }
        Ok(expected.offset)
    }

    fn dynamic(mut self, paths: Vec<PathBuf>, origin: Instant) -> Result<Report, Error> {
        let (session, last_frame, frames_sha256, reason) =
            self.terminal.take().ok_or(Error::Integrity)?;
        if reason != "shutdown"
            || session.is_nil()
            || last_frame == 0
            || self.invalid_order
            || self.sessions.len() != 1
            || !self.sessions.contains(&(MarketVenue::Bybit, session))
            || paths.is_empty()
            || paths.len() > format::MAX_PARTS
        {
            return Err(Error::Integrity);
        }
        let mut control = Control::new(session);
        let mut cursor = 0u64;
        let mut last_offset = 0;
        let mut events = 0;
        let mut acks = 0;
        let mut adapter = None;
        let parse = socket::protocol().parse;
        let mut digest = Sha256::new();
        let count = paths.len();
        let mut segments = Vec::with_capacity(count);
        let mut segment_keys = HashSet::with_capacity(count);
        for (index, path) in paths.into_iter().enumerate() {
            let segment = read_verified_segment(&path)?;
            let end = if index + 1 == count {
                "shutdown"
            } else {
                "rotation"
            };
            if segment.end != end
                || segment.frames.is_empty()
                || !segment_keys.insert(segment.evidence.key.clone())
            {
                return Err(Error::Integrity);
            }
            segments.push(segment.evidence);
            for frame in segment.frames {
                if !matches!(frame.venue, Venue::Bybit)
                    || frame.session_id != session
                    || !frame.adapter_version.ends_with(ARCHIVE_ADAPTER_SUFFIX)
                    || adapter
                        .as_ref()
                        .is_some_and(|version| version != &frame.adapter_version)
                    || frame.received_at.offset() != time::UtcOffset::UTC
                    || Some(frame.sequence) != cursor.checked_add(1)
                    || frame.sequence > last_frame
                {
                    return Err(Error::Integrity);
                }
                if adapter.is_none() {
                    adapter = Some(frame.adapter_version.clone());
                }
                digest.update(serde_json::to_vec(&frame)?);
                digest.update(b"\n");
                self.apply_phases(cursor, origin, &mut last_offset, &mut control)?;
                cursor = frame.sequence;
                let (decoded, ack) =
                    self.frame(&frame, origin, &mut last_offset, &mut control, parse)?;
                events += decoded;
                acks += u64::from(ack);
            }
        }
        self.apply_phases(cursor, origin, &mut last_offset, &mut control)?;
        if hex::encode(digest.finalize()) != frames_sha256
            || cursor != last_frame
            || !self.phases.is_empty()
            || !self.acks.is_empty()
            || !self.expected.is_empty()
        {
            return Err(Error::Integrity);
        }
        Ok(Report {
            events,
            gaps: 0,
            dynamic_frames: Some(cursor),
            dynamic_acks: Some(acks),
            archive: Some(VerifiedArchive {
                session_id: session,
                raw_session_sha256: frames_sha256,
                segments,
            }),
        })
    }

    fn apply_phases(
        &mut self,
        cursor: u64,
        origin: Instant,
        last_offset: &mut u64,
        control: &mut Control,
    ) -> Result<(), Error> {
        while self
            .phases
            .front()
            .is_some_and(|phase| phase.cursor <= cursor)
        {
            let phase = self.phases.pop_front().ok_or(Error::Integrity)?;
            if phase.cursor != cursor || phase.offset < *last_offset {
                return Err(Error::Integrity);
            }
            let at = origin
                .checked_add(Duration::from_nanos(phase.offset))
                .ok_or(Error::Integrity)?;
            let wire = serde_json::from_str::<serde_json::Value>(&phase.payload)?;
            if phase.sent {
                if control.sent(&wire)? != phase.request {
                    return Err(Error::Integrity);
                }
            } else if control.request(phase.request, at)? != Some(wire) {
                return Err(Error::Integrity);
            }
            *last_offset = phase.offset;
        }
        Ok(())
    }

    fn frame(
        &mut self,
        frame: &RawFrame,
        origin: Instant,
        last_offset: &mut u64,
        control: &mut Control,
        parse: fn(&serde_json::Value) -> Event<'_>,
    ) -> Result<(u64, bool), Error> {
        let wire: serde_json::Value = serde_json::from_str(&frame.payload)?;
        let ack = self.acks.remove(&(frame.session_id, frame.sequence));
        if let Some(ack) = ack {
            if ack.received_at != frame.received_at || ack.offset < *last_offset {
                return Err(Error::Integrity);
            }
            let at = origin
                .checked_add(Duration::from_nanos(ack.offset))
                .ok_or(Error::Integrity)?;
            if !matches!(control.response(&wire,at), Response::Ack{request,accepted:true} if request==ack.request)
            {
                return Err(Error::Integrity);
            }
            *last_offset = ack.offset;
            return Ok((0, true));
        }
        match control.response(&wire, origin) {
            Response::Ack { .. } => Err(Error::Integrity),
            Response::Stale => Ok((0, false)),
            Response::NotControl => match parse(&wire) {
                Event::Pong => Ok((0, false)),
                Event::Data(channel, _) if socket::CHANNELS.contains(&channel) => {
                    let symbol = wire["topic"]
                        .as_str()
                        .and_then(|topic| topic.rsplit_once('.'))
                        .map(|(_, symbol)| symbol)
                        .ok_or(Error::Integrity)?;
                    let Some(key) = control.admitted(symbol) else {
                        return Ok((0, false));
                    };
                    let rows = decode(frame).map_err(|error| Error::Archive(error.to_string()))?;
                    let mut frame_offset = None;
                    for row in &rows {
                        if InstrumentKey::from(row) != *key {
                            return Err(Error::Integrity);
                        }
                        let offset = self.consume(row)?.ok_or(Error::Integrity)?;
                        if offset < *last_offset
                            || frame_offset.is_some_and(|previous| previous != offset)
                        {
                            return Err(Error::Integrity);
                        }
                        frame_offset = Some(offset);
                        *last_offset = offset;
                    }
                    Ok((rows.len() as u64, false))
                }
                _ => Err(Error::Integrity),
            },
        }
    }
}
