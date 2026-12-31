use super::{
    format::{self, Record},
    raw_verification::VerifiedArchive,
};
use crate::{
    Error, IngestResult, InstrumentKey, ResearchObservation, ResearchProfile, SourceChannel,
    infrastructure::archive::reader::RawSegmentEvidence,
    observation::entity::{
        delivery_signal::delivery_signal::SourceGeneration,
        journal_input::journal_input::CapturedInput,
    },
};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct ObservationReceipt {
    pub session_id: Uuid,
    pub journal_key: Option<String>,
    pub observation_id: String,
    pub observation_sha256: String,
    pub key: InstrumentKey,
    pub profile_name: Option<String>,
    pub activation_id: Option<Uuid>,
    pub decision_sequence: u64,
    pub decision_sha256: String,
    pub result_sha256: String,
}

#[derive(Debug, serde::Serialize)]
pub struct ObservationEvidence {
    pub observation_id: String,
    pub observation_sha256: String,
    pub key: InstrumentKey,
    pub generation_id: Uuid,
    pub generation_sequence: u64,
    pub generation_first_frame: u64,
    pub profile_name: String,
    pub profile: ResearchProfile,
    pub profile_sha256: String,
    pub activation_id: Uuid,
    pub activation_sequence: u64,
    pub journal_first_sequence: u64,
    pub decision_sequence: u64,
    pub decision_sha256: String,
    pub result_sha256: String,
    pub raw_first_frame: u64,
    pub raw_last_frame: u64,
    pub raw_last_event_index: usize,
}

#[derive(Debug, serde::Serialize)]
pub struct VerifiedEvidence {
    pub version: u32,
    pub session_id: Uuid,
    pub journal_sha256: String,
    pub journal_key: Option<String>,
    pub raw_session_sha256: String,
    pub segments: Vec<RawSegmentEvidence>,
    pub observations: Vec<ObservationEvidence>,
}

impl VerifiedEvidence {
    pub fn match_receipt(
        &self,
        receipt: &ObservationReceipt,
        generation: SourceGeneration,
    ) -> Option<&ObservationEvidence> {
        if self.version != 1
            || !generation.valid()
            || self.session_id != receipt.session_id
            || self.session_id != generation.session
            || self.journal_key != receipt.journal_key
            || receipt.activation_id != Some(generation.activation)
        {
            return None;
        }
        let mut rows = self
            .observations
            .iter()
            .filter(|row| row.observation_id == receipt.observation_id);
        let row = rows.next()?;
        if rows.next().is_some() {
            return None;
        }
        (row.key == receipt.key
            && row.generation_id == generation.generation
            && row.activation_id == generation.activation
            && Some(row.profile_name.as_str()) == receipt.profile_name.as_deref()
            && row.observation_sha256 == receipt.observation_sha256
            && row.decision_sequence == receipt.decision_sequence
            && row.decision_sha256 == receipt.decision_sha256
            && row.result_sha256 == receipt.result_sha256)
            .then_some(row)
    }
}

struct Activation {
    id: Uuid,
    sequence: u64,
    profile: ResearchProfile,
}

struct Generation {
    id: Uuid,
    sequence: u64,
    first_frame: u64,
    last_event: Option<(u64, usize)>,
    profiles: HashMap<String, Activation>,
}

#[derive(Default)]
pub(crate) struct Capture {
    active: HashMap<(InstrumentKey, Uuid), Generation>,
    observations: Vec<ObservationEvidence>,
    ids: HashSet<String>,
    unindexed: bool,
}

impl Capture {
    pub fn observe(&mut self, record: &Record, result: &IngestResult) -> Result<(), Error> {
        let key = (result.key.clone(), result.session_id);
        if !result.ignored {
            match &record.input {
                CapturedInput::SubscriptionBoundary {
                    request_id,
                    subscribe,
                    frame_sequence,
                    ..
                } => {
                    self.active.remove(&key);
                    if *subscribe {
                        self.active.insert(
                            key.clone(),
                            Generation {
                                id: *request_id,
                                sequence: record.sequence,
                                first_frame: *frame_sequence,
                                last_event: None,
                                profiles: HashMap::new(),
                            },
                        );
                    }
                }
                CapturedInput::Begin { .. }
                | CapturedInput::End { .. }
                | CapturedInput::Gap {
                    channel: SourceChannel::All,
                    ..
                } => {
                    self.active.remove(&key);
                }
                CapturedInput::ActivateProfile {
                    name,
                    config,
                    activation_id,
                    ..
                } => {
                    if let Some(generation) = self.active.get_mut(&key) {
                        generation
                            .profiles
                            .entry(name.clone())
                            .or_insert_with(|| Activation {
                                id: *activation_id,
                                sequence: record.sequence,
                                profile: config.clone(),
                            });
                    }
                }
                CapturedInput::DeactivateProfile { name, .. } => {
                    if let Some(generation) = self.active.get_mut(&key) {
                        generation.profiles.remove(name);
                    }
                }
                _ => {}
            }
        }
        let Some(generation) = self.active.get_mut(&key) else {
            self.unindexed |= !result.research_observations.is_empty();
            return Ok(());
        };
        if let Some(event) = record.input.event() {
            if event.session_id != key.1
                || InstrumentKey::from(event) != key.0
                || event.frame_sequence <= generation.first_frame
                || generation
                    .last_event
                    .is_some_and(|last| (event.frame_sequence, event.event_index) <= last)
            {
                return Err(Error::Integrity);
            }
            generation.last_event = Some((event.frame_sequence, event.event_index));
        }
        for observation in &result.research_observations {
            let name = observation.profile_name.as_ref().ok_or(Error::Integrity)?;
            let activation = generation.profiles.get(name).ok_or(Error::Integrity)?;
            let (last_frame, last_index) = generation.last_event.ok_or(Error::Integrity)?;
            if observation.key != key.0
                || observation.activation_id != Some(activation.id)
                || observation.id
                    != ResearchObservation::named_identity(
                        &activation.profile,
                        key.1,
                        name,
                        activation.id,
                        observation.window_start_ms,
                    )?
                || !self.ids.insert(observation.id.clone())
                || self.observations.len() >= format::MAX_OBSERVATIONS
            {
                return Err(Error::Integrity);
            }
            self.observations.push(ObservationEvidence {
                observation_id: observation.id.clone(),
                observation_sha256: format::digest(observation)?,
                key: observation.key.clone(),
                generation_id: generation.id,
                generation_sequence: generation.sequence,
                generation_first_frame: generation.first_frame,
                profile_name: name.clone(),
                profile_sha256: format::digest(&activation.profile)?,
                profile: activation.profile.clone(),
                activation_id: activation.id,
                activation_sequence: activation.sequence,
                journal_first_sequence: 1,
                decision_sequence: record.sequence,
                decision_sha256: record.sha256.clone(),
                result_sha256: record.result_sha256.clone(),
                raw_first_frame: 1,
                raw_last_frame: last_frame,
                raw_last_event_index: last_index,
            });
        }
        Ok(())
    }

    pub fn finish(
        self,
        archive: VerifiedArchive,
        journal_sha256: String,
        journal_key: Option<String>,
        count: usize,
    ) -> Result<VerifiedEvidence, Error> {
        if self.unindexed
            || self.observations.len() != count
            || self.observations.iter().any(|entry| {
                archive
                    .segments
                    .last()
                    .is_none_or(|segment| entry.raw_last_frame > segment.last_frame)
            })
        {
            return Err(Error::Integrity);
        }
        Ok(VerifiedEvidence {
            version: 1,
            session_id: archive.session_id,
            journal_sha256,
            journal_key,
            raw_session_sha256: archive.raw_session_sha256,
            segments: archive.segments,
            observations: self.observations,
        })
    }
}
