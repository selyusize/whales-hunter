use super::subscription::{Declaration, EventType};
use crate::observation::{
    entity::{
        instrument_key::instrument_key::InstrumentKey, market_event::market_event::MarketVenue,
    },
    error::SubscriptionError,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use uuid::Uuid;

pub type SupportedProfiles = HashMap<(InstrumentKey, String), BTreeSet<EventType>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    Subscribe,
    Unsubscribe,
    StartProfile(String),
    StopProfile(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Request {
    pub id: Uuid,
    pub key: InstrumentKey,
    pub session: Uuid,
    pub operation: Operation,
}

#[derive(Default)]
struct ProfileState {
    installed: bool,
    pending: Option<Request>,
}

#[derive(Default)]
struct Physical {
    subscribed: bool,
    pending: Option<Request>,
    profiles: BTreeMap<String, ProfileState>,
}

struct Session {
    id: Uuid,
    quarantined: bool,
}

pub struct Confirmation<'a> {
    pub(crate) declaration: &'a Declaration,
}

pub struct Application {
    supported: SupportedProfiles,
    snapshot_current: bool,
    declarations: HashMap<String, Declaration>,
    desired: HashMap<InstrumentKey, BTreeSet<String>>,
    retired: HashMap<String, HashSet<(InstrumentKey, String)>>,
    sessions: HashMap<MarketVenue, Session>,
    physical: HashMap<InstrumentKey, Physical>,
}

impl Application {
    pub fn new(supported: SupportedProfiles) -> Self {
        Self {
            supported,
            snapshot_current: false,
            declarations: HashMap::new(),
            desired: HashMap::new(),
            retired: HashMap::new(),
            sessions: HashMap::new(),
            physical: HashMap::new(),
        }
    }

    pub fn begin_session(&mut self, venue: MarketVenue, id: Uuid) -> bool {
        if let Some(session) = self.sessions.get(&venue) {
            return session.id == id && !session.quarantined;
        }
        self.sessions.insert(
            venue,
            Session {
                id,
                quarantined: false,
            },
        );
        true
    }

    pub fn end_session(&mut self, venue: MarketVenue, id: Uuid) -> bool {
        if self
            .sessions
            .get(&venue)
            .is_none_or(|session| session.id != id)
        {
            return false;
        }
        self.sessions.remove(&venue);
        self.physical.retain(|key, _| key.venue != venue);
        self.prune_retired();
        true
    }

    pub fn invalidate_snapshot(&mut self) {
        self.snapshot_current = false;
    }

    pub fn reconcile(
        &mut self,
        declarations: &[Declaration],
    ) -> Result<Vec<Request>, SubscriptionError> {
        self.invalidate_snapshot();
        let mut next = HashMap::new();
        let mut desired: HashMap<InstrumentKey, BTreeSet<String>> = HashMap::new();
        for declaration in declarations {
            if next
                .insert(declaration.id.clone(), declaration.clone())
                .is_some()
            {
                return Err(SubscriptionError::Invalid("duplicate declaration"));
            }
            if self
                .declarations
                .get(&declaration.id)
                .is_some_and(|previous| {
                    previous.owner != declaration.owner
                        || previous.revision > declaration.revision
                        || (previous.revision == declaration.revision
                            && previous.spec != declaration.spec)
                })
            {
                return Err(SubscriptionError::Conflict);
            }
            if declaration.spec.enabled && self.supports(declaration) {
                for key in declaration.spec.instrument_keys() {
                    desired
                        .entry(key)
                        .or_default()
                        .insert(declaration.spec.profile.clone());
                }
            }
        }
        if self.declarations.keys().any(|id| !next.contains_key(id)) {
            return Err(SubscriptionError::Conflict);
        }

        for (id, previous) in &self.declarations {
            if next.get(id).is_some_and(|d| d.revision > previous.revision)
                && previous.spec.enabled
                && self.supports(previous)
            {
                self.retired.entry(id.clone()).or_default().extend(
                    previous
                        .spec
                        .instrument_keys()
                        .map(|key| (key, previous.spec.profile.clone())),
                );
            }
        }
        self.declarations = next;
        self.desired = desired;
        self.snapshot_current = true;
        self.prune_retired();
        let mut keys: Vec<_> = self
            .physical
            .keys()
            .chain(self.desired.keys())
            .cloned()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        keys.sort_by(|a, b| (&a.venue, &a.symbol).cmp(&(&b.venue, &b.symbol)));
        let mut requests = Vec::new();
        for key in keys {
            let Some(session) = self
                .sessions
                .get(&key.venue)
                .filter(|session| !session.quarantined)
            else {
                continue;
            };
            let wanted = self.desired.get(&key);
            let physical = self.physical.entry(key.clone()).or_default();
            if physical.pending.is_some() {
                continue;
            }
            if !physical.subscribed {
                if wanted.is_some() {
                    let request = Request {
                        id: Uuid::new_v4(),
                        key,
                        session: session.id,
                        operation: Operation::Subscribe,
                    };
                    physical.pending = Some(request.clone());
                    requests.push(request);
                }
                continue;
            }
            let profiles: BTreeSet<_> = physical
                .profiles
                .keys()
                .chain(wanted.into_iter().flatten())
                .cloned()
                .collect();
            for profile in profiles {
                let state = physical.profiles.entry(profile.clone()).or_default();
                let needed = wanted.is_some_and(|profiles| profiles.contains(&profile));
                if state.pending.is_none() && state.installed != needed {
                    let operation = if needed {
                        Operation::StartProfile(profile)
                    } else {
                        Operation::StopProfile(profile)
                    };
                    let request = Request {
                        id: Uuid::new_v4(),
                        key: key.clone(),
                        session: session.id,
                        operation,
                    };
                    state.pending = Some(request.clone());
                    requests.push(request);
                }
            }
            physical
                .profiles
                .retain(|_, state| state.installed || state.pending.is_some());
            if wanted.is_none() && physical.profiles.is_empty() {
                let request = Request {
                    id: Uuid::new_v4(),
                    key,
                    session: session.id,
                    operation: Operation::Unsubscribe,
                };
                physical.pending = Some(request.clone());
                requests.push(request);
            }
        }
        self.physical
            .retain(|_, state| state.subscribed || state.pending.is_some());
        Ok(requests)
    }

    pub fn acknowledge(&mut self, request: &Request, success: bool) -> bool {
        let Some(session) = self
            .sessions
            .get_mut(&request.key.venue)
            .filter(|s| s.id == request.session && !s.quarantined)
        else {
            return false;
        };
        let Some(physical) = self.physical.get_mut(&request.key) else {
            return false;
        };
        match &request.operation {
            Operation::Subscribe | Operation::Unsubscribe => {
                if physical.pending.as_ref() != Some(request) {
                    return false;
                }
                if success {
                    physical.pending = None;
                    physical.subscribed = request.operation == Operation::Subscribe;
                }
            }
            Operation::StartProfile(profile) | Operation::StopProfile(profile) => {
                let Some(state) = physical.profiles.get_mut(profile) else {
                    return false;
                };
                if state.pending.as_ref() != Some(request) {
                    return false;
                }
                if success {
                    state.pending = None;
                    state.installed = matches!(request.operation, Operation::StartProfile(_));
                }
            }
        }
        if !success {
            session.quarantined = true;
        } else {
            self.prune_retired();
        }
        true
    }

    pub fn candidate(&self, id: &str) -> Option<u64> {
        if !self.snapshot_current {
            return None;
        }
        let declaration = self.declarations.get(id)?;
        if declaration.spec.enabled
            && (!self.supports(declaration)
                || declaration.spec.instrument_keys().any(|key| {
                    !self
                        .sessions
                        .get(&key.venue)
                        .is_some_and(|s| !s.quarantined)
                        || self.physical.get(&key).is_none_or(|p| {
                            !p.subscribed
                                || p.pending.is_some()
                                || !p
                                    .profiles
                                    .get(&declaration.spec.profile)
                                    .is_some_and(|state| state.installed && state.pending.is_none())
                        })
                }))
        {
            return None;
        }
        if self
            .retired
            .get(id)
            .is_some_and(|retired| !retired.is_empty())
        {
            return None;
        }
        Some(declaration.revision)
    }

    pub fn confirmation(&self, id: &str) -> Option<Confirmation<'_>> {
        let declaration = self.declarations.get(id)?;
        (self.candidate(id) == Some(declaration.revision)).then_some(Confirmation { declaration })
    }

    pub fn route_candidate(
        &self,
        id: &str,
        revision: u64,
        key: &InstrumentKey,
        profile: &str,
        event: EventType,
    ) -> bool {
        self.declarations.get(id).is_some_and(|declaration| {
            declaration.spec.enabled
                && self.candidate(id) == Some(revision)
                && declaration.spec.profile == profile
                && declaration.spec.events.contains(&event)
                && declaration
                    .spec
                    .instrument_keys()
                    .any(|wanted| wanted == *key)
        })
    }

    fn prune_retired(&mut self) {
        let desired = &self.desired;
        let physical = &self.physical;
        self.retired.retain(|_, retired| {
            retired.retain(|(key, profile)| {
                let demand = desired.get(key);
                if demand.is_some_and(|profiles| profiles.contains(profile)) {
                    return false;
                }
                physical.get(key).is_some_and(|state| {
                    if demand.is_none() {
                        state.subscribed || state.pending.is_some()
                    } else {
                        state
                            .profiles
                            .get(profile)
                            .is_some_and(|p| p.installed || p.pending.is_some())
                    }
                })
            });
            !retired.is_empty()
        });
    }

    fn supports(&self, declaration: &Declaration) -> bool {
        declaration.spec.instrument_keys().all(|key| {
            self.supported
                .get(&(key, declaration.spec.profile.clone()))
                .is_some_and(|events| {
                    declaration
                        .spec
                        .events
                        .iter()
                        .all(|event| events.contains(event))
                })
        })
    }
}
