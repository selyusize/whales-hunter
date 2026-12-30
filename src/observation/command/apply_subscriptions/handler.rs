use super::command::{Command, Declaration, Input, Operation, Planned, Update};
use crate::{
    MarketVenue,
    observation::{
        entity::subscription::{
            application::Application, profile_catalog::ProfileCatalog,
            repository::ConfirmRepository, subscription::EventType, watermark::Binding,
        },
        error::SubscriptionError,
    },
};

struct State {
    application: Application,
    snapshot: Option<Vec<Declaration>>,
    confirmed: Vec<(String, u64)>,
}

pub struct Handler {
    state: tokio::sync::Mutex<State>,
    confirmer: Option<std::sync::Arc<dyn ConfirmRepository>>,
    catalog: ProfileCatalog,
}

impl Handler {
    pub fn new(
        application: Application,
        catalog: ProfileCatalog,
        confirmer: Option<std::sync::Arc<dyn ConfirmRepository>>,
    ) -> Self {
        Self {
            state: tokio::sync::Mutex::new(State {
                application,
                snapshot: None,
                confirmed: Vec::new(),
            }),
            confirmer,
            catalog,
        }
    }

    pub async fn handle(&self, command: Command) -> Result<Update, SubscriptionError> {
        let mut state = self.state.lock().await;
        let State {
            application,
            snapshot,
            confirmed,
        } = &mut *state;
        match command.input {
            Input::Connected(session) => {
                if !application.begin_session(MarketVenue::Bybit, session) {
                    return Err(SubscriptionError::Conflict);
                }
            }
            Input::Snapshot(next) => *snapshot = Some(next),
            Input::Acknowledged(request) => {
                if !application.acknowledge(&request, true) {
                    return Err(SubscriptionError::Conflict);
                }
            }
        }
        let Some(snapshot) = snapshot else {
            return Ok(Update {
                bindings: Vec::new(),
                requests: Vec::new(),
                candidates: Vec::new(),
            });
        };
        let requests = application
            .reconcile(snapshot)?
            .into_iter()
            .map(|request| {
                let config = match &request.operation {
                    Operation::StartProfile(name) => Some(
                        self.catalog
                            .get(&request.key, name)
                            .ok_or(SubscriptionError::Invalid("profile configuration"))?
                            .clone(),
                    ),
                    _ => None,
                };
                Ok(Planned { request, config })
            })
            .collect::<Result<Vec<_>, SubscriptionError>>()?;
        let mut candidates = snapshot
            .iter()
            .filter(|row| row.spec.venue == MarketVenue::Bybit)
            .filter_map(|row| {
                application
                    .candidate(&row.id)
                    .map(|rev| (row.id.clone(), rev))
            })
            .collect::<Vec<_>>();
        candidates.sort();
        if let Some(repository) = &self.confirmer {
            for (id, revision) in &candidates {
                if confirmed.binary_search(&(id.clone(), *revision)).is_ok() {
                    continue;
                }
                let confirmation = application
                    .confirmation(id)
                    .ok_or(SubscriptionError::Conflict)?;
                if !repository.confirm(confirmation).await? {
                    return Err(SubscriptionError::Conflict);
                }
            }
            confirmed.clone_from(&candidates);
        }
        let bindings = snapshot
            .iter()
            .filter(|row| {
                row.spec.enabled
                    && candidates
                        .binary_search(&(row.id.clone(), row.revision))
                        .is_ok()
            })
            .flat_map(|row| {
                row.spec.instrument_keys().map(move |key| Binding {
                    id: row.id.clone(),
                    revision: row.revision,
                    key,
                    profile: row.spec.profile.clone(),
                    single: row.spec.events.contains(&EventType::LargeTrade),
                    net: row.spec.events.contains(&EventType::FlowBurst),
                })
            })
            .collect();
        Ok(Update {
            bindings,
            requests,
            candidates,
        })
    }
}
