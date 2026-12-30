use super::command::{Command, Declaration, Input, Operation, Planned, Update};
use crate::{
    MarketVenue,
    observation::{
        entity::subscription::{application::Application, profile_catalog::ProfileCatalog},
        error::SubscriptionError,
    },
};

pub struct Handler {
    state: std::sync::Mutex<(Application, Option<Vec<Declaration>>)>,
    catalog: ProfileCatalog,
}

impl Handler {
    pub fn new(application: Application, catalog: ProfileCatalog) -> Self {
        Self {
            state: std::sync::Mutex::new((application, None)),
            catalog,
        }
    }

    pub fn handle(&self, command: Command) -> Result<Update, SubscriptionError> {
        let mut state = self.state.lock().map_err(|_| SubscriptionError::Conflict)?;
        let (application, snapshot) = &mut *state;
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
            .filter_map(|row| {
                application
                    .candidate(&row.id)
                    .map(|rev| (row.id.clone(), rev))
            })
            .collect::<Vec<_>>();
        candidates.sort();
        Ok(Update {
            requests,
            candidates,
        })
    }
}
