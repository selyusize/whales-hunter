use super::subscription::{Declaration, Spec};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SubscriptionDto {
    pub id: String,
    pub desired_revision: u64,
    pub applied_revision: Option<u64>,
    pub spec: Spec,
    pub instruments: Vec<InstrumentStatus>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct InstrumentStatus {
    pub symbol: String,
    pub state: &'static str,
    pub last_successful_frame: Option<String>,
    pub reason: Option<&'static str>,
}

impl From<Declaration> for SubscriptionDto {
    fn from(value: Declaration) -> Self {
        let applied = value.applied_revision == Some(value.revision);
        let instruments = value
            .spec
            .symbols
            .iter()
            .map(|symbol| InstrumentStatus {
                symbol: symbol.clone(),
                state: match (applied, value.spec.enabled) {
                    (true, true) => "unknown",
                    (true, false) => "disabled",
                    (false, true) => "pending_application",
                    (false, false) => "desired_disabled",
                },
                last_successful_frame: None,
                reason: match (applied, value.spec.enabled) {
                    (true, true) => Some("instrument_state_unavailable"),
                    (true, false) => None,
                    _ => Some("revision_not_applied"),
                },
            })
            .collect();
        Self {
            id: value.id,
            desired_revision: value.revision,
            applied_revision: value.applied_revision,
            spec: value.spec,
            instruments,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PutRequest {
    pub expected_revision: u64,
    pub spec: Spec,
}
