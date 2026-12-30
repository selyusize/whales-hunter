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
        let instruments = value
            .spec
            .symbols
            .iter()
            .map(|symbol| InstrumentStatus {
                symbol: symbol.clone(),
                state: if value.spec.enabled {
                    "pending_application"
                } else {
                    "desired_disabled"
                },
                last_successful_frame: None,
                reason: Some("revision_not_applied"),
            })
            .collect();
        Self {
            id: value.id,
            desired_revision: value.revision,
            applied_revision: None,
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
