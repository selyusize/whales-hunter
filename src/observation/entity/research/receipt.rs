use crate::observation::entity::instrument_key::instrument_key::InstrumentKey;
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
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

impl ObservationReceipt {
    pub fn valid(&self) -> bool {
        let hash = |value: &str| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        !self.session_id.is_nil()
            && self.activation_id.is_some_and(|id| !id.is_nil())
            && self.profile_name.as_ref().is_some_and(|name| {
                !name.is_empty()
                    && name.len() <= 128
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            })
            && self.decision_sequence > 0
            && hash(&self.observation_id)
            && hash(&self.observation_sha256)
            && hash(&self.decision_sha256)
            && hash(&self.result_sha256)
            && self.journal_key.as_deref().is_some_and(|key| {
                key.len() <= 512
                    && key.strip_prefix("live/").is_some_and(|name| {
                        name.ends_with(".control.ndjson")
                            && name.bytes().all(|b| {
                                b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')
                            })
                    })
            })
    }

    pub fn evidence_ref(&self) -> String {
        format!(
            "journal-decision/{}/{}/{}/{}",
            self.session_id, self.decision_sequence, self.decision_sha256, self.observation_id
        )
    }
}
