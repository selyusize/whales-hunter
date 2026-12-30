use crate::observation::{
    entity::{
        delivery_signal::delivery_signal::{Event, Explanation},
        subscription::subscription::{Principal, Spec},
    },
    error::HistoryError,
};
use async_trait::async_trait;
use serde::Serialize;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ObservationDto {
    pub observation_id: String,
    pub event: Event,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct HistoricalDeclaration {
    pub id: String,
    pub revision: u64,
    pub spec: Spec,
}

pub struct Record {
    pub observation: ObservationDto,
    pub declaration: HistoricalDeclaration,
    pub explanation: Explanation,
    pub evidence_refs: Vec<String>,
    pub occurred_micros: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Position {
    pub occurred_micros: i64,
    pub id: String,
}

#[async_trait]
pub trait Repository: Send + Sync {
    async fn list(
        &self,
        principal: &Principal,
        symbol: &str,
        limit: u32,
        after: Option<&Position>,
    ) -> Result<Vec<Record>, HistoryError>;
    async fn get(
        &self,
        principal: &Principal,
        id: &str,
        delivery_id: Option<&str>,
    ) -> Result<Option<Record>, HistoryError>;
}

pub(crate) fn observation_id(id: &str) -> bool {
    id.strip_prefix("observation-").is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}
