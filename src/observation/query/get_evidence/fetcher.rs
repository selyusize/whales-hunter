use super::{dto::EvidenceDto, query::Query};
use crate::observation::{error::HistoryError, port::history::Repository};
use std::sync::Arc;

pub struct Fetcher<R> {
    history: Arc<R>,
}
impl<R: Repository> Fetcher<R> {
    pub fn new(history: Arc<R>) -> Self {
        Self { history }
    }
    pub async fn fetch(&self, query: Query) -> Result<EvidenceDto, HistoryError> {
        let row = self
            .history
            .get(&query.principal, &query.id, Some(&query.delivery_id))
            .await?
            .ok_or(HistoryError::NotFound)?;
        Ok(EvidenceDto {
            declaration: row.declaration,
            explanation: row.explanation,
            evidence_refs: row.evidence_refs,
        })
    }
}
