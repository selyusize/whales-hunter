use super::query::Query;
use crate::observation::{
    error::HistoryError,
    port::history::{ObservationDto, Repository, observation_id},
};
use std::sync::Arc;

pub struct Fetcher<R> {
    history: Arc<R>,
}
impl<R: Repository> Fetcher<R> {
    pub fn new(history: Arc<R>) -> Self {
        Self { history }
    }
    pub async fn fetch(&self, query: Query) -> Result<ObservationDto, HistoryError> {
        if !observation_id(&query.id) {
            return Err(HistoryError::Invalid);
        }
        self.history
            .get(&query.principal, &query.id, None)
            .await?
            .map(|r| r.observation)
            .ok_or(HistoryError::NotFound)
    }
}
