use super::delivery_signal::{Audience, Event, Signal};
use crate::observation::error::RepositoryError;
use async_trait::async_trait;
use time::OffsetDateTime;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedEvent {
    pub audience: Audience,
    pub event: Event,
}

#[async_trait]
pub trait Repository: Send + Sync {
    async fn save_with_outbox(&self, signal: &Signal) -> Result<(), RepositoryError>;
    async fn pending_ids(&self, limit: usize) -> Result<Vec<String>, RepositoryError>;
    async fn prepare(
        &self,
        id: &str,
        now: OffsetDateTime,
    ) -> Result<Option<PreparedEvent>, RepositoryError>;
    async fn mark_sent(&self, id: &str) -> Result<(), RepositoryError>;
}
