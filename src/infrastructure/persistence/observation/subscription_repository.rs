use crate::observation::{
    entity::subscription::{repository::Repository, subscription::Declaration},
    error::SubscriptionError,
};
use async_trait::async_trait;
use std::{collections::HashMap, sync::Mutex};

#[derive(Default)]
pub struct MemoryRepository {
    declarations: Mutex<HashMap<String, Vec<Declaration>>>,
}

#[async_trait]
impl Repository for MemoryRepository {
    async fn current(&self, id: &str) -> Result<Option<Declaration>, SubscriptionError> {
        let entries = self
            .declarations
            .lock()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        Ok(entries
            .get(id)
            .and_then(|versions| versions.last())
            .cloned())
    }

    async fn revision(
        &self,
        id: &str,
        revision: u64,
    ) -> Result<Option<Declaration>, SubscriptionError> {
        let entries = self
            .declarations
            .lock()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        Ok(entries
            .get(id)
            .and_then(|versions| versions.iter().find(|d| d.revision == revision))
            .cloned())
    }

    async fn compare_and_set(
        &self,
        expected: u64,
        declaration: &Declaration,
    ) -> Result<bool, SubscriptionError> {
        let mut entries = self
            .declarations
            .lock()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        let versions = entries.entry(declaration.id.clone()).or_default();
        let actual = versions.last().map_or(0, |d| d.revision);
        if actual != expected {
            return Ok(false);
        }
        if actual.checked_add(1) != Some(declaration.revision)
            || versions
                .last()
                .is_some_and(|d| d.owner != declaration.owner)
        {
            return Err(SubscriptionError::Conflict);
        }
        versions.push(declaration.clone());
        Ok(true)
    }

    async fn active(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        let entries = self
            .declarations
            .lock()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        Ok(entries
            .values()
            .filter_map(|versions| versions.last())
            .filter(|d| d.spec.enabled)
            .cloned()
            .collect())
    }
}
