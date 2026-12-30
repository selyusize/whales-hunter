use super::{application::Confirmation, subscription::Declaration};
use crate::observation::error::SubscriptionError;
use async_trait::async_trait;

#[async_trait]
pub trait Repository: Send + Sync {
    async fn current(&self, id: &str) -> Result<Option<Declaration>, SubscriptionError>;
    async fn revision(
        &self,
        id: &str,
        revision: u64,
    ) -> Result<Option<Declaration>, SubscriptionError>;
    async fn compare_and_set(
        &self,
        expected: u64,
        declaration: &Declaration,
    ) -> Result<bool, SubscriptionError>;
    async fn active(&self) -> Result<Vec<Declaration>, SubscriptionError>;
}

#[async_trait]
impl<R: Repository + ?Sized> Repository for &R {
    async fn current(&self, id: &str) -> Result<Option<Declaration>, SubscriptionError> {
        (**self).current(id).await
    }

    async fn revision(
        &self,
        id: &str,
        revision: u64,
    ) -> Result<Option<Declaration>, SubscriptionError> {
        (**self).revision(id, revision).await
    }

    async fn compare_and_set(
        &self,
        expected: u64,
        declaration: &Declaration,
    ) -> Result<bool, SubscriptionError> {
        (**self).compare_and_set(expected, declaration).await
    }

    async fn active(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        (**self).active().await
    }
}

#[async_trait]
impl<R: Repository + ?Sized> Repository for std::sync::Arc<R> {
    async fn current(&self, id: &str) -> Result<Option<Declaration>, SubscriptionError> {
        (**self).current(id).await
    }

    async fn revision(
        &self,
        id: &str,
        revision: u64,
    ) -> Result<Option<Declaration>, SubscriptionError> {
        (**self).revision(id, revision).await
    }

    async fn compare_and_set(
        &self,
        expected: u64,
        declaration: &Declaration,
    ) -> Result<bool, SubscriptionError> {
        (**self).compare_and_set(expected, declaration).await
    }

    async fn active(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        (**self).active().await
    }
}

#[async_trait]
pub trait SnapshotRepository: Send + Sync {
    async fn snapshot(&self) -> Result<Vec<Declaration>, SubscriptionError>;
}

#[async_trait]
pub trait ConfirmRepository: Send + Sync {
    async fn confirm(&self, confirmation: Confirmation<'_>) -> Result<bool, SubscriptionError>;
}
