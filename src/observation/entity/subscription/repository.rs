use super::{
    application::Confirmation,
    subscription::Declaration,
    watermark::{Instrument, StatusInput},
};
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
    async fn instrument_status(
        &self,
        _declaration: &Declaration,
    ) -> Result<Vec<Instrument>, SubscriptionError> {
        Ok(Vec::new())
    }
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
    async fn instrument_status(
        &self,
        declaration: &Declaration,
    ) -> Result<Vec<Instrument>, SubscriptionError> {
        (**self).instrument_status(declaration).await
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
    async fn instrument_status(
        &self,
        declaration: &Declaration,
    ) -> Result<Vec<Instrument>, SubscriptionError> {
        (**self).instrument_status(declaration).await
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

#[async_trait]
pub trait StatusRepository: Send + Sync {
    async fn apply_status(&self, input: StatusInput) -> Result<bool, SubscriptionError>;
}
