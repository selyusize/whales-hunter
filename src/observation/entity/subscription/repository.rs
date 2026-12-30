use super::subscription::Declaration;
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
