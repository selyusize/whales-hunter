use crate::observation::{
    entity::subscription::{repository::SnapshotRepository, subscription::Declaration},
    error::SubscriptionError,
};

pub struct Fetcher<'a, R> {
    subscriptions: &'a R,
}

impl<'a, R: SnapshotRepository> Fetcher<'a, R> {
    pub fn new(subscriptions: &'a R) -> Self {
        Self { subscriptions }
    }

    pub async fn fetch(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        self.subscriptions.snapshot().await
    }
}
