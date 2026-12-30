use super::query::Query;
use crate::observation::{
    entity::subscription::{
        dto::SubscriptionDto, repository::Repository, subscription::topic_token,
    },
    error::SubscriptionError,
};

pub struct Fetcher<'a, R> {
    subscriptions: &'a R,
}

impl<'a, R: Repository> Fetcher<'a, R> {
    pub fn new(subscriptions: &'a R) -> Self {
        Self { subscriptions }
    }

    pub async fn fetch(&self, query: Query) -> Result<SubscriptionDto, SubscriptionError> {
        if !topic_token(&query.id)
            || query
                .revision
                .is_some_and(|r| r == 0 || i64::try_from(r).is_err())
        {
            return Err(SubscriptionError::Invalid("id/revision"));
        }
        let current = self
            .subscriptions
            .current(&query.id)
            .await?
            .ok_or(SubscriptionError::NotFound)?;
        current.authorize(&query.principal)?;
        let result = if let Some(revision) = query.revision {
            self.subscriptions
                .revision(&query.id, revision)
                .await?
                .ok_or(SubscriptionError::NotFound)?
        } else {
            current
        };
        result.authorize(&query.principal)?;
        Ok(result.into())
    }
}
