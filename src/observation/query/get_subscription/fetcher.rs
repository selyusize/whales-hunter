use super::query::Query;
use crate::observation::{
    entity::subscription::{
        dto::SubscriptionDto, repository::Repository, subscription::topic_token,
    },
    error::SubscriptionError,
};

pub struct Fetcher<R> {
    subscriptions: R,
}

impl<R: Repository> Fetcher<R> {
    pub fn new(subscriptions: R) -> Self {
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
        let rows = if query.revision.is_none()
            && result.spec.enabled
            && result.applied_revision == Some(result.revision)
        {
            self.subscriptions.instrument_status(&result).await?
        } else {
            Vec::new()
        };
        let mut dto = SubscriptionDto::from(result);
        for row in rows {
            let item = dto
                .instruments
                .iter_mut()
                .find(|item| item.symbol == row.symbol)
                .ok_or(SubscriptionError::Corrupt("watermark symbol".into()))?;
            item.state = row.state.label();
            item.reason = row.state.reason();
            item.last_successful_frame = row
                .last_successful_frame
                .map(|frame| frame.format(&time::format_description::well_known::Rfc3339))
                .transpose()
                .map_err(|e| SubscriptionError::Corrupt(e.to_string()))?;
        }
        Ok(dto)
    }
}
