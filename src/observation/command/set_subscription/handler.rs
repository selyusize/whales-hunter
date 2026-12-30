use super::command::Command;
use crate::observation::{
    entity::subscription::{
        dto::SubscriptionDto,
        repository::Repository,
        subscription::{Declaration, topic_token},
    },
    error::SubscriptionError,
};

pub struct Handler<R> {
    subscriptions: R,
}

impl<R: Repository> Handler<R> {
    pub fn new(subscriptions: R) -> Self {
        Self { subscriptions }
    }

    pub async fn handle(&self, command: Command) -> Result<SubscriptionDto, SubscriptionError> {
        if !topic_token(&command.id) || i64::try_from(command.expected_revision).is_err() {
            return Err(SubscriptionError::Invalid("id/revision"));
        }
        for _ in 0..8 {
            let previous = self.subscriptions.current(&command.id).await?;
            let next = Declaration::next(
                previous.as_ref(),
                &command.principal,
                &command.id,
                command.expected_revision,
                command.spec.clone(),
            )?;
            if previous.as_ref() == Some(&next) {
                return Ok(next.into());
            }
            let expected = previous.as_ref().map_or(0, |p| p.revision);
            if self.subscriptions.compare_and_set(expected, &next).await? {
                return Ok(next.into());
            }
        }
        Err(SubscriptionError::Conflict)
    }
}
