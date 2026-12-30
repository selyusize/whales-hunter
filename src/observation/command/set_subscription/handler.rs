use super::command::Command;
use crate::observation::{
    entity::subscription::{
        dto::SubscriptionDto, repository::Repository, subscription::Declaration,
    },
    error::SubscriptionError,
};

pub struct Handler<'a, R> {
    subscriptions: &'a R,
}

impl<'a, R: Repository> Handler<'a, R> {
    pub fn new(subscriptions: &'a R) -> Self {
        Self { subscriptions }
    }

    pub async fn handle(&self, command: Command) -> Result<SubscriptionDto, SubscriptionError> {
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
