use super::command::{Command, StatusInput};
use crate::observation::{
    entity::subscription::repository::StatusRepository, error::SubscriptionError,
};
use std::sync::Arc;

pub struct Handler {
    repository: Arc<dyn StatusRepository>,
}

impl Handler {
    pub fn new(repository: Arc<dyn StatusRepository>) -> Self {
        Self { repository }
    }

    pub async fn handle(&self, command: Command) -> Result<(), SubscriptionError> {
        let session = match &command.input {
            StatusInput::Claim { session }
            | StatusInput::Release { session }
            | StatusInput::Replace { session, .. } => session,
        };
        if session.is_nil() {
            return Err(SubscriptionError::Invalid("session"));
        }
        if let StatusInput::Replace {
            sequence,
            captured_at,
            rows,
            ..
        } = &command.input
        {
            let mut keys = std::collections::HashSet::new();
            if *sequence == 0
                || i64::try_from(*sequence).is_err()
                || captured_at.offset() != time::UtcOffset::UTC
                || rows.len() > 4096
                || rows.iter().any(|row| {
                    !row.valid(*captured_at) || !keys.insert((&row.id, row.revision, &row.symbol))
                })
            {
                return Err(SubscriptionError::Invalid("watermark"));
            }
        }
        if !self.repository.apply_status(command.input).await? {
            return Err(SubscriptionError::Conflict);
        }
        Ok(())
    }
}
