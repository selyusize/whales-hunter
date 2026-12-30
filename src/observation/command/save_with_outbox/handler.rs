use super::command::Command;
use crate::observation::entity::delivery_signal::{delivery_signal::Mode, repository::Repository};
use crate::observation::error::DeliveryError;

pub struct Handler<'a, R> {
    signals: &'a R,
}

impl<'a, R: Repository> Handler<'a, R> {
    pub fn new(signals: &'a R) -> Self {
        Self { signals }
    }

    pub async fn handle(&self, command: Command) -> Result<(), DeliveryError> {
        if command.signal.mode() != Mode::Live {
            return Err(DeliveryError::Replay);
        }
        self.signals.save_with_outbox(&command.signal).await?;
        Ok(())
    }
}
