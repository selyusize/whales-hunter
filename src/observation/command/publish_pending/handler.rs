use super::command::Command;
use crate::observation::error::DeliveryError;
use crate::observation::{
    entity::delivery_signal::{
        delivery_signal::{Audience, Mode},
        repository::Repository,
    },
    port::publisher::Publisher,
};

pub struct Handler<'a, R, P> {
    signals: &'a R,
    publisher: &'a P,
}

impl<'a, R: Repository, P: Publisher> Handler<'a, R, P> {
    pub fn new(signals: &'a R, publisher: &'a P) -> Self {
        Self { signals, publisher }
    }

    pub async fn handle(&self, command: Command) -> Result<usize, DeliveryError> {
        if command.mode != Mode::Live {
            return Err(DeliveryError::Replay);
        }
        if command.limit == 0 || command.limit > 1000 {
            return Err(DeliveryError::Invalid("limit"));
        }
        let ids = self.signals.pending_ids(command.limit).await?;
        let mut sent = 0;
        for id in ids {
            let Some(prepared) = self.signals.prepare(&id, command.now).await? else {
                continue;
            };
            let event = prepared.event;
            if event.shadow_only() && prepared.audience != Audience::Shadow {
                return Err(DeliveryError::ShadowOnly);
            }
            if event.id() != id {
                return Err(DeliveryError::Invalid("outbox event_id"));
            }
            self.publisher
                .publish(prepared.audience, &event.subject(), &event)
                .await?;
            self.signals.mark_sent(&id).await?;
            sent += 1;
        }
        Ok(sent)
    }
}
