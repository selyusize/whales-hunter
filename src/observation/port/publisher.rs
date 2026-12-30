use crate::observation::entity::delivery_signal::delivery_signal::{Audience, Event};
use crate::observation::error::DeliveryError;
use async_trait::async_trait;

#[async_trait]
pub trait Publisher: Send + Sync {
    async fn publish(
        &self,
        audience: Audience,
        subject: &str,
        event: &Event,
    ) -> Result<(), DeliveryError>;
}
