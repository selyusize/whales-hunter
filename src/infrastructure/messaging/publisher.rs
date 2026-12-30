use crate::observation::{
    entity::delivery_signal::delivery_signal::{Audience, Event},
    error::DeliveryError,
    port::publisher::Publisher,
};
use async_nats::{
    HeaderMap,
    header::{NATS_EXPECTED_STREAM, NATS_MESSAGE_ID},
    jetstream::Context,
};
use async_trait::async_trait;
use std::time::Duration;

pub const OPERATIONAL_STREAM: &str = "WHALES_OP";
pub const SHADOW_STREAM: &str = "WHALES_SHADOW";

pub struct JetStreamPublisher {
    operational: Context,
    shadow: Context,
}

impl JetStreamPublisher {
    pub fn new(operational: Context, shadow: Context) -> Self {
        Self {
            operational,
            shadow,
        }
    }
}

#[async_trait]
impl Publisher for JetStreamPublisher {
    async fn publish(
        &self,
        audience: Audience,
        subject: &str,
        event: &Event,
    ) -> Result<(), DeliveryError> {
        if event.shadow_only() && audience != Audience::Shadow {
            return Err(DeliveryError::ShadowOnly);
        }
        if event.subject() != subject {
            return Err(DeliveryError::Invalid("subject"));
        }
        let (context, stream) = match audience {
            Audience::Operational => (&self.operational, OPERATIONAL_STREAM),
            Audience::Shadow => (&self.shadow, SHADOW_STREAM),
        };
        let mut headers = HeaderMap::new();
        headers.insert(NATS_MESSAGE_ID, event.id());
        headers.insert(NATS_EXPECTED_STREAM, stream);
        let payload = serde_json::to_vec(event)?;
        let ack = tokio::time::timeout(Duration::from_secs(5), async {
            context
                .publish_with_headers(subject.to_owned(), headers, payload.into())
                .await
                .map_err(|e| DeliveryError::Broker(e.to_string()))?
                .await
                .map_err(|e| DeliveryError::Broker(e.to_string()))
        })
        .await
        .map_err(|_| DeliveryError::Broker("таймаут JetStream ACK".into()))??;
        if ack.stream != stream {
            return Err(DeliveryError::Broker("ACK от неожиданного потока".into()));
        }
        Ok(())
    }
}
