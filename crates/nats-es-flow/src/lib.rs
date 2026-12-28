//! NATS JetStream transport for cqrs-es-flow.
//!
//! The caller owns client authentication, streams, retention and consumer configuration.
//! See the [crate guide](https://github.com/mmisik/cqrs-es-flow/tree/main/crates/nats-es-flow).

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

use async_nats::jetstream::{
    self, AckKind,
    consumer::{AckPolicy, PullConsumer, pull},
    message::PublishMessage,
};
use cqrs_es_flow::messaging::{BoxError, Consumer, Delivery, Disposition, Publisher};
use futures::TryStreamExt;
use uuid::Uuid;

/// Publisher using a caller-configured JetStream context.
#[derive(Clone)]
pub struct JetStreamPublisher(pub jetstream::Context);

impl Publisher for JetStreamPublisher {
    async fn publish(&self, route: &str, logical_id: Uuid, bytes: &[u8]) -> Result<(), BoxError> {
        if route.split('.').any(str::is_empty)
            || route
                .chars()
                .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '*' | '>'))
        {
            return Err("expected a concrete NATS subject".into());
        }
        let publication = PublishMessage::build()
            .message_id(logical_id.to_string())
            .payload(bytes.to_vec().into());
        // The first await submits the publish. Only the second confirms persistence.
        self.0
            .send_publish(route.to_owned(), publication)
            .await?
            .await?;
        Ok(())
    }
}

/// One pull stream. Each message requires an individual acknowledgement.
pub struct JetStreamConsumer(pull::Stream);

impl JetStreamConsumer {
    /// Subscribe to an existing durable pull consumer. Reject cumulative or automatic acks.
    pub async fn new(consumer: &PullConsumer) -> Result<Self, BoxError> {
        let config = &consumer.cached_info().config;
        if config.ack_policy != AckPolicy::Explicit || config.durable_name.is_none() {
            return Err("expected durable pull consumer with explicit acknowledgements".into());
        }
        Ok(Self(
            consumer
                .stream()
                .max_messages_per_batch(1)
                .messages()
                .await?,
        ))
    }
}

impl Consumer for JetStreamConsumer {
    type Item = JetStreamDelivery;

    async fn receive(&mut self) -> Result<Option<Self::Item>, BoxError> {
        Ok(self.0.try_next().await?.map(JetStreamDelivery))
    }
}

/// An unsettled JetStream message.
pub struct JetStreamDelivery(jetstream::Message);

impl Delivery for JetStreamDelivery {
    fn route(&self) -> &str {
        self.0.subject.as_str()
    }
    fn bytes(&self) -> &[u8] {
        &self.0.payload
    }
    async fn settle(self, disposition: Disposition) -> Result<(), BoxError> {
        match disposition {
            Disposition::Ack => self.0.double_ack().await,
            Disposition::Retry(delay) => self.0.ack_with(AckKind::Nak(Some(delay))).await,
            Disposition::Reject => self.0.ack_with(AckKind::Term).await,
        }
    }
}
pub mod driver;
