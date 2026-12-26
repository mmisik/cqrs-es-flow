use super::{BoxError, Envelope};
use crate::FlowError;
use std::{future::Future, time::Duration};

/// Broker settlement after local processing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    /// Committed or already committed.
    Ack,
    /// Roll back and request redelivery after a delay.
    Retry(Duration),
    /// Permanent rejection. Terminate this delivery.
    Reject,
}

/// A single unsettled message. Dropping without settlement must allow redelivery.
pub trait Delivery: Send {
    /// Actual logical destination, independent of the embedded route.
    fn route(&self) -> &str;
    /// Exact received payload.
    fn bytes(&self) -> &[u8];
    /// Settle only this delivery. Never acknowledge other uncommitted deliveries.
    fn settle(self, disposition: Disposition) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// An at-least-once source with explicit settlement.
pub trait Consumer: Send {
    /// Transport-specific delivery handle.
    type Item: Delivery;
    /// Pull one message. None indicates the end of the stream.
    fn receive(&mut self) -> impl Future<Output = Result<Option<Self::Item>, BoxError>> + Send;
}

/// Outcome of reserving identity in the consumer's transaction.
pub enum Reservation<T> {
    /// Execute while the reservation is held.
    New(T),
    /// Already committed, including a matching resend with a new delivery ID.
    Duplicate,
    /// Same delivery ID with different bytes, or business key with a different command.
    Conflict,
}

/// A receiver transaction. Dropping or rolling back must also undo the reservation.
pub trait InboxTransaction: Send {
    /// Backend handle for business writes and optional reply staging.
    type Connection: Send;
    /// Access the same transaction.
    fn connection(&mut self) -> &mut Self::Connection;
    /// Commit effects and deduplication together.
    fn commit(self) -> impl Future<Output = Result<(), FlowError>> + Send;
    /// Undo all writes before asking for redelivery or rejecting.
    fn rollback(self) -> impl Future<Output = Result<(), FlowError>> + Send;
}

/// Atomic inbox store, scoped to a stable logical consumer name.
pub trait Inbox: Sync {
    /// Transaction opened for a new operation.
    type Tx: InboxTransaction;
    /// Serialize concurrent deliveries by both ID and business key. Verify exact bytes for
    /// the former, and source, route, kind, version and payload for the latter.
    fn reserve(
        &self,
        consumer: &str,
        message: &Envelope,
        bytes: &[u8],
    ) -> impl Future<Output = Result<Reservation<Self::Tx>, FlowError>> + Send;
}

/// Application logic for one transaction. See [`inbox_handler!`](crate::inbox_handler).
pub trait InboxHandler<C>: Sync {
    /// Return Ack to commit. All other outcomes roll back.
    fn handle(
        &self,
        connection: &mut C,
        message: &Envelope,
    ) -> impl Future<Output = Result<Disposition, BoxError>> + Send;
}

/// Receive, process and settle one message. Returns None at end of stream.
pub async fn consume_next<I: Inbox>(
    store: &I,
    consumer: &str,
    handler: &impl InboxHandler<<I::Tx as InboxTransaction>::Connection>,
    source: &mut impl Consumer,
) -> Result<Option<Disposition>, BoxError> {
    match source.receive().await? {
        Some(delivery) => consume_one(store, consumer, handler, delivery)
            .await
            .map(Some),
        None => Ok(None),
    }
}

/// Process and settle one delivery. Only the default JSON [`Envelope`] is accepted. Any other
/// format, including one written with a custom outbox codec, is rejected.
/// Infrastructure errors propagate without an ack, including uncertain commits. An ack failure
/// after commit is safe to redeliver.
pub async fn consume_one<I: Inbox>(
    store: &I,
    consumer: &str,
    handler: &impl InboxHandler<<I::Tx as InboxTransaction>::Connection>,
    delivery: impl Delivery,
) -> Result<Disposition, BoxError> {
    if consumer.trim().is_empty() {
        return Err(FlowError::Invalid("empty inbox consumer".into()).into());
    }
    let message = serde_json::from_slice::<Envelope>(delivery.bytes())
        .ok()
        .filter(|m| m.valid_header() && m.route == delivery.route());
    let disposition = if let Some(message) = message {
        match store.reserve(consumer, &message, delivery.bytes()).await? {
            Reservation::Conflict => Disposition::Reject,
            Reservation::Duplicate => Disposition::Ack,
            Reservation::New(mut tx) => {
                let result = handler.handle(tx.connection(), &message).await;
                if matches!(result, Ok(Disposition::Ack)) {
                    tx.commit().await?;
                } else {
                    tx.rollback().await?;
                }
                result?
            }
        }
    } else {
        Disposition::Reject
    };
    delivery.settle(disposition).await?;
    Ok(disposition)
}

/// Generate typed dispatch for an existing handler struct.
/// Each method takes `(&self, &mut Connection, &Envelope, Payload)` and returns
/// `Result<Disposition, BoxError>`. Unknown or invalid contracts are rejected.
#[macro_export]
macro_rules! inbox_handler {
    ($handler:ty, $connection:ty { $($ty:ty => $method:ident),+ $(,)? }) => {
        impl $crate::messaging::InboxHandler<$connection> for $handler {
            async fn handle(&self, connection: &mut $connection, message: &$crate::messaging::Envelope)
                -> Result<$crate::messaging::Disposition, $crate::messaging::BoxError>
            {
                $(if let Some(body) = message.decode::<$ty>() {
                    return self.$method(connection, message, body).await;
                })+
                Ok($crate::messaging::Disposition::Reject)
            }
        }
    };
}
