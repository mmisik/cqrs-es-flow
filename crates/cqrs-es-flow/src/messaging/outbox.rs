use super::{
    BoxError, Envelope, Message, Registry,
    observation::{Event, NoopObserver, Observe},
};
use crate::{EventHandlerError, FlowError, FlowTx, LogEvent, RetryPolicy};
use std::{future::Future, time::Duration};
use uuid::Uuid;

/// Transaction-side write. Stage identical retries once, reject identity conflicts.
/// The caller commits this write with its business data or subscription checkpoint.
pub trait Outbox {
    /// Persist the bytes returned by [`encode_checked`](super::encode_checked) for the same
    /// registry that [`publish_one`] uses.
    fn stage(
        &mut self,
        registry: &impl Registry,
        message: &Envelope,
    ) -> impl Future<Output = Result<(), FlowError>> + Send;
}

/// A private event that should have produced a public fact but could not. Holds no payload.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Violation<'a> {
    /// Subscription that skipped the event.
    pub subscription: &'a str,
    /// The skipped event. Persist its identity and type only, never the payload.
    pub event: &'a LogEvent,
    /// Bounded code: `undecodable` or `invalid_contract`.
    pub reason: &'static str,
}

/// Fixed arguments of a generated `#[outbox]` handler.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct OutboxTarget {
    pub subscription: &'static str,
    pub source: &'static str,
    pub record_malformed: bool,
}

/// Stage the result of one `#[publish]` method. Only an event that can never be mapped counts
/// as malformed. Every other error still fails the batch, so an outage skips nothing.
#[doc(hidden)]
pub async fn stage_mapped<M: Message>(
    tx: &mut FlowTx<'_>,
    registry: &impl Registry,
    target: OutboxTarget,
    log: &LogEvent,
    mapped: Result<Option<M>, EventHandlerError>,
) -> Result<(), EventHandlerError> {
    let reason = match mapped {
        Ok(None) => return Ok(()),
        Ok(Some(body)) if target.record_malformed && !body.valid() => "invalid_contract",
        Ok(Some(body)) => {
            let Some(message) = Envelope::from_event(target.source, log, 0, &body)? else {
                return Ok(());
            };
            if !target.record_malformed || registry.accepts(&message) {
                return Ok(tx.stage(registry, &message).await?);
            }
            "invalid_contract"
        }
        Err(EventHandlerError::Decode(_)) if target.record_malformed => "undecodable",
        Err(error) => return Err(error),
    };
    tx.record_violation(&Violation {
        subscription: target.subscription,
        event: log,
        reason,
    })
    .await?;
    // Decode errors can quote the payload, so log the reason code only.
    tracing::error!(
        subscription = target.subscription,
        aggregate_type = %log.aggregate_type,
        tx = log.position.tx,
        position = log.position.position,
        sequence = log.sequence,
        event_type = %log.event_type,
        reason,
        "malformed event skipped, no fact published"
    );
    Ok(())
}

/// One leased, immutable publication.
pub struct Publication {
    /// Delivery identity recorded when staged.
    pub message_id: Uuid,
    /// Broker deduplication key and row identity.
    pub logical_id: Uuid,
    /// Unique per claim, including reclaims by the same worker.
    pub token: Uuid,
    /// One-based attempt, including this claim.
    pub attempt: u32,
    /// Stored wire representation. Never reserialize it during a retry.
    pub bytes: Vec<u8>,
}

/// Persistent relay side of the outbox. No database locks held across a network call.
pub trait Relay: Sync {
    /// Atomically lease a ready row, reclaiming expired leases.
    fn claim(
        &self,
        lease: Duration,
    ) -> impl Future<Output = Result<Option<Publication>, FlowError>> + Send;
    /// Mark published, or reschedule after the given delay. Fence both writes by token.
    fn finish(
        &self,
        claim: &Publication,
        retry_after: Option<Duration>,
    ) -> impl Future<Output = Result<(), FlowError>> + Send;
}

/// Producer contract. Return success only after durable broker confirmation.
/// If confirmation is uncertain, return an error so the relay retries the same bytes and ID.
pub trait Publisher: Sync {
    /// Publish to a logical destination with an optional broker-side deduplication hint.
    fn publish(
        &self,
        route: &str,
        logical_id: Uuid,
        bytes: &[u8],
    ) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// Outcome of one relay iteration.
#[derive(Debug)]
pub enum PublishOutcome {
    /// No row was ready.
    Idle,
    /// Broker confirmed and the outbox recorded success.
    Published,
    /// A broker failure was recorded for retry.
    Retry(BoxError),
    /// Corrupt or incompatible data. Retained for retry at the backoff cap.
    Invalid,
}

/// Relay one publication. A row that the registry's codec cannot read is
/// [`PublishOutcome::Invalid`]. The retry policy supplies backoff only. Broker outages never
/// exhaust a budget. A crash after confirmation can cause duplicate delivery.
pub async fn publish_one(
    store: &impl Relay,
    publisher: &impl Publisher,
    registry: &impl Registry,
    lease: Duration,
    retry: &RetryPolicy,
) -> Result<PublishOutcome, FlowError> {
    publish_one_observed(store, publisher, registry, lease, retry, &NoopObserver).await
}

/// As [`publish_one`], reporting broker failures and claim losses independently of retry storage.
pub async fn publish_one_observed(
    store: &impl Relay,
    publisher: &impl Publisher,
    registry: &impl Registry,
    lease: Duration,
    retry: &RetryPolicy,
    observer: &(impl Observe + ?Sized),
) -> Result<PublishOutcome, FlowError> {
    let Some(claim) = store.claim(lease).await? else {
        return Ok(PublishOutcome::Idle);
    };
    let message = registry.codec().decode(&claim.bytes).filter(|decoded| {
        decoded.id == claim.message_id
            && decoded.logical_id == claim.logical_id
            && decoded.valid_header()
            && registry.accepts(decoded)
    });
    let (outcome, delay) = match message {
        Some(decoded) => match publisher
            .publish(&decoded.route, claim.logical_id, &claim.bytes)
            .await
        {
            Ok(()) => (PublishOutcome::Published, None),
            Err(error) => {
                observer.event(Event::PublishFailed);
                (
                    PublishOutcome::Retry(error),
                    Some(retry.backoff(claim.attempt)),
                )
            }
        },
        None => (PublishOutcome::Invalid, Some(retry.cap)),
    };
    if let Err(error) = store.finish(&claim, delay).await {
        if matches!(error, FlowError::ClaimLost) {
            observer.event(Event::ClaimLost);
        }
        return Err(error);
    }
    Ok(outcome)
}

/// Generate a checkpointed [`crate::EventHandler`] from private event names and mappers.
/// A mapper takes `&LogEvent` and returns `Result<Option<Payload>, EventHandlerError>`.
/// Returning None explicitly skips the event. Mapping and staging errors fail the batch.
/// For multiple outputs or stateful translation implement EventHandler directly.
#[macro_export]
macro_rules! outbox_handler {
    ($vis:vis $name:ident, $subscription:literal, $backend:ty, $registry:expr,
        $source:literal, $aggregate:literal { $($event:literal => $map:expr),+ $(,)? }) => {
        /// Checkpointed subscription for public facts.
        $vis struct $name;
        impl $crate::EventHandler for $name {
            const NAME: &'static str = $subscription;
            fn filter(&self) -> $crate::Filter {
                $crate::Filter::all().and_aggregate_type($aggregate).events([$($event),+])
            }
            async fn handle(&self, tx: &mut $crate::FlowTx<'_>, log: &$crate::LogEvent)
                -> Result<(), $crate::EventHandlerError> {
                if log.erased || log.aggregate_type != $aggregate { return Ok(()); }
                let message = match log.event_type.as_str() {
                    $($event => {
                        let Some(body) = ($map)(log)? else { return Ok(()); };
                        $crate::messaging::Envelope::from_event($source, log, 0, &body)?
                    },)+
                    _ => return Ok(()),
                };
                if let Some(message) = message {
                    let backend = tx.backend::<$backend>().ok_or_else(||
                        $crate::FlowError::Invalid("outbox backend mismatch".into()))?;
                    $crate::messaging::Outbox::stage(backend, &$registry, &message).await?;
                }
                Ok(())
            }
        }
    };
}
