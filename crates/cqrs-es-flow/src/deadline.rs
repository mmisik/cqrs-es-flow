//! Generic deadlines: "call owner X at time T", with generations so stale deliveries are no-ops.
//!
//! A deadline kind is one payload type implementing [`Deadline`] (usually derived) plus one
//! [`DeadlineOwner`]. Scheduling and cancelling happen inside a [`FlowTx`](crate::FlowTx), so
//! they commit together with whatever caused them.

use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use cqrs_es::{Aggregate, CqrsFramework, EventStore};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::command::{Dispatch, Handle};
use crate::error::DeliveryError;
use crate::idempotency::Executed;
use crate::retry::RetryPolicy;

/// Namespace for [`stable_deadline_id`]. Frozen: changing it changes every deadline id.
pub const DEADLINE_ID_NAMESPACE: Uuid = Uuid::from_u128(0x6a1f_3c2e_8b4d_4f7a_9e15_c0d2_7b38_e941);

/// Metadata key carrying the deterministic command id on commands sent by the worker.
pub const COMMAND_ID_KEY: &str = "flow.command_id";

/// A deadline payload type. `KIND` names the deadline in storage, metrics and the key.
pub trait Deadline: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Stable kind name, e.g. `"offer_expiry"`.
    const KIND: &'static str;
}

/// Identifies one deadline slot: `(kind, owner type, owner id, slot)`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RawDeadlineKey {
    /// [`Deadline::KIND`].
    pub kind: String,
    /// Owner aggregate type (usually `Aggregate::TYPE`).
    pub owner_type: String,
    /// Owner aggregate id.
    pub owner_id: String,
    /// Distinguishes several deadlines of one kind on one owner. Empty by default.
    pub slot: String,
}

impl RawDeadlineKey {
    /// The key's stable id, see [`stable_deadline_id`].
    pub fn stable_id(&self) -> Uuid {
        stable_deadline_id(&self.kind, &self.owner_type, &self.owner_id, &self.slot)
    }
}

/// The deadline id for a key: a uuid v5 over the four parts, separated by `\u{1f}`.
///
/// Public and frozen so other services (a wire contract) can derive the same id.
pub fn stable_deadline_id(kind: &str, owner_type: &str, owner_id: &str, slot: &str) -> Uuid {
    let name = [kind, owner_type, owner_id, slot].join("\u{1f}");
    Uuid::new_v5(&DEADLINE_ID_NAMESPACE, name.as_bytes())
}

/// A typed key for deadline kind `D`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DeadlineKey<D> {
    raw: RawDeadlineKey,
    _kind: PhantomData<fn() -> D>,
}

impl<D> Clone for DeadlineKey<D> {
    fn clone(&self) -> Self {
        Self {
            raw: self.raw.clone(),
            _kind: PhantomData,
        }
    }
}

impl<D: Deadline> DeadlineKey<D> {
    /// A key for an owner given by type name and id.
    pub fn new(owner_type: impl Into<String>, owner_id: impl Into<String>) -> Self {
        Self {
            raw: RawDeadlineKey {
                kind: D::KIND.to_owned(),
                owner_type: owner_type.into(),
                owner_id: owner_id.into(),
                slot: String::new(),
            },
            _kind: PhantomData,
        }
    }

    /// A key owned by aggregate `A`.
    pub fn for_aggregate<A: Aggregate>(owner_id: impl Into<String>) -> Self {
        Self::new(A::TYPE, owner_id)
    }

    /// Sets the slot.
    pub fn slot(mut self, slot: impl Into<String>) -> Self {
        self.raw.slot = slot.into();
        self
    }

    /// The untyped key.
    pub fn raw(&self) -> &RawDeadlineKey {
        &self.raw
    }

    /// The deadline's stable id.
    pub fn id(&self) -> Uuid {
        self.raw.stable_id()
    }
}

/// A scheduled deadline as reported back to the scheduler.
///
/// Returned by a backend's `schedule_deadline`. Non-exhaustive: build one with
/// [`new`](Self::new).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ScheduledDeadline {
    /// Stable id.
    pub id: Uuid,
    /// Generation after this call. Bumped on every (re)schedule.
    pub generation: u64,
}

impl ScheduledDeadline {
    /// Deadline `id` at `generation`.
    pub fn new(id: Uuid, generation: u64) -> Self {
        Self { id, generation }
    }
}

/// A deadline being delivered to its owner.
///
/// Non-exhaustive: the worker builds it. Tests build one with [`Elapsed::new`] and the
/// `with_*` setters.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Elapsed<D> {
    /// Stable id.
    pub id: Uuid,
    /// The key.
    pub key: RawDeadlineKey,
    /// Generation being delivered. A newer generation makes this delivery stale.
    pub generation: u64,
    /// Delivery round within the generation: 0 at first, bumped by every
    /// [`Outcome::Reschedule`], reset by a (re)schedule. Retries of one delivery keep it.
    pub round: u32,
    /// When it was due.
    pub due_at: DateTime<Utc>,
    /// When it is being delivered.
    pub now: DateTime<Utc>,
    /// Delivery attempt, 1-based.
    pub attempt: u32,
    /// The payload given at schedule time.
    pub payload: D,
}

impl<D> Elapsed<D> {
    /// A first delivery (round 0, attempt 1) of the deadline at `key`, generation `generation`,
    /// due at `due_at` with `payload`. The id is the key's [`stable id`](RawDeadlineKey::stable_id)
    /// and `now` is `due_at` (see [`with_now`](Self::with_now)).
    pub fn new(key: RawDeadlineKey, generation: u64, due_at: DateTime<Utc>, payload: D) -> Self {
        Self {
            id: key.stable_id(),
            key,
            generation,
            round: 0,
            due_at,
            now: due_at,
            attempt: 1,
            payload,
        }
    }

    /// Sets [`round`](Self::round).
    pub fn with_round(mut self, round: u32) -> Self {
        self.round = round;
        self
    }

    /// Sets [`attempt`](Self::attempt).
    pub fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = attempt;
        self
    }

    /// Sets [`now`](Self::now).
    pub fn with_now(mut self, now: DateTime<Utc>) -> Self {
        self.now = now;
        self
    }

    /// Deterministic command id for this delivery: a uuid v5 of the id, the generation and the
    /// delivery round, so the receiving event store can drop a duplicate after a redelivery
    /// (a retry keeps all three) but not the command of the next delivery after
    /// [`Outcome::Reschedule`] (new round) or of a rescheduled deadline (new generation).
    ///
    /// Round 0 hashes the generation alone, exactly as before rounds existed, so ids of
    /// deliveries that never rescheduled are unchanged.
    pub fn command_id(&self) -> Uuid {
        let mut name = Vec::with_capacity(12);
        name.extend_from_slice(&self.generation.to_be_bytes());
        if self.round > 0 {
            name.extend_from_slice(&self.round.to_be_bytes());
        }
        Uuid::new_v5(&self.id, &name)
    }

    /// Metadata to send with the owner's command.
    pub fn command_metadata(&self) -> HashMap<String, String> {
        HashMap::from([
            (COMMAND_ID_KEY.to_owned(), self.command_id().to_string()),
            ("flow.deadline_id".to_owned(), self.id.to_string()),
            ("flow.deadline_kind".to_owned(), self.key.kind.clone()),
            (
                "flow.deadline_generation".to_owned(),
                self.generation.to_string(),
            ),
            ("flow.deadline_round".to_owned(), self.round.to_string()),
        ])
    }
}

/// What the owner did with a delivery. The owner stays authoritative.
///
/// Non-exhaustive: the worker matches it; if you match it, add a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// The owner acted on it (or had already acted: idempotent).
    Applied,
    /// The owner's own state says this deadline no longer applies.
    Stale,
    /// Not yet: deliver again at this time (e.g. delivered early against the owner's due time).
    /// The next delivery is a new round of the same generation and gets a new
    /// [`Elapsed::command_id`], so a command sent now does not shadow the next one.
    Reschedule(DateTime<Utc>),
}

/// Receives elapsed deadlines of one kind.
pub trait DeadlineOwner: Send + Sync + 'static {
    /// The deadline kind this owner handles.
    type Deadline: Deadline;

    /// Retry policy for transient delivery errors.
    fn retry(&self) -> RetryPolicy {
        RetryPolicy::default()
    }

    /// Called when a deadline of this kind is due. Called at least once per generation.
    fn elapsed(
        &self,
        deadline: Elapsed<Self::Deadline>,
    ) -> impl Future<Output = Result<Outcome, DeliveryError>> + Send;
}

/// The common case: an elapsed deadline becomes one command on its owner aggregate.
///
/// The command is sent to `key.owner_id` with [`Elapsed::command_metadata`]. A domain
/// rejection is treated as [`Outcome::Stale`] (the aggregate decided it no longer applies);
/// conflicts and infrastructure errors are retried. A redelivery of a generation and round whose
/// command already committed is refused by the event store (see [`crate::idempotency`]) and reported as
/// [`Outcome::Applied`]; the same applies to an [`AlreadyDone`](crate::AlreadyDone) rejection,
/// the aggregate's own "the effect already happened" — both mean the delivery is satisfied. This
/// needs a store that deduplicates by `flow.command_id` (`MemEventStore`, or Postgres with the
/// capture trigger's `dedupe_commands` option); the classification itself is the sender's and
/// works on every store.
pub struct CommandDeadline<A, D, F>
where
    A: Aggregate,
{
    handle: Handle<A>,
    to_command: F,
    retry: RetryPolicy,
    _kind: PhantomData<fn() -> D>,
}

impl<A, D, F> CommandDeadline<A, D, F>
where
    A: Aggregate + 'static,
    D: Deadline,
    F: Fn(&Elapsed<D>) -> A::Command + Send + Sync + 'static,
{
    /// An owner that maps each elapsed deadline to a command and sends it to `cqrs`
    /// (see [`from_handle`](Self::from_handle)).
    pub fn new<ES>(cqrs: Arc<CqrsFramework<A, ES>>, to_command: F) -> Self
    where
        ES: EventStore<A>,
        CqrsFramework<A, ES>: Dispatch<A>,
    {
        Self::from_handle(Handle::new(cqrs), to_command)
    }

    /// An owner that maps each elapsed deadline to a command and sends it through `handle`.
    pub fn from_handle(handle: Handle<A>, to_command: F) -> Self {
        Self {
            handle,
            to_command,
            retry: RetryPolicy::default(),
            _kind: PhantomData,
        }
    }

    /// Overrides the retry policy.
    #[must_use]
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }
}

impl<A, D, F> DeadlineOwner for CommandDeadline<A, D, F>
where
    A: Aggregate + 'static,
    A::Command: Send,
    A::Error: Send + 'static,
    D: Deadline,
    F: Fn(&Elapsed<D>) -> A::Command + Send + Sync + 'static,
{
    type Deadline = D;

    fn retry(&self) -> RetryPolicy {
        self.retry
    }

    async fn elapsed(&self, deadline: Elapsed<D>) -> Result<Outcome, DeliveryError> {
        let command = (self.to_command)(&deadline);
        let metadata = deadline.command_metadata();
        match self
            .handle
            .send_stamped(&deadline.key.owner_id, command, HashMap::new(), metadata)
            .await
        {
            // Applied or a duplicate: an earlier delivery of this generation and round already
            // committed, or the aggregate says the effect already happened.
            Ok(Executed::Applied | Executed::Duplicate) => Ok(Outcome::Applied),
            Err(cqrs_es::AggregateError::UserError(_)) => Ok(Outcome::Stale),
            Err(other) => Err(DeliveryError::Transient(other.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Serialize, Deserialize)]
    struct OfferExpiry;
    impl Deadline for OfferExpiry {
        const KIND: &'static str = "offer_expiry";
    }

    fn elapsed(generation: u64, round: u32) -> Elapsed<OfferExpiry> {
        Elapsed {
            id: stable_deadline_id("offer_expiry", "Quotation", "q-1", ""),
            key: DeadlineKey::<OfferExpiry>::new("Quotation", "q-1")
                .raw()
                .clone(),
            generation,
            round,
            due_at: Utc::now(),
            now: Utc::now(),
            attempt: 1,
            payload: OfferExpiry,
        }
    }

    #[test]
    fn command_id_depends_on_generation_and_round_but_not_attempt() {
        let first = elapsed(1, 0);
        let retried = elapsed(1, 0).with_attempt(3);
        assert_eq!(first.command_id(), retried.command_id());
        assert_ne!(first.command_id(), elapsed(2, 0).command_id());
        assert_ne!(first.command_id(), elapsed(1, 1).command_id());
        assert_ne!(elapsed(1, 1).command_id(), elapsed(1, 2).command_id());
        assert_ne!(elapsed(1, 1).command_id(), elapsed(2, 1).command_id());
    }

    /// Round 0 is derived from the generation alone, as it was before rounds existed: ids of
    /// deliveries that never rescheduled do not change.
    #[test]
    fn round_zero_keeps_the_original_derivation() {
        let e = elapsed(7, 0);
        assert_eq!(e.command_id(), Uuid::new_v5(&e.id, &7u64.to_be_bytes()));
    }

    #[test]
    fn stable_id_is_deterministic_and_slot_sensitive() {
        let a = DeadlineKey::<OfferExpiry>::new("Quotation", "q-1");
        let b = DeadlineKey::<OfferExpiry>::new("Quotation", "q-1");
        assert_eq!(a.id(), b.id());
        assert_ne!(a.id(), a.clone().slot("rev-2").id());
        assert_eq!(
            a.id(),
            stable_deadline_id("offer_expiry", "Quotation", "q-1", "")
        );
    }
}
