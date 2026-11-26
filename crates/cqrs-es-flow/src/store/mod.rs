//! Backend interface (SPI). Implemented by `MemFlowStore` and `postgres-es-flow`; applications
//! do not call it directly.
//!
//! Every method here is a single atomic unit in the backend. Fenced methods take a [`Claim`] and
//! must fail with [`FlowError::ClaimLost`] when the claim token no longer matches (the lease
//! expired and another worker took the item), so a stale worker can never overwrite progress.

use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use uuid::Uuid;

use crate::error::FlowError;
use crate::log::LogPosition;

mod deadline;
mod operator;
mod queue;
mod subscription;
mod workflow;

pub use deadline::*;
pub use operator::*;
pub use queue::*;
pub use subscription::*;
pub use workflow::*;

/// A flow store.
pub trait FlowStore: Send + Sync + 'static {
    /// Opens a transaction for subscription `name`, creating its checkpoint at
    /// [`LogPosition::START`] if needed and locking it (one consumer at a time). Returns `None`
    /// when the subscription is parked or another consumer holds it.
    fn begin_subscription<'a>(
        &'a self,
        name: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn SubscriptionTx>>, FlowError>>;

    /// Resolves when new log events may be available, or after `max` at the latest.
    fn wait_for_log(&self, max: Duration) -> BoxFuture<'_, ()>;

    /// Records a failed attempt on the event after checkpoint `at`, fenced on that checkpoint.
    ///
    /// `at` is the checkpoint the worker observed (the failing event sits after it). Under the
    /// same lock that guards the checkpoint (Postgres: `FOR UPDATE` on the row; in memory: the
    /// state mutex) the store compares the stored checkpoint with `at`. If they differ, another
    /// consumer already moved the subscription on and the failure belongs to an event that is
    /// no longer pending: nothing is changed and [`FailureOutcome::Stale`] is returned (not an
    /// error). Otherwise it computes `attempts + 1`, the park decision and `retry_at` from
    /// `failure` under that lock, stores them and returns them in [`FailureOutcome::Recorded`].
    ///
    /// A failure on a subscription that never began creates its row at [`LogPosition::START`].
    ///
    /// A backend that cannot take the lock within a bounded time (Postgres: another session
    /// holds the checkpoint row) also returns [`FailureOutcome::Stale`]: nothing is recorded, the
    /// subscription is retried and fails again if the event is still bad. It is not an error.
    fn record_subscription_failure<'a>(
        &'a self,
        name: &'a str,
        at: LogPosition,
        failure: SubscriptionFailure<'a>,
    ) -> BoxFuture<'a, Result<FailureOutcome, FlowError>>;

    /// Checkpoint and health of a subscription.
    fn subscription<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SubscriptionInfo>, FlowError>>;

    /// The log position of the newest event (highest `sequence`) of aggregate
    /// `aggregate_type`/`aggregate_id` that is visible to this call, or `None` if it has none.
    ///
    /// Used for read-your-writes: called after a command returned, it is at or after the
    /// position of every event that command committed. A forgotten aggregate has no rows, so the
    /// result is `None`: nothing to wait for. Events committed after the erasure are found again.
    ///
    /// It never returns another aggregate's position. The method is required for a conforming
    /// store (the conformance group `positions` fails without it); the default only lets an
    /// existing third-party store keep compiling, and it fails, so a store that does not
    /// implement it cannot silently pretend to be consistent.
    fn latest_position<'a>(
        &'a self,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<LogPosition>, FlowError>> {
        let _ = (aggregate_type, aggregate_id);
        Box::pin(async {
            Err(FlowError::Invalid(
                "latest_position is not supported by this store".into(),
            ))
        })
    }

    /// The log position of the newest event that carries `write_id` under
    /// [`WRITE_ID_KEY`](crate::WRITE_ID_KEY) in its metadata, among the events of aggregate
    /// `aggregate_type`/`aggregate_id` visible to this call; `None` if there is none (the command
    /// produced no events, or the aggregate was forgotten).
    ///
    /// Read-your-writes for one [`Sent`](crate::Sent): the token is the write's own position,
    /// not the aggregate's latest one, so it never comes from another command, older or newer.
    ///
    /// `None` must mean the write emitted no events, never that the log missed them: a store
    /// that can lose writes from its log (Postgres: capture disabled on the events table) must
    /// tell the two apart and fail with [`FlowError::Invalid`] for a missing receipt instead of
    /// returning `None` or an older position, here and in
    /// [`latest_position`](Self::latest_position). The default fails, like `latest_position`'s:
    /// a store that does not implement it cannot pretend to be consistent.
    fn write_position<'a>(
        &'a self,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
        write_id: Uuid,
    ) -> BoxFuture<'a, Result<Option<LogPosition>, FlowError>> {
        let _ = (aggregate_type, aggregate_id, write_id);
        Box::pin(async {
            Err(FlowError::Invalid(
                "write_position is not supported by this store".into(),
            ))
        })
    }

    /// Unparks a subscription so it retries the failing event.
    fn resume_subscription<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), FlowError>>;

    /// Claims up to `limit` due items (workflows whose `run_at` passed, expired waits, due
    /// deadlines, and items whose lease expired), stamping a fresh claim token and a lease
    /// until `now + lease`. Uses the backend's own clock where it has one (Postgres:
    /// `clock_timestamp()`), `now` otherwise.
    ///
    /// Only items `routes` takes are claimed (see [`DueRoutes`]); the others are not touched,
    /// their `attempts` included, and do not count towards `limit`.
    fn claim_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
        lease: Duration,
        routes: &'a DueRoutes,
    ) -> BoxFuture<'a, Result<Vec<DueItem>, FlowError>>;

    /// Records the result of a workflow step. Fenced on the claim.
    fn finish_step(
        &self,
        claim: Claim,
        record: StepRecord,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<(), FlowError>>;

    /// Records the result of a deadline delivery. Fenced on the claim and the generation.
    fn finish_delivery(
        &self,
        claim: Claim,
        record: DeliveryRecord,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<(), FlowError>>;

    /// Loads an instance.
    fn instance(&self, id: Uuid) -> BoxFuture<'_, Result<Option<WorkflowRecord>, FlowError>>;

    /// Loads a deadline by stable id.
    fn deadline(&self, id: Uuid) -> BoxFuture<'_, Result<Option<DeadlineRecord>, FlowError>>;

    /// Applies an operator action. Idempotent by `operation_id`: repeating the same kind of
    /// action on the same instance returns [`OperationOutcome::AlreadyApplied`] (its arguments, e.g. an advance's
    /// target step, are not compared). An id already used for another instance or another kind of
    /// action is refused with [`FlowError::Invalid`], never reported as applied.
    fn operate(
        &self,
        action: OperatorAction,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<OperationOutcome, FlowError>>;

    /// History of an instance or deadline, newest first.
    fn history(
        &self,
        subject: Uuid,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<HistoryEntry>, FlowError>>;
}
