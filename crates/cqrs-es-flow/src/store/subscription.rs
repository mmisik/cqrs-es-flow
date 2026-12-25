//! Subscriptions: the transaction a subscription runs in, failure bookkeeping and health.

use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::error::FlowError;
use crate::log::{LogEvent, LogPosition};
use crate::retry::RetryPolicy;
use crate::tx::TxOps;

/// A subscription's transaction. Dropping it without [`commit`](Self::commit) rolls back.
pub trait SubscriptionTx: TxOps {
    /// The checkpoint this transaction locked. [`advance`](Self::advance) does not change it:
    /// the new position only takes effect on commit.
    fn checkpoint(&self) -> LogPosition;

    /// Reads up to `limit` events after the checkpoint, gap-safe (only from transactions that
    /// can no longer commit behind them), ordered by position.
    ///
    /// A backend that can detect per-aggregate ordering violations (Postgres: an event whose
    /// predecessor sorts after it) returns the safe prefix before the first violation. When
    /// that prefix is empty it returns [`FlowError::OrderingViolation`], and the worker parks
    /// the subscription immediately.
    fn read_batch(&mut self, limit: usize) -> BoxFuture<'_, Result<Vec<LogEvent>, FlowError>>;

    /// Tells the transaction how long the worker lets one handler call run
    /// ([`WorkerConfig::handler_timeout`](crate::WorkerConfig::handler_timeout)). The worker calls
    /// it once per transaction, after [`read_batch`](Self::read_batch) returned events and before
    /// the first handler runs.
    ///
    /// A backend whose handlers can block in the server (Postgres) bounds them there too: the
    /// client-side timeout drops the handler's future, which does not stop a statement the
    /// server is still executing. It should also remember what it needs for
    /// [`cancel_in_flight`](Self::cancel_in_flight). The limit is per call, not per transaction;
    /// the backend adds its own margin so the worker's timeout fires first in healthy operation.
    /// Server-side settings must end with the transaction. The default does nothing.
    fn limit_handler_calls(&mut self, _per_call: Duration) -> BoxFuture<'_, Result<(), FlowError>> {
        Box::pin(async { Ok(()) })
    }

    /// Best effort: asks the backend to stop whatever the transaction still has in flight. The
    /// worker calls it after a handler call timed out and its future was dropped, and before
    /// [`rollback`](Self::rollback), so the rollback does not queue behind a stuck statement
    /// that keeps the checkpoint lock and the transaction id (and with it the delivery horizon of
    /// every other subscription). Never fails; the default does nothing.
    fn cancel_in_flight(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    /// Wakes workflow instances waiting on `event` (built-in wait matcher). Returns how many.
    fn wake_waits<'a>(&'a mut self, event: &'a LogEvent) -> BoxFuture<'a, Result<u64, FlowError>>;

    /// Moves the checkpoint (and clears the failure counter).
    fn advance(&mut self, to: LogPosition) -> BoxFuture<'_, Result<(), FlowError>>;

    /// Commits everything done in this transaction together with the checkpoint.
    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<(), FlowError>>;

    /// Rolls back and releases the checkpoint lock before returning.
    ///
    /// Dropping a transaction also rolls back, but a backend may finish that in the background
    /// (sqlx does), so the lock can outlive the drop briefly and the next `begin_subscription`
    /// sees the subscription as busy. The worker calls this on every abandoned batch. The default
    /// just drops.
    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<(), FlowError>> {
        drop(self);
        Box::pin(async { Ok(()) })
    }
}

/// A failed attempt to record with
/// [`FlowStore::record_subscription_failure`](super::FlowStore::record_subscription_failure).
///
/// Built by the worker; a backend reads the fields. Non-exhaustive: build one with
/// [`new`](Self::new) (tests of a backend do).
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct SubscriptionFailure<'a> {
    /// What went wrong (stored as `last_error`).
    pub error: &'a str,
    /// The worker's "now"; `retry_at` is `now + backoff`.
    pub now: DateTime<Utc>,
    /// Decides backoff and when the attempt budget is used up.
    pub policy: RetryPolicy,
    /// Park regardless of the attempt budget (errors a retry cannot fix, e.g. an ordering
    /// violation). `retry_at` is then `now`.
    pub park_now: bool,
}

impl<'a> SubscriptionFailure<'a> {
    /// A failure with `error` at `now`, backed off by `policy`; it parks only when the attempt
    /// budget is used up.
    pub fn new(error: &'a str, now: DateTime<Utc>, policy: RetryPolicy) -> Self {
        Self {
            error,
            now,
            policy,
            park_now: false,
        }
    }

    /// Sets [`park_now`](Self::park_now).
    pub fn with_park_now(mut self, park_now: bool) -> Self {
        self.park_now = park_now;
        self
    }
}

/// What
/// [`FlowStore::record_subscription_failure`](super::FlowStore::record_subscription_failure)
/// did.
///
/// Non-exhaustive: match it with a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FailureOutcome {
    /// The checkpoint moved since the worker observed it (or could not be locked in time):
    /// nothing was recorded.
    Stale,
    /// The attempt was recorded. Build it with [`FailureOutcome::recorded`].
    #[non_exhaustive]
    Recorded {
        /// Failed attempts on the pending event, including this one.
        attempts: u32,
        /// Whether the subscription is now parked.
        parked: bool,
        /// When the next attempt may run.
        retry_at: DateTime<Utc>,
    },
}

impl FailureOutcome {
    /// [`Recorded`](Self::Recorded): `attempts` failed attempts on the pending event, `parked`
    /// when the subscription is now parked, `retry_at` when the next attempt may run.
    pub fn recorded(attempts: u32, parked: bool, retry_at: DateTime<Utc>) -> Self {
        Self::Recorded {
            attempts,
            parked,
            retry_at,
        }
    }
}

/// A subscription's state.
///
/// Returned by [`FlowStore::subscription`](super::FlowStore::subscription). Non-exhaustive: a
/// backend builds one with [`new`](Self::new) and the `with_*` setters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SubscriptionInfo {
    /// Name.
    pub name: String,
    /// Committed checkpoint. For partitioned sources this is the minimum
    /// coverage of all partitions in the active generation.
    pub position: LogPosition,
    /// Whether the subscription or any of its partitions is parked.
    /// For partitioned sources the failure details describe the least
    /// advanced parked partition, or the least advanced child if healthy.
    pub parked: bool,
    /// Least coverage among parked partitions. For an ordered subscription
    /// the ordinary checkpoint alone determines whether a wait is blocked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parked_position: Option<LogPosition>,
    /// Consecutive failures on the event after the checkpoint.
    pub attempts: u32,
    /// Last error.
    pub last_error: Option<String>,
    /// When the next attempt may run.
    pub retry_at: Option<DateTime<Utc>>,
}

impl SubscriptionInfo {
    /// A healthy subscription `name` at `position`: not parked, no failed attempts.
    pub fn new(name: impl Into<String>, position: LogPosition) -> Self {
        Self {
            name: name.into(),
            position,
            parked: false,
            parked_position: None,
            attempts: 0,
            last_error: None,
            retry_at: None,
        }
    }

    /// Sets the earliest parked partition checkpoint.
    pub fn with_parked_position(mut self, position: Option<LogPosition>) -> Self {
        self.parked_position = position;
        self
    }

    /// Sets [`parked`](Self::parked).
    pub fn with_parked(mut self, parked: bool) -> Self {
        self.parked = parked;
        self
    }

    /// Sets [`attempts`](Self::attempts).
    pub fn with_attempts(mut self, attempts: u32) -> Self {
        self.attempts = attempts;
        self
    }

    /// Sets [`last_error`](Self::last_error).
    pub fn with_last_error(mut self, last_error: Option<String>) -> Self {
        self.last_error = last_error;
        self
    }

    /// Sets [`retry_at`](Self::retry_at).
    pub fn with_retry_at(mut self, retry_at: Option<DateTime<Utc>>) -> Self {
        self.retry_at = retry_at;
        self
    }
}
