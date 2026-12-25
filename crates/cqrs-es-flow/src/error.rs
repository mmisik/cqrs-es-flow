//! Error types.

use std::error::Error as StdError;
use std::time::Duration;

use cqrs_es::AggregateError;
use cqrs_es::persist::PersistenceError;

type BoxError = Box<dyn StdError + Send + Sync + 'static>;

/// An error raised by a flow store or the worker itself.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FlowError {
    /// The backing store failed (connection, query, constraint).
    #[error("storage error: {0}")]
    Storage(#[source] BoxError),
    /// A row could not be (de)serialized.
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    /// The claim on a due item was lost to another worker (lease expired, fenced out).
    #[error("claim lost")]
    ClaimLost,
    /// The referenced workflow instance, deadline or subscription does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// The request is invalid (unknown workflow name, operator advance outside the graph, ...).
    #[error("invalid: {0}")]
    Invalid(String),
    /// A remote intent was rejected before any write. The worker may record
    /// a failed step with the original claim. Never use for uncertain commits.
    #[error("invalid remote command: {0}")]
    InvalidRemoteCommand(String),
    /// The log would be delivered out of per-aggregate order (an event sorts before its
    /// predecessor, or the predecessor is missing). Returned by
    /// [`SubscriptionTx::read_batch`](crate::store::SubscriptionTx::read_batch) when the safe
    /// prefix is empty. Retrying cannot help, so the worker parks the subscription at once;
    /// an operator fixes the cause and resumes it.
    #[error("ordering violation: {0}")]
    OrderingViolation(String),
}

impl FlowError {
    /// Wraps any storage-layer error.
    pub fn storage(err: impl StdError + Send + Sync + 'static) -> Self {
        Self::Storage(Box::new(err))
    }
}

/// A stored event could not be decoded into an aggregate's event type.
#[derive(Debug, thiserror::Error)]
#[error("cannot decode {aggregate_type}/{event_type}@{event_version}: {source}")]
#[non_exhaustive]
pub struct DecodeError {
    /// Aggregate type of the event.
    pub aggregate_type: String,
    /// Event type of the event.
    pub event_type: String,
    /// Event version of the event.
    pub event_version: String,
    /// The underlying error.
    #[source]
    pub source: PersistenceError,
}

/// Returned by an [`EventHandler`](crate::EventHandler). Any error makes the subscription retry the
/// same event with backoff; it never skips an event.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EventHandlerError {
    /// The event could not be decoded.
    #[error(transparent)]
    Decode(#[from] DecodeError),
    /// A flow operation failed.
    #[error(transparent)]
    Flow(#[from] FlowError),
    /// Anything else.
    #[error("{0}")]
    Other(#[source] BoxError),
}

impl EventHandlerError {
    /// Wraps an application error.
    pub fn other(err: impl StdError + Send + Sync + 'static) -> Self {
        Self::Other(Box::new(err))
    }
}

/// Returned by a workflow step.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StepError {
    /// Retry the same step with backoff (or after `retry_after`), up to the workflow's
    /// [`RetryPolicy`](crate::RetryPolicy).
    #[error("transient: {message}")]
    Transient {
        /// Human-readable cause.
        message: String,
        /// Overrides the computed backoff.
        retry_after: Option<Duration>,
    },
    /// Fail the instance now. It can still be retried or advanced by an operator.
    #[error("fatal: {message}")]
    Fatal {
        /// Human-readable cause.
        message: String,
    },
}

impl StepError {
    /// A transient error with the default backoff.
    pub fn transient(err: impl std::fmt::Display) -> Self {
        Self::Transient {
            message: err.to_string(),
            retry_after: None,
        }
    }

    /// A transient error retried after a fixed delay.
    pub fn retry_after(err: impl std::fmt::Display, after: Duration) -> Self {
        Self::Transient {
            message: err.to_string(),
            retry_after: Some(after),
        }
    }

    /// A fatal error.
    pub fn fatal(err: impl std::fmt::Display) -> Self {
        Self::Fatal {
            message: err.to_string(),
        }
    }

    /// Maps a cqrs-es command error: a domain rejection is fatal, a concurrency conflict or
    /// infrastructure failure is transient.
    ///
    /// An [`AlreadyDone`](crate::idempotency::AlreadyDone) rejection never reaches this from a
    /// stamped send — [`StepCtx::send`](crate::workflow::StepCtx::send),
    /// [`StepCtx::execute`](crate::workflow::StepCtx::execute) and the other command-id paths
    /// classify it to [`Executed::Duplicate`](crate::Executed::Duplicate) first, so the step
    /// proceeds instead of failing. From an unstamped
    /// [`Handle::send`](crate::Handle::send) it arrives like any other `UserError`; an
    /// application decides there whether "already done" is a success.
    pub fn from_aggregate<E: StdError>(err: AggregateError<E>) -> Self {
        match err {
            AggregateError::UserError(e) => Self::fatal(e),
            other => Self::transient(other),
        }
    }
}

impl<E: StdError> From<AggregateError<E>> for StepError {
    /// Like [`StepError::from_aggregate`]: lets a step write `ctx.send(&handle, cmd).await?`.
    /// A domain rejection becomes [`StepError::Fatal`]. The stamped sends
    /// ([`StepCtx::send`](crate::workflow::StepCtx::send),
    /// [`StepCtx::execute`](crate::workflow::StepCtx::execute)) classify ledger
    /// duplicates and [`AlreadyDone`](crate::idempotency::AlreadyDone) rejections to
    /// [`Executed::Duplicate`](crate::Executed::Duplicate) first, so what lands here is a
    /// genuine rejection.
    fn from(err: AggregateError<E>) -> Self {
        Self::from_aggregate(err)
    }
}

impl From<FlowError> for StepError {
    fn from(err: FlowError) -> Self {
        Self::transient(err)
    }
}

/// Returned by a [`DeadlineOwner`](crate::DeadlineOwner). Same semantics as [`StepError`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DeliveryError {
    /// Redeliver later with backoff.
    #[error("transient: {0}")]
    Transient(String),
    /// Give up on this generation; recorded as failed and visible to operators.
    #[error("fatal: {0}")]
    Fatal(String),
}

impl DeliveryError {
    /// Maps a cqrs-es command error like [`StepError::from_aggregate`].
    pub fn from_aggregate<E: StdError>(err: AggregateError<E>) -> Self {
        match err {
            AggregateError::UserError(e) => Self::Fatal(e.to_string()),
            other => Self::Transient(other.to_string()),
        }
    }
}

/// A workflow state row could not be decoded for its step.
///
/// Non-exhaustive: build one with [`new`](Self::new) or [`unknown_step`](Self::unknown_step).
#[derive(Debug, thiserror::Error)]
#[error("cannot decode state of step `{step}`: {source}")]
#[non_exhaustive]
pub struct StateDecodeError {
    /// The persisted step name.
    pub step: String,
    /// The underlying error.
    #[source]
    pub source: BoxError,
}

impl StateDecodeError {
    /// The state of `step` could not be decoded because of `source`.
    pub fn new(step: impl Into<String>, source: impl Into<BoxError>) -> Self {
        Self {
            step: step.into(),
            source: source.into(),
        }
    }

    /// The persisted step is not part of this workflow.
    pub fn unknown_step(step: &str) -> Self {
        Self {
            step: step.to_owned(),
            source: format!("unknown step `{step}`").into(),
        }
    }
}

/// A typed state received a wake it does not declare.
///
/// Non-exhaustive: build one with [`new`](Self::new) (custom [`FromWake`] impls do).
///
/// [`FromWake`]: crate::workflow::FromWake
#[derive(Debug, thiserror::Error)]
#[error("step cannot receive wake {wake}")]
#[non_exhaustive]
pub struct WakeMismatch {
    /// The wake's kind.
    pub wake: &'static str,
}

impl WakeMismatch {
    /// A mismatch on a wake of kind `wake` (see [`Wake::kind`](crate::Wake::kind)).
    pub fn new(wake: &'static str) -> Self {
        Self { wake }
    }
}
