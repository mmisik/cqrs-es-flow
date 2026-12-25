//! Workflow instances: status, stored records and step results.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::workflow::AwaitSpec;

/// Lifecycle of a workflow instance.
///
/// Non-exhaustive: match it with a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorkflowStatus {
    /// Due at `run_at`.
    Ready,
    /// Claimed by a worker.
    Running,
    /// Waiting for an event (and possibly an expiry at `run_at`).
    Waiting,
    /// Finished with `Done`.
    Completed,
    /// Finished with `Fail`, a fatal error, or exhausted retries.
    Failed,
    /// Terminated by an operator. Distinct from completed.
    Cancelled,
}

impl WorkflowStatus {
    /// Storage name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Parses a storage name.
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "ready" => Self::Ready,
            "running" => Self::Running,
            "waiting" => Self::Waiting,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => return None,
        })
    }

    /// Whether the instance finished.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

/// The typed envelope of a workflow instance, the same for every workflow.
///
/// Non-exhaustive: a backend builds one with [`new`](Self::new) and the `with_*` setters.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct InstanceMeta {
    /// Instance id.
    pub id: Uuid,
    /// `Workflow::NAME`.
    #[serde(rename = "saga")]
    pub workflow: String,
    /// Current step.
    pub step: String,
    /// Status.
    pub status: WorkflowStatus,
    /// Whether the current step is compensating.
    pub compensating: bool,
    /// Attempts of the current step.
    pub attempts: u32,
    /// Steps completed.
    pub transitions: u64,
    /// Poll rounds since the instance entered its current step: rounds that returned to the same
    /// step with an unchanged state (`Next::poll`), which write no history. Reset to 0 whenever
    /// the step or its state changes, and by operator actions.
    #[serde(default)]
    pub polls: u32,
    /// When it runs next (ready) or when its wait expires (waiting).
    pub run_at: Option<DateTime<Utc>>,
    /// Correlation id.
    pub correlation_id: Option<String>,
    /// Parent instance.
    pub parent_id: Option<Uuid>,
    /// Root instance.
    pub root_id: Option<Uuid>,
    /// Last error.
    pub last_error: Option<String>,
    /// Created.
    pub created_at: DateTime<Utc>,
    /// Last changed.
    pub updated_at: DateTime<Utc>,
}

impl InstanceMeta {
    /// The envelope of instance `id` of workflow `workflow`, at `step` with `status`, created
    /// (and last changed) at `created_at`. Not compensating, no attempts or transitions yet, no
    /// `run_at`, correlation, parent, root or error.
    pub fn new(
        id: Uuid,
        workflow: impl Into<String>,
        step: impl Into<String>,
        status: WorkflowStatus,
        created_at: DateTime<Utc>,
    ) -> Self {
        Self {
            id,
            workflow: workflow.into(),
            step: step.into(),
            status,
            compensating: false,
            attempts: 0,
            transitions: 0,
            polls: 0,
            run_at: None,
            correlation_id: None,
            parent_id: None,
            root_id: None,
            last_error: None,
            created_at,
            updated_at: created_at,
        }
    }

    /// Sets [`compensating`](Self::compensating).
    pub fn with_compensating(mut self, compensating: bool) -> Self {
        self.compensating = compensating;
        self
    }

    /// Sets [`attempts`](Self::attempts).
    pub fn with_attempts(mut self, attempts: u32) -> Self {
        self.attempts = attempts;
        self
    }

    /// Sets [`transitions`](Self::transitions).
    pub fn with_transitions(mut self, transitions: u64) -> Self {
        self.transitions = transitions;
        self
    }

    /// Sets [`polls`](Self::polls).
    pub fn with_polls(mut self, polls: u32) -> Self {
        self.polls = polls;
        self
    }

    /// Sets [`run_at`](Self::run_at).
    pub fn with_run_at(mut self, run_at: Option<DateTime<Utc>>) -> Self {
        self.run_at = run_at;
        self
    }

    /// Sets [`correlation_id`](Self::correlation_id).
    pub fn with_correlation_id(mut self, correlation_id: Option<String>) -> Self {
        self.correlation_id = correlation_id;
        self
    }

    /// Sets [`parent_id`](Self::parent_id).
    pub fn with_parent_id(mut self, parent_id: Option<Uuid>) -> Self {
        self.parent_id = parent_id;
        self
    }

    /// Sets [`root_id`](Self::root_id).
    pub fn with_root_id(mut self, root_id: Option<Uuid>) -> Self {
        self.root_id = root_id;
        self
    }

    /// Sets [`last_error`](Self::last_error).
    pub fn with_last_error(mut self, last_error: Option<String>) -> Self {
        self.last_error = last_error;
        self
    }

    /// Sets [`updated_at`](Self::updated_at).
    pub fn with_updated_at(mut self, updated_at: DateTime<Utc>) -> Self {
        self.updated_at = updated_at;
        self
    }
}

/// An instance: envelope plus current step state.
///
/// Non-exhaustive: build one with [`new`](Self::new).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct WorkflowRecord {
    /// Envelope.
    pub meta: InstanceMeta,
    /// Current step's fields.
    pub state: Value,
}

impl WorkflowRecord {
    /// An instance with envelope `meta` and current step state `state`.
    pub fn new(meta: InstanceMeta, state: Value) -> Self {
        Self { meta, state }
    }
}

/// When the next step runs.
///
/// Non-exhaustive: match it with a `_` arm.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum NextRun {
    /// Persist the outgoing intent and schedule the next timer atomically.
    #[non_exhaustive]
    Remote {
        /// Durable intent.
        command: Box<crate::workflow::RemoteCommand>,
        /// When to check the reply.
        check_at: DateTime<Utc>,
    },
    /// Right away (`Next::go`), woken with `Continued`.
    Now,
    /// At a time (`Next::sleep`, `Next::until`, `Next::poll`), woken with `Timer`. Build it with
    /// [`NextRun::at`] or [`NextRun::at_hinted`].
    ///
    /// With a `wake_on` hint the store arms it like a wait (same per-transition boundary, same
    /// lock order, same catch-up scan), but a match only makes the instance due now and wakes it
    /// with [`Wake::Nudged`](crate::workflow::Wake::Nudged): the event is not delivered and the
    /// step is not changed. The hint is dropped when the instance is claimed or leaves the state.
    #[non_exhaustive]
    At {
        /// When it runs.
        at: DateTime<Utc>,
        /// Event that makes it run sooner, if any.
        wake_on: Option<AwaitSpec>,
    },
    /// When an event matches (woken with `Event`) or at `until` (woken with `WaitExpired`).
    /// Build it with [`NextRun::wait`].
    #[non_exhaustive]
    Wait {
        /// What to wait for.
        on: AwaitSpec,
        /// Optional expiry.
        until: Option<DateTime<Utc>>,
    },
}

impl NextRun {
    /// [`At`](Self::At) `at`, with no hint.
    pub fn at(at: DateTime<Utc>) -> Self {
        Self::At { at, wake_on: None }
    }

    /// [`At`](Self::At) `at`, made due earlier by an event matching `wake_on`.
    pub fn at_hinted(at: DateTime<Utc>, wake_on: Option<AwaitSpec>) -> Self {
        Self::At { at, wake_on }
    }

    /// [`Wait`](Self::Wait) for `on`, expiring at `until`.
    pub fn wait(on: AwaitSpec, until: Option<DateTime<Utc>>) -> Self {
        Self::Wait { on, until }
    }
}

/// Result of a workflow step, as the store records it.
///
/// Built by the worker; a backend matches it. Non-exhaustive, as are its struct variants: match
/// it with a `_` arm and the variants with `..`. Tests of a backend build the variants with
/// [`advanced`](Self::advanced), [`failed`](Self::failed) and [`retry`](Self::retry).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum StepRecord {
    /// Moved to a new step.
    #[non_exhaustive]
    Advanced {
        /// New step name.
        step: String,
        /// New step state.
        state: Value,
        /// Whether the new step is compensating.
        compensating: bool,
        /// When it runs.
        next: NextRun,
    },
    /// Finished with `Done`.
    Completed,
    /// Finished with `Fail`, a fatal error, or exhausted retries.
    #[non_exhaustive]
    Failed {
        /// Cause.
        error: String,
    },
    /// Transient error: run the same step again at `run_at`.
    #[non_exhaustive]
    Retry {
        /// Cause.
        error: String,
        /// When.
        run_at: DateTime<Utc>,
    },
}

impl StepRecord {
    /// [`Advanced`](Self::Advanced) to `step` with `state`, running per `next`.
    pub fn advanced(
        step: impl Into<String>,
        state: Value,
        compensating: bool,
        next: NextRun,
    ) -> Self {
        Self::Advanced {
            step: step.into(),
            state,
            compensating,
            next,
        }
    }

    /// [`Failed`](Self::Failed) with `error`.
    pub fn failed(error: impl Into<String>) -> Self {
        Self::Failed {
            error: error.into(),
        }
    }

    /// [`Retry`](Self::Retry) the same step at `run_at` after `error`.
    pub fn retry(error: impl Into<String>, run_at: DateTime<Utc>) -> Self {
        Self::Retry {
            error: error.into(),
            run_at,
        }
    }
}
