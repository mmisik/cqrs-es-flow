//! Operator actions and history.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// An operator action on a workflow instance.
///
/// Non-exhaustive: build one with [`new`](Self::new) (the worker's `Control` does).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct OperatorAction {
    /// Target instance.
    pub instance_id: Uuid,
    /// Idempotency key: applying the same operation id twice is a no-op.
    pub operation_id: Uuid,
    /// Who did it, for history.
    pub actor: Option<String>,
    /// What.
    pub operation: Operation,
}

impl OperatorAction {
    /// Applies `operation` to `instance_id`, idempotent by `operation_id`, with no actor.
    pub fn new(instance_id: Uuid, operation_id: Uuid, operation: Operation) -> Self {
        Self {
            instance_id,
            operation_id,
            actor: None,
            operation,
        }
    }

    /// Sets [`actor`](Self::actor).
    pub fn with_actor(mut self, actor: Option<String>) -> Self {
        self.actor = actor;
        self
    }
}

/// Operator actions.
///
/// Non-exhaustive, as are its struct variants: match it with a `_` arm and the variants with
/// `..`. Build the variants with fields with [`Operation::advance`] and
/// [`Operation::terminate`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Operation {
    /// Run the current step again now (a waiting instance re-arms its wait instead).
    Retry,
    /// Move to another step with a given state (validated against the graph by the worker).
    #[non_exhaustive]
    Advance {
        /// Target step.
        step: String,
        /// Target state.
        state: Value,
    },
    /// Stop the instance; status becomes `cancelled`.
    #[non_exhaustive]
    Terminate {
        /// Why.
        reason: String,
    },
    /// Start over from the initial state.
    Restart,
}

impl Operation {
    /// [`Advance`](Self::Advance) to `step` with `state`.
    pub fn advance(step: impl Into<String>, state: Value) -> Self {
        Self::Advance {
            step: step.into(),
            state,
        }
    }

    /// [`Terminate`](Self::Terminate) for `reason`.
    pub fn terminate(reason: impl Into<String>) -> Self {
        Self::Terminate {
            reason: reason.into(),
        }
    }
}

/// Result of [`FlowStore::operate`](super::FlowStore::operate).
///
/// Non-exhaustive: match it with a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum OperationOutcome {
    /// Applied now.
    Applied,
    /// This operation id was applied before.
    AlreadyApplied,
}

/// One history row.
///
/// Non-exhaustive: a backend builds one with [`new`](Self::new) and the `with_*` setters.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct HistoryEntry {
    /// When.
    pub at: DateTime<Utc>,
    /// Instance or deadline id.
    pub subject_id: Uuid,
    /// What happened, e.g. `step.advanced`, `step.retry`, `operator.terminate`,
    /// `deadline.scheduled`, `deadline.delivered`.
    pub kind: String,
    /// Step at the time (workflows).
    pub step: Option<String>,
    /// Details (errors, outcomes, from/to steps). Sensitive fields are never stored here.
    pub detail: Value,
    /// Operator operation id, if any.
    pub operation_id: Option<Uuid>,
}

impl HistoryEntry {
    /// A row about `subject_id` of `kind` at `at`, with no step, no detail (`null`) and no
    /// operation id.
    pub fn new(at: DateTime<Utc>, subject_id: Uuid, kind: impl Into<String>) -> Self {
        Self {
            at,
            subject_id,
            kind: kind.into(),
            step: None,
            detail: Value::Null,
            operation_id: None,
        }
    }

    /// Sets [`step`](Self::step).
    pub fn with_step(mut self, step: Option<String>) -> Self {
        self.step = step;
        self
    }

    /// Sets [`detail`](Self::detail).
    pub fn with_detail(mut self, detail: Value) -> Self {
        self.detail = detail;
        self
    }

    /// Sets [`operation_id`](Self::operation_id).
    pub fn with_operation_id(mut self, operation_id: Option<Uuid>) -> Self {
        self.operation_id = operation_id;
        self
    }
}
