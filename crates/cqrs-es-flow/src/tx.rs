//! The transaction a handler runs in.
//!
//! Every handler call happens inside one store transaction that also advances the
//! subscription's checkpoint. Whatever the handler does through [`FlowTx`] (start a workflow,
//! schedule or cancel a deadline, write a projection row through the backend) commits together
//! with the checkpoint, or not at all.

use std::any::Any;

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde_json::Value;
use uuid::Uuid;

use crate::deadline::{Deadline, DeadlineKey, RawDeadlineKey, ScheduledDeadline};
use crate::error::FlowError;
use crate::messaging::{Envelope, Outbox, Registry, Violation};
use crate::workflow::{Start, Workflow, WorkflowState};

/// Request to create a workflow instance. Idempotent by `id`.
///
/// Built by [`FlowTx::spawn`]; a backend reads the fields. Non-exhaustive: build one with
/// [`new`](Self::new) (tests of a backend do).
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct SpawnWorkflow {
    /// `Workflow::NAME`.
    pub workflow: &'static str,
    /// Instance id.
    pub id: Uuid,
    /// Initial step name.
    pub step: &'static str,
    /// Initial step state.
    pub state: Value,
    /// When the first step should run.
    pub run_at: DateTime<Utc>,
    /// Correlation id carried into spans, metadata and history.
    pub correlation_id: Option<String>,
    /// Parent instance, for child workflows.
    pub parent_id: Option<Uuid>,
}

impl SpawnWorkflow {
    /// A request to create instance `id` of `workflow` at `step` with `state`, first run at
    /// `run_at`, with no correlation id and no parent.
    pub fn new(
        workflow: &'static str,
        id: Uuid,
        step: &'static str,
        state: Value,
        run_at: DateTime<Utc>,
    ) -> Self {
        Self {
            workflow,
            id,
            step,
            state,
            run_at,
            correlation_id: None,
            parent_id: None,
        }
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
}

/// Request to schedule (or reschedule) a deadline.
///
/// Built by [`Deadlines::schedule`]; a backend reads the fields. Non-exhaustive: build one with
/// [`new`](Self::new).
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ScheduleDeadline {
    /// The key.
    pub key: RawDeadlineKey,
    /// When it is due.
    pub due_at: DateTime<Utc>,
    /// Serialized payload.
    pub payload: Value,
}

impl ScheduleDeadline {
    /// A request to schedule `key` at `due_at` with `payload`.
    pub fn new(key: RawDeadlineKey, due_at: DateTime<Utc>, payload: Value) -> Self {
        Self {
            key,
            due_at,
            payload,
        }
    }
}

/// Backend side of a flow transaction. Implemented by stores, not by applications.
pub trait TxOps: Send + Any {
    /// The worker clock's "now".
    fn now(&self) -> DateTime<Utc>;

    /// Creates a workflow instance. Returns `false` if an instance with this id already exists.
    fn spawn_workflow(&mut self, req: SpawnWorkflow) -> BoxFuture<'_, Result<bool, FlowError>>;

    /// Schedules a deadline, or reschedules it with a new generation if the key exists.
    fn schedule_deadline(
        &mut self,
        req: ScheduleDeadline,
    ) -> BoxFuture<'_, Result<ScheduledDeadline, FlowError>>;

    /// Cancels a pending deadline. Returns `false` if there was nothing pending.
    fn cancel_deadline(&mut self, key: RawDeadlineKey) -> BoxFuture<'_, Result<bool, FlowError>>;

    /// Stage an integration message in this checkpoint transaction, as described by
    /// [`Outbox::stage`]. Stores with no transactional outbox fail the subscription instead of
    /// losing a publication.
    fn stage_message<'a>(
        &'a mut self,
        _registry: &'a dyn Registry,
        _message: &'a Envelope,
    ) -> BoxFuture<'a, Result<(), FlowError>> {
        Box::pin(async {
            Err(FlowError::Invalid(
                "store has no transactional outbox".into(),
            ))
        })
    }

    /// Record an event that `#[outbox(malformed = record)]` skips, in this checkpoint
    /// transaction. Recording the same event again must change nothing. Stores without a place
    /// for it fail the subscription instead of losing the event silently.
    fn record_violation<'a>(
        &'a mut self,
        _violation: &'a Violation<'a>,
    ) -> BoxFuture<'a, Result<(), FlowError>> {
        Box::pin(async {
            Err(FlowError::Invalid(
                "store cannot record malformed events".into(),
            ))
        })
    }

    /// For [`FlowTx::backend`] downcasts.
    fn as_any_mut(&mut self) -> &mut dyn Any;
}

/// Handle given to handlers for work that must commit with the checkpoint.
pub struct FlowTx<'a> {
    ops: &'a mut dyn TxOps,
    /// Set by the worker: the triggering event's correlation id, read under the configured
    /// key. `None` outside the worker, where a start keeps what it was built with.
    event_correlation: Option<Option<String>>,
}

impl Outbox for FlowTx<'_> {
    async fn stage(
        &mut self,
        registry: &impl Registry,
        message: &Envelope,
    ) -> Result<(), FlowError> {
        self.ops.stage_message(registry, message).await
    }
}

impl std::fmt::Debug for FlowTx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlowTx").finish_non_exhaustive()
    }
}

impl<'a> FlowTx<'a> {
    /// Wraps backend operations. Called by stores and the worker.
    pub fn new(ops: &'a mut dyn TxOps) -> Self {
        Self {
            ops,
            event_correlation: None,
        }
    }

    pub(crate) async fn record_violation(
        &mut self,
        violation: &Violation<'_>,
    ) -> Result<(), FlowError> {
        self.ops.record_violation(violation).await
    }

    /// Records the triggering event's correlation id (read under the worker's configured key)
    /// for starts built with [`Start::from_event`].
    pub(crate) fn with_event_correlation(mut self, correlation_id: Option<String>) -> Self {
        self.event_correlation = Some(correlation_id);
        self
    }

    /// The worker clock's "now".
    pub fn now(&self) -> DateTime<Utc> {
        self.ops.now()
    }

    /// Starts workflow `S`. Idempotent by the start's id; returns `false` if it already existed.
    ///
    /// A start built with [`Start::from_event`] (and not [`correlated`](Start::correlated))
    /// takes its correlation id from the triggering event under
    /// [`WorkerConfig::correlation_key`](crate::worker::WorkerConfig::correlation_key).
    pub async fn spawn<S: Workflow>(&mut self, start: Start<S::State>) -> Result<bool, FlowError> {
        let now = self.now();
        let correlation_id = match (&self.event_correlation, start.inherits_correlation()) {
            (Some(inherited), true) => inherited.clone(),
            _ => start.correlation_id,
        };
        let req = SpawnWorkflow {
            workflow: S::NAME,
            id: start.id,
            step: start.state.step(),
            state: start.state.encode()?,
            run_at: start.run_at.unwrap_or(now),
            correlation_id,
            parent_id: start.parent_id,
        };
        self.ops.spawn_workflow(req).await
    }

    /// Deadline operations.
    pub fn deadlines(&mut self) -> Deadlines<'_, 'a> {
        Deadlines { tx: self }
    }

    /// Backend-specific access, e.g. the Postgres transaction for projection rows.
    /// Returns `None` when running on another store.
    pub fn backend<T: 'static>(&mut self) -> Option<&mut T> {
        self.ops.as_any_mut().downcast_mut::<T>()
    }
}

/// Deadline operations inside a [`FlowTx`].
#[derive(Debug)]
pub struct Deadlines<'t, 'a> {
    tx: &'t mut FlowTx<'a>,
}

impl Deadlines<'_, '_> {
    /// Schedules (or reschedules, bumping the generation) the deadline at `key`.
    pub async fn schedule<D: Deadline>(
        self,
        key: DeadlineKey<D>,
        due_at: DateTime<Utc>,
        payload: &D,
    ) -> Result<ScheduledDeadline, FlowError> {
        let req = ScheduleDeadline {
            key: key.raw().clone(),
            due_at,
            payload: serde_json::to_value(payload)?,
        };
        self.tx.ops.schedule_deadline(req).await
    }

    /// Cancels the deadline at `key`. Returns `false` if none was pending.
    pub async fn cancel<D: Deadline>(self, key: DeadlineKey<D>) -> Result<bool, FlowError> {
        self.tx.ops.cancel_deadline(key.raw().clone()).await
    }
}
