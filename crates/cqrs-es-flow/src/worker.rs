//! The worker: runs every subscription and one due queue for workflow steps, wait expiries and
//! deadline deliveries.
//!
//! Leases, backoff, jitter, step timeouts, panic isolation and the concurrency limit are
//! implemented here once, over the [`FlowStore`] SPI, so every backend behaves the same.

mod exec;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es::Aggregate;
use cqrs_es::persist::EventUpcaster;
use futures::future::BoxFuture;
use uuid::Uuid;

use crate::clock::{Clock, SystemClock};
use crate::deadline::{DeadlineOwner, Elapsed, Outcome};
use crate::error::{DeliveryError, FlowError, StepError};
use crate::event_handler::{DynEventHandler, EventHandler, Typed, TypedEventHandler};
use crate::retry::RetryPolicy;
use crate::store::{
    DeadlineRecord, DueRoutes, FlowStore, NextRun, Operation, OperationOutcome, OperatorAction,
    StepRecord,
};
use crate::workflow::{
    Next, StarterEventHandler, StepCtx, Transition, Wake, Workflow, WorkflowGraph, WorkflowStarter,
    WorkflowState,
};

/// Subscription name of the built-in wait matcher.
pub const WAITS_SUBSCRIPTION: &str = "flow.waits";

/// Metric names emitted through the `metrics` facade.
pub mod metric {
    /// Counter: events handled, labels `subscription`.
    pub const EVENTS_HANDLED: &str = "flow_events_handled_total";
    /// Counter: handler failures, labels `subscription`.
    pub const HANDLER_FAILURES: &str = "flow_react_failures_total";
    /// Counter: failures not recorded because the checkpoint had moved on, labels
    /// `subscription`.
    pub const SUBSCRIPTION_STALE_FAILURES: &str = "flow_subscription_stale_failures_total";
    /// Gauge: 1 when a subscription is parked, labels `subscription`.
    pub const SUBSCRIPTION_PARKED: &str = "flow_subscription_parked";
    /// Gauge: full batch size or zero on a short/idle read. A backlog hint, not a row count.
    pub const SUBSCRIPTION_LAG: &str = "flow_subscription_lag";
    /// Gauge: handler calls in progress, by `subscription`.
    pub const HANDLER_ACTIVE: &str = "flow_handler_active";
    /// Histogram: per-event handler seconds including failed calls, by `subscription`.
    pub const HANDLER_DURATION: &str = "flow_handler_duration_seconds";
    /// Counts stored workflow step results by `saga`, `step`, and `outcome` (advanced|completed|failed|retry).
    pub const STEPS: &str = "flow_saga_steps_total";
    /// Records workflow step duration in seconds by `saga` and `step`.
    pub const STEP_DURATION: &str = "flow_saga_step_duration_seconds";
    /// Counter: deadline deliveries, labels `kind`, `outcome`
    /// (applied|stale|rescheduled|retry|failed).
    pub const DELIVERIES: &str = "flow_deadline_deliveries_total";
    /// Records lateness in seconds by `queue` (`saga` or `deadline`).
    pub const DUE_LATENESS: &str = "flow_due_lateness_seconds";
    /// Records the duration in seconds of [`Consistency::wait`](crate::consistency::Consistency::wait)
    /// by `outcome` (ok|timeout|parked|unknown|no_sources|error).
    pub const CONSISTENCY_WAIT: &str = "flow_consistency_wait_seconds";
}

/// Worker tuning.
///
/// Non-exhaustive: start from [`WorkerConfig::default`] and change fields with the `with_*`
/// setters, so a field added in a later release does not break your code. The fields stay
/// public for reading.
///
/// ```
/// use std::time::Duration;
/// use cqrs_es_flow::WorkerConfig;
///
/// let config = WorkerConfig::default()
///     .with_handler_timeout(Duration::from_secs(10))
///     .with_concurrency(4);
/// assert_eq!(config.concurrency, 4);
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct WorkerConfig {
    /// Events read per subscription transaction.
    pub subscription_batch: usize,
    /// Retry policy for failing handler events before the subscription parks.
    pub subscription_retry: RetryPolicy,
    /// Hard limit for one handler call (one event). On expiry the handler future is dropped, the
    /// backend is asked to stop whatever statement it left running, the checkpoint transaction
    /// rolls back (releasing its locks and xmin horizon on Postgres), the events before the
    /// slow one are committed in a transaction of their own, and a failed attempt
    /// (`handler timed out after ...`) is recorded against the slow event under
    /// `subscription_retry`, so the subscription backs off and eventually parks. A handler that
    /// errors or panics is charged the same way. On Postgres the same limit plus a margin of
    /// 5 s also bounds each of the handler's statements (`statement_timeout`) and each idle
    /// gap in the transaction (`idle_in_transaction_session_timeout`) on the server.
    ///
    /// This is a limit per event; how long a whole batch may take is
    /// [`batch_budget`](Self::batch_budget). A handler needing longer than the limit should hand
    /// the work to a workflow. Must be non-zero. Default: 30 s.
    pub handler_timeout: Duration,
    /// Soft time budget of one subscription batch (one checkpoint transaction). Once the handler
    /// calls of a batch have taken this long, the worker stops between two events, commits what
    /// it handled and starts the next batch right away. That is progress, not a failure: nothing
    /// is recorded against the subscription, however slow its events are, as long as each one
    /// stays within [`handler_timeout`](Self::handler_timeout). A batch always handles at least
    /// one event. The budget bounds how long a healthy batch holds the checkpoint lock and the
    /// xmin horizon; a transaction can run up to one `handler_timeout` past it. `Duration::ZERO`
    /// means one event per transaction. Default: 5 s.
    pub batch_budget: Duration,
    /// Due items claimed per poll.
    pub due_batch: usize,
    /// Due items executed concurrently.
    pub concurrency: usize,
    /// Lease on a claimed item. Must exceed `step_timeout`.
    pub lease: Duration,
    /// A step or delivery running longer is cancelled and retried. Default: half the lease.
    pub step_timeout: Duration,
    /// Poll fallback when no notification arrives.
    pub poll_interval: Duration,
    /// The metadata key the worker reads for the optional `correlation_id` field of its spans:
    /// the triggering event's metadata on `flow.react` (and on `flow.step`, when the instance has
    /// no stored correlation id) and the deadline payload's top-level object on `flow.deadline`.
    /// Only the value under this one key is recorded, and only when it is a string; payloads and
    /// other metadata are never logged.
    ///
    /// The same key carries the correlation id through workflows: a start built with
    /// [`Start::from_event`](crate::workflow::Start::from_event) and spawned by the worker stores
    /// the triggering event's value under this key, and [`StepCtx`] stamps the
    /// stored id onto the step's commands under this key, so the events they produce carry it
    /// for the next hop. [`Start::correlated`](crate::workflow::Start::correlated) sets the stored
    /// id explicitly. Default: `"correlation_id"`.
    pub correlation_key: String,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            subscription_batch: 100,
            subscription_retry: RetryPolicy::default(),
            handler_timeout: Duration::from_secs(30),
            batch_budget: Duration::from_secs(5),
            due_batch: 16,
            concurrency: 16,
            lease: Duration::from_secs(300),
            step_timeout: Duration::from_secs(150),
            poll_interval: Duration::from_millis(500),
            correlation_key: crate::workflow::DEFAULT_CORRELATION_KEY.to_owned(),
        }
    }
}

impl WorkerConfig {
    /// Sets [`subscription_batch`](Self::subscription_batch).
    pub fn with_subscription_batch(mut self, subscription_batch: usize) -> Self {
        self.subscription_batch = subscription_batch;
        self
    }

    /// Sets [`subscription_retry`](Self::subscription_retry).
    pub fn with_subscription_retry(mut self, subscription_retry: RetryPolicy) -> Self {
        self.subscription_retry = subscription_retry;
        self
    }

    /// Sets [`handler_timeout`](Self::handler_timeout).
    pub fn with_handler_timeout(mut self, handler_timeout: Duration) -> Self {
        self.handler_timeout = handler_timeout;
        self
    }

    /// Sets [`batch_budget`](Self::batch_budget).
    pub fn with_batch_budget(mut self, batch_budget: Duration) -> Self {
        self.batch_budget = batch_budget;
        self
    }

    /// Sets [`due_batch`](Self::due_batch).
    pub fn with_due_batch(mut self, due_batch: usize) -> Self {
        self.due_batch = due_batch;
        self
    }

    /// Sets [`concurrency`](Self::concurrency).
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Sets [`lease`](Self::lease).
    pub fn with_lease(mut self, lease: Duration) -> Self {
        self.lease = lease;
        self
    }

    /// Sets [`step_timeout`](Self::step_timeout).
    pub fn with_step_timeout(mut self, step_timeout: Duration) -> Self {
        self.step_timeout = step_timeout;
        self
    }

    /// Sets [`poll_interval`](Self::poll_interval).
    pub fn with_poll_interval(mut self, poll_interval: Duration) -> Self {
        self.poll_interval = poll_interval;
        self
    }

    /// Sets [`correlation_key`](Self::correlation_key).
    pub fn with_correlation_key(mut self, correlation_key: impl Into<String>) -> Self {
        self.correlation_key = correlation_key.into();
        self
    }
}

/// What one [`Worker::run_once`] pass did.
///
/// Non-exhaustive: read the fields; a later release may add counters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct TickReport {
    /// Log events handled, over all subscriptions.
    pub events_handled: usize,
    /// Workflow steps run.
    pub steps_run: usize,
    /// Deadline deliveries made.
    pub deliveries: usize,
    /// Subscriptions that parked during this pass.
    pub parked: Vec<String>,
}

/// Object-safe workflow, as registered in the worker.
pub trait DynWorkflow: Send + Sync + 'static {
    /// `Workflow::NAME`.
    fn name(&self) -> &'static str;
    /// Retry policy.
    fn retry(&self) -> RetryPolicy;
    /// Transition graph.
    fn graph(&self) -> Option<&'static WorkflowGraph>;
    /// Decodes the stored state, runs the step and encodes the result.
    fn run_step<'a>(
        &'a self,
        ctx: &'a StepCtx,
        step: &'a str,
        state: serde_json::Value,
        wake: Wake,
    ) -> BoxFuture<'a, Result<StepRecord, StepError>>;
}

struct WorkflowHandle<S>(S);

impl<S: Workflow> DynWorkflow for WorkflowHandle<S> {
    fn name(&self) -> &'static str {
        S::NAME
    }

    fn retry(&self) -> RetryPolicy {
        self.0.retry()
    }

    fn graph(&self) -> Option<&'static WorkflowGraph> {
        S::graph()
    }

    fn run_step<'a>(
        &'a self,
        ctx: &'a StepCtx,
        step: &'a str,
        state: serde_json::Value,
        wake: Wake,
    ) -> BoxFuture<'a, Result<StepRecord, StepError>> {
        Box::pin(async move {
            let state = S::State::decode(step, state).map_err(StepError::fatal)?;
            let next = self.0.step(ctx, state, wake).await?;
            next_to_record(next, ctx.now()).map_err(StepError::fatal)
        })
    }
}

/// Converts a step decision into what the store records.
pub fn next_to_record<T: WorkflowState>(
    next: Next<T>,
    now: DateTime<Utc>,
) -> Result<StepRecord, serde_json::Error> {
    let advanced = |state: T, next: NextRun| -> Result<StepRecord, serde_json::Error> {
        Ok(StepRecord::Advanced {
            step: state.step().to_owned(),
            compensating: state.is_compensating(),
            state: state.encode()?,
            next,
        })
    };
    match next.into_transition() {
        Transition::Go(s) => advanced(s, NextRun::Now),
        Transition::Sleep {
            state,
            delay,
            wake_on,
        } => {
            let at = chrono::Duration::from_std(delay)
                .ok()
                .and_then(|d| now.checked_add_signed(d));
            let at = at.unwrap_or(DateTime::<Utc>::MAX_UTC);
            let hint = wake_on.or_else(|| state.wake_on());
            advanced(state, NextRun::at_hinted(at, hint))
        }
        Transition::Until { state, at, wake_on } => {
            let hint = wake_on.or_else(|| state.wake_on());
            advanced(state, NextRun::at_hinted(at, hint))
        }
        Transition::Await { state, on, until } => advanced(state, NextRun::Wait { on, until }),
        Transition::Remote {
            state,
            command,
            check_at,
        } => advanced(state, NextRun::Remote { command, check_at }),
        Transition::Done => Ok(StepRecord::Completed),
        Transition::Fail(error) => Ok(StepRecord::Failed { error }),
    }
}

/// Object-safe deadline owner, as registered in the worker.
pub trait DynOwner: Send + Sync + 'static {
    /// `Deadline::KIND`.
    fn kind(&self) -> &'static str;
    /// Retry policy.
    fn retry(&self) -> RetryPolicy;
    /// Decodes the payload and delivers.
    fn deliver<'a>(
        &'a self,
        record: &'a DeadlineRecord,
        now: DateTime<Utc>,
        attempt: u32,
    ) -> BoxFuture<'a, Result<Outcome, DeliveryError>>;
}

struct OwnerHandle<O>(O);

impl<O: DeadlineOwner> DynOwner for OwnerHandle<O> {
    fn kind(&self) -> &'static str {
        <O::Deadline as crate::deadline::Deadline>::KIND
    }

    fn retry(&self) -> RetryPolicy {
        self.0.retry()
    }

    fn deliver<'a>(
        &'a self,
        record: &'a DeadlineRecord,
        now: DateTime<Utc>,
        attempt: u32,
    ) -> BoxFuture<'a, Result<Outcome, DeliveryError>> {
        Box::pin(async move {
            let payload = serde_json::from_value(record.payload.clone())
                .map_err(|e| DeliveryError::Fatal(format!("undecodable payload: {e}")))?;
            let elapsed = Elapsed {
                id: record.id,
                key: record.key.clone(),
                generation: record.generation,
                round: record.round,
                due_at: record.due_at,
                now,
                attempt,
                payload,
            };
            self.0.elapsed(elapsed).await
        })
    }
}

/// A live loop owned by [`Worker::run`]. Subscription names are registered names,
/// including [`WAITS_SUBSCRIPTION`] for the built-in wait matcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TickLoop {
    /// A named subscription loop.
    Subscription(&'static str),
    /// The shared due-queue loop.
    DueQueue,
}

/// The result of one live worker loop pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TickOutcome {
    /// A subscription advanced or the due queue claimed at least one item.
    Progress,
    /// A subscription or due queue found no work.
    Idle,
    /// The subscription is parked, is in retry backoff, or could not acquire its
    /// checkpoint lock. This can occur while the loop is healthy.
    Blocked,
    /// This subscription pass recorded a handler, filter, wait-matcher, or event
    /// ordering failure and may have parked the subscription. Later passes during
    /// parking or retry backoff report [`Self::Blocked`].
    Failed,
    /// The pass returned a store or other processing error.
    Error,
    /// All due-queue slots were occupied; no store claim was attempted.
    Saturated,
}

/// Builds a [`Worker`].
pub struct WorkerBuilder {
    store: Arc<dyn FlowStore>,
    clock: Arc<dyn Clock>,
    upcasters: Arc<Vec<Box<dyn EventUpcaster>>>,
    handlers: Vec<Arc<dyn DynEventHandler>>,
    workflows: HashMap<&'static str, Arc<dyn DynWorkflow>>,
    owners: HashMap<&'static str, Arc<dyn DynOwner>>,
    config: WorkerConfig,
    errors: Vec<String>,
    on_tick: Option<Box<dyn Fn(TickLoop, TickOutcome) + Send + Sync>>,
}

impl WorkerBuilder {
    /// Uses `clock` instead of the system clock.
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Upcasters applied before decoding (typed handlers and awaited events).
    pub fn upcasters(mut self, upcasters: Vec<Box<dyn EventUpcaster>>) -> Self {
        self.upcasters = Arc::new(upcasters);
        self
    }

    /// Tuning.
    pub fn config(mut self, config: WorkerConfig) -> Self {
        self.config = config;
        self
    }

    /// Observes completed passes of the live loops started by [`Worker::run`].
    ///
    /// Called synchronously on the loop task after each subscription batch or due-queue
    /// claim, including full and empty batches. A saturated due queue emits
    /// [`TickOutcome::Saturated`] without attempting a claim. Due-queue progress reports
    /// that items were claimed. Those items run independently and may still be in flight.
    /// Callers choose a health policy based on the loop and its outcome. No tick is emitted
    /// while a store operation or subscription handler awaits, or after cancellation is
    /// observed.
    ///
    /// The callback must be inexpensive and non-blocking. It may run concurrently on
    /// different loop tasks. A panic cancels the worker. [`Worker::run`] drains in-flight
    /// due items before returning the error. [`Worker::run_once`]
    /// does not invoke this hook. Calling `on_tick` again replaces the previous callback.
    pub fn on_tick(
        mut self,
        callback: impl Fn(TickLoop, TickOutcome) + Send + Sync + 'static,
    ) -> Self {
        self.on_tick = Some(Box::new(callback));
        self
    }

    /// Registers an event handler under its named subscription.
    pub fn event_handler<R: EventHandler>(mut self, handler: R) -> Self {
        if R::NAME.starts_with("flow.") {
            self.errors.push(format!(
                "subscription name `{}` uses the reserved `flow.` prefix",
                R::NAME
            ));
        }
        self.handlers.push(Arc::new(handler));
        self
    }

    /// Registers a handler over aggregate `A`'s decoded events.
    pub fn typed_event_handler<A, R>(self, handler: R) -> Self
    where
        A: Aggregate + 'static,
        R: TypedEventHandler<A>,
    {
        let typed = Typed::<A, R>::new(handler, Arc::clone(&self.upcasters));
        self.event_handler(typed)
    }

    /// Registers a workflow.
    pub fn workflow<S: Workflow>(mut self, workflow: S) -> Self {
        if self
            .workflows
            .insert(S::NAME, Arc::new(WorkflowHandle(workflow)))
            .is_some()
        {
            self.errors
                .push(format!("workflow `{}` registered twice", S::NAME));
        }
        self
    }

    /// Registers a workflow starter (its own subscription).
    pub fn starter<T: WorkflowStarter>(self, starter: T) -> Self {
        self.event_handler(StarterEventHandler(starter))
    }

    /// Registers a deadline owner.
    pub fn deadline_owner<O: DeadlineOwner>(mut self, owner: O) -> Self {
        let handle = OwnerHandle(owner);
        let kind = handle.kind();
        if self.owners.insert(kind, Arc::new(handle)).is_some() {
            self.errors
                .push(format!("deadline kind `{kind}` has two owners"));
        }
        self
    }

    /// Validates and builds.
    pub fn build(self) -> Result<Worker, FlowError> {
        let mut errors = self.errors;
        let mut names = std::collections::HashSet::new();
        for r in &self.handlers {
            if r.projection_routing()
                .is_some_and(|routing| !(1..=1024).contains(&routing.count))
            {
                errors.push(format!(
                    "subscription `{}` has invalid partition count",
                    r.name()
                ));
            }
            if !names.insert(r.name()) {
                errors.push(format!("subscription `{}` registered twice", r.name()));
            }
        }
        if self.config.step_timeout >= self.config.lease {
            errors.push("step_timeout must be shorter than lease".to_owned());
        }
        if self.config.handler_timeout.is_zero() {
            errors.push("handler_timeout must be non-zero".to_owned());
        }
        if !errors.is_empty() {
            return Err(FlowError::Invalid(errors.join("; ")));
        }
        // Claim only what this worker can run (see `DueRoutes`).
        let routes = DueRoutes::only(self.workflows.keys().copied(), self.owners.keys().copied());
        Ok(Worker {
            inner: Arc::new(Inner {
                routes,
                store: self.store,
                clock: self.clock,
                upcasters: self.upcasters,
                handlers: self.handlers,
                workflows: self.workflows,
                owners: self.owners,
                config: self.config,
                on_tick: self.on_tick,
                due_notify: tokio::sync::Notify::new(),
            }),
        })
    }
}

/// The running engine. Cheap to clone.
#[derive(Clone)]
pub struct Worker {
    inner: Arc<Inner>,
}

struct Inner {
    /// The workflow names and deadline kinds registered here: `claim_due` takes only these.
    routes: DueRoutes,
    store: Arc<dyn FlowStore>,
    clock: Arc<dyn Clock>,
    upcasters: Arc<Vec<Box<dyn EventUpcaster>>>,
    handlers: Vec<Arc<dyn DynEventHandler>>,
    workflows: HashMap<&'static str, Arc<dyn DynWorkflow>>,
    owners: HashMap<&'static str, Arc<dyn DynOwner>>,
    config: WorkerConfig,
    on_tick: Option<Box<dyn Fn(TickLoop, TickOutcome) + Send + Sync>>,
    /// Wakes the due-queue loop of `run` early (new workflows, finished items).
    due_notify: tokio::sync::Notify,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field(
                "handlers",
                &self
                    .inner
                    .handlers
                    .iter()
                    .map(|r| r.name())
                    .collect::<Vec<_>>(),
            )
            .field(
                "workflows",
                &self.inner.workflows.keys().collect::<Vec<_>>(),
            )
            .field(
                "deadline_kinds",
                &self.inner.owners.keys().collect::<Vec<_>>(),
            )
            .field("config", &self.inner.config)
            .finish()
    }
}

impl Worker {
    /// Starts building a worker over `store`.
    pub fn builder(store: impl FlowStore) -> WorkerBuilder {
        Self::builder_arc(Arc::new(store))
    }

    /// Starts building a worker over a shared store.
    pub fn builder_arc(store: Arc<dyn FlowStore>) -> WorkerBuilder {
        WorkerBuilder {
            store,
            clock: Arc::new(SystemClock),
            upcasters: Arc::new(Vec::new()),
            handlers: Vec::new(),
            workflows: HashMap::new(),
            owners: HashMap::new(),
            config: WorkerConfig::default(),
            errors: Vec::new(),
            on_tick: None,
        }
    }

    /// Operator actions.
    pub fn control(&self) -> Control<'_> {
        Control { rt: self }
    }

    /// The store.
    pub fn store(&self) -> &Arc<dyn FlowStore> {
        &self.inner.store
    }
}

/// Operator actions, validated against workflow graphs. Every action is idempotent by
/// `operation_id` and recorded in history. Reusing an id for another instance or another kind of
/// action is refused with [`FlowError::Invalid`].
#[derive(Debug)]
pub struct Control<'a> {
    rt: &'a Worker,
}

impl Control<'_> {
    /// Runs the current step again now.
    pub async fn retry(
        &self,
        instance_id: Uuid,
        operation_id: Uuid,
        actor: Option<String>,
    ) -> Result<OperationOutcome, FlowError> {
        self.apply(instance_id, operation_id, actor, Operation::Retry)
            .await
    }

    /// Moves an instance to `step` with `state`, woken with `Continued`. Rejected if the workflow's
    /// graph does not contain the step, or if the step awaits events (it would receive a wake
    /// it cannot handle): advance to the step that arms the wait instead.
    pub async fn advance(
        &self,
        instance_id: Uuid,
        operation_id: Uuid,
        actor: Option<String>,
        step: &str,
        state: serde_json::Value,
    ) -> Result<OperationOutcome, FlowError> {
        let record = self
            .rt
            .inner
            .store
            .instance(instance_id)
            .await?
            .ok_or_else(|| FlowError::NotFound(instance_id.to_string()))?;
        let workflow = self
            .rt
            .inner
            .workflows
            .get(record.meta.workflow.as_str())
            .ok_or_else(|| {
                FlowError::Invalid(format!("unknown workflow `{}`", record.meta.workflow))
            })?;
        if let Some(graph) = workflow.graph() {
            let Some(node) = graph.step(step) else {
                return Err(FlowError::Invalid(format!(
                    "workflow `{}` has no step `{step}`",
                    workflow.name()
                )));
            };
            if !node.awaits.is_empty() {
                return Err(FlowError::Invalid(format!(
                    "step `{step}` of workflow `{}` awaits events; advance to the step that arms \
                     the wait instead",
                    workflow.name()
                )));
            }
        }
        let operation = Operation::Advance {
            step: step.to_owned(),
            state,
        };
        self.apply(instance_id, operation_id, actor, operation)
            .await
    }

    /// Terminates an instance (status `cancelled`).
    pub async fn terminate(
        &self,
        instance_id: Uuid,
        operation_id: Uuid,
        actor: Option<String>,
        reason: impl Into<String>,
    ) -> Result<OperationOutcome, FlowError> {
        let operation = Operation::Terminate {
            reason: reason.into(),
        };
        self.apply(instance_id, operation_id, actor, operation)
            .await
    }

    /// Restarts an instance from its initial state.
    pub async fn restart(
        &self,
        instance_id: Uuid,
        operation_id: Uuid,
        actor: Option<String>,
    ) -> Result<OperationOutcome, FlowError> {
        self.apply(instance_id, operation_id, actor, Operation::Restart)
            .await
    }

    /// Unparks a subscription.
    pub async fn resume_subscription(&self, name: &str) -> Result<(), FlowError> {
        self.rt.inner.store.resume_subscription(name).await?;
        metrics::gauge!(metric::SUBSCRIPTION_PARKED, "subscription" => name.to_owned()).set(0.0);
        Ok(())
    }

    async fn apply(
        &self,
        instance_id: Uuid,
        operation_id: Uuid,
        actor: Option<String>,
        operation: Operation,
    ) -> Result<OperationOutcome, FlowError> {
        let action = OperatorAction {
            instance_id,
            operation_id,
            actor,
            operation,
        };
        self.rt
            .inner
            .store
            .operate(action, self.rt.inner.clock.now())
            .await
    }
}
