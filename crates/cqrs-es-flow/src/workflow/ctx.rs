use std::collections::HashMap;

use chrono::{DateTime, Utc};
use cqrs_es::{Aggregate, AggregateError, CqrsFramework, EventStore};
use uuid::Uuid;

use crate::command::{Command, Handle};
use crate::deadline::COMMAND_ID_KEY;
use crate::idempotency::{Executed, execute_command};
use crate::log::LogEvent;

/// Namespace for deterministic workflow ids and command ids. Frozen.
pub const WORKFLOW_ID_NAMESPACE: Uuid = Uuid::from_u128(0x0c4b_1d7e_52a9_4e3f_b8c6_91fe_2a40_7d15);

/// Context of one step execution.
#[derive(Clone, Debug)]
pub struct StepCtx {
    workflow: &'static str,
    instance_id: Uuid,
    step: String,
    transition: u64,
    attempt: u32,
    now: DateTime<Utc>,
    correlation_id: Option<String>,
    correlation_key: String,
    parent_id: Option<Uuid>,
    root_id: Option<Uuid>,
}

/// The metadata key a correlation id travels under unless
/// [`WorkerConfig::correlation_key`](crate::worker::WorkerConfig::correlation_key) says otherwise.
pub(crate) const DEFAULT_CORRELATION_KEY: &str = "correlation_id";

impl StepCtx {
    /// A context for `instance_id` of workflow `workflow` at `step`. Used by the worker and tests.
    pub fn new(
        workflow: &'static str,
        instance_id: Uuid,
        step: impl Into<String>,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            workflow,
            instance_id,
            step: step.into(),
            transition: 0,
            attempt: 1,
            now,
            correlation_id: None,
            correlation_key: DEFAULT_CORRELATION_KEY.to_owned(),
            parent_id: None,
            root_id: None,
        }
    }

    /// Sets the transition count (number of steps completed so far).
    pub fn with_transition(mut self, transition: u64) -> Self {
        self.transition = transition;
        self
    }

    /// Sets the attempt (1-based).
    pub fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = attempt;
        self
    }

    /// Sets the correlation id.
    pub fn with_correlation_id(mut self, correlation_id: Option<String>) -> Self {
        self.correlation_id = correlation_id;
        self
    }

    /// Sets the metadata key the correlation id is stamped under on the step's commands
    /// (default `"correlation_id"`). The worker sets it from
    /// [`WorkerConfig::correlation_key`](crate::worker::WorkerConfig::correlation_key).
    pub fn with_correlation_key(mut self, correlation_key: impl Into<String>) -> Self {
        self.correlation_key = correlation_key.into();
        self
    }

    /// Sets parent and root instance ids.
    pub fn with_lineage(mut self, parent_id: Option<Uuid>, root_id: Option<Uuid>) -> Self {
        self.parent_id = parent_id;
        self.root_id = root_id;
        self
    }

    /// Workflow name.
    pub fn workflow(&self) -> &'static str {
        self.workflow
    }

    /// Instance id.
    pub fn instance_id(&self) -> Uuid {
        self.instance_id
    }

    /// Current step name.
    pub fn step(&self) -> &str {
        &self.step
    }

    /// Steps completed before this one.
    pub fn transition(&self) -> u64 {
        self.transition
    }

    /// Attempt of this step, 1-based.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// The worker clock's "now" when the step started.
    pub fn now(&self) -> DateTime<Utc> {
        self.now
    }

    /// Correlation id.
    pub fn correlation_id(&self) -> Option<&str> {
        self.correlation_id.as_deref()
    }

    /// Parent instance.
    pub fn parent_id(&self) -> Option<Uuid> {
        self.parent_id
    }

    /// Root instance.
    pub fn root_id(&self) -> Option<Uuid> {
        self.root_id
    }

    /// Deterministic id for the command(s) this step sends: a uuid v5 of the instance and its
    /// transition count. Stable across retries of the same step (and an operator retry), different
    /// for the next step, including one an operator advanced or restarted to.
    pub fn command_id(&self) -> Uuid {
        self.command_id_for(0)
    }

    /// Like [`command_id`](Self::command_id) for the `n`-th command of a step sending several.
    pub fn command_id_for(&self, n: u32) -> Uuid {
        Self::transition_command_id(self.instance_id, self.transition, n)
    }

    /// Reconstruct the same command identity inside a fenced decision transaction.
    pub fn transition_command_id(instance: Uuid, transition: u64, n: u32) -> Uuid {
        let mut name = Vec::with_capacity(28);
        name.extend_from_slice(instance.as_bytes());
        name.extend_from_slice(&transition.to_be_bytes());
        name.extend_from_slice(&n.to_be_bytes());
        Uuid::new_v5(&WORKFLOW_ID_NAMESPACE, &name)
    }

    /// Metadata to pass to `CqrsFramework::execute_with_metadata` for the step's first command.
    pub fn command_metadata(&self) -> HashMap<String, String> {
        self.command_metadata_for(0)
    }

    /// Like [`command_metadata`](Self::command_metadata) for the `n`-th command of a step
    /// sending several (see [`command_id_for`](Self::command_id_for)).
    pub fn command_metadata_for(&self, n: u32) -> HashMap<String, String> {
        let mut m = self.system_metadata_for(n);
        if let Some(c) = &self.correlation_id {
            m.insert(self.correlation_key.clone(), c.clone());
        }
        m
    }

    fn system_metadata_for(&self, n: u32) -> HashMap<String, String> {
        HashMap::from([
            (
                COMMAND_ID_KEY.to_owned(),
                self.command_id_for(n).to_string(),
            ),
            ("flow.saga".to_owned(), self.workflow.to_owned()),
            ("flow.instance_id".to_owned(), self.instance_id.to_string()),
            ("flow.step".to_owned(), self.step.clone()),
        ])
    }

    /// Executes the step's first command on `aggregate_id`, stamped with
    /// [`command_metadata`](Self::command_metadata). A retry of the same step is recognised by
    /// the receiving event store and reported as [`Executed::Duplicate`], so the effect happens
    /// once — and so is an [`AlreadyDone`](crate::AlreadyDone) rejection, the aggregate's own
    /// "the effect already happened" (see [`crate::idempotency`]). Map the error with
    /// [`StepError::from_aggregate`](crate::StepError::from_aggregate).
    pub async fn execute<A, ES>(
        &self,
        cqrs: &CqrsFramework<A, ES>,
        aggregate_id: &str,
        command: A::Command,
    ) -> Result<Executed, AggregateError<A::Error>>
    where
        A: Aggregate,
        A::Error: 'static,
        ES: EventStore<A>,
    {
        self.execute_for(0, cqrs, aggregate_id, command).await
    }

    /// Like [`execute`](Self::execute) for the `n`-th command of a step sending several: each
    /// `n` has its own command id, so two commands to the same aggregate do not shadow each
    /// other.
    pub async fn execute_for<A, ES>(
        &self,
        n: u32,
        cqrs: &CqrsFramework<A, ES>,
        aggregate_id: &str,
        command: A::Command,
    ) -> Result<Executed, AggregateError<A::Error>>
    where
        A: Aggregate,
        A::Error: 'static,
        ES: EventStore<A>,
    {
        execute_command(cqrs, aggregate_id, command, self.command_metadata_for(n)).await
    }

    /// Sends the step's first command through `handle`, routed by [`Command::aggregate_id`] and
    /// stamped exactly like [`execute`](Self::execute): the metadata is
    /// [`command_metadata`](Self::command_metadata) (plus the handle's hook keys that do not
    /// collide), so moving a step from `execute` to `send` changes no command id. A retry of the
    /// step is reported as [`Executed::Duplicate`].
    ///
    /// The error converts into [`StepError`](crate::StepError) with `?`, as
    /// [`StepError::from_aggregate`](crate::StepError::from_aggregate) always did: a domain
    /// rejection ([`AggregateError::UserError`]) becomes `StepError::Fatal` and fails the
    /// workflow instance, while a conflict or an outage is transient. Two kinds of rejection do
    /// not get that far: a duplicate commit (the ledger) and an
    /// [`AlreadyDone`](crate::AlreadyDone) rejection (the aggregate saying the effect already
    /// happened) both come back as [`Executed::Duplicate`], so a replayed step — including a
    /// strict aggregate that refuses the repeat — proceeds instead of failing. A rejection
    /// without the marker still fails the instance.
    pub async fn send<C: Command>(
        &self,
        handle: &Handle<C::Aggregate>,
        command: C,
    ) -> Result<Executed, AggregateError<<C::Aggregate as Aggregate>::Error>>
    where
        <C::Aggregate as Aggregate>::Error: 'static,
    {
        self.nth(0).send(handle, command).await
    }

    /// Like [`send`](Self::send) for a plain command: `aggregate_id` is given explicitly. The
    /// same error mapping applies.
    pub async fn send_to<A: Aggregate + 'static>(
        &self,
        handle: &Handle<A>,
        aggregate_id: &str,
        command: A::Command,
    ) -> Result<Executed, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        self.nth(0).send_to(handle, aggregate_id, command).await
    }

    /// Like [`send`](Self::send), with per-send application metadata.
    ///
    /// Precedence is handle hook, stored correlation ID, `extra`, then flow's system keys.
    /// Reserved `flow.` application keys are removed with a warning per key. The stored
    /// correlation ID comes from the workflow start (explicitly or inherited); a waking
    /// event's correlation ID is only a tracing fallback and is not propagated here. No other
    /// waking-event metadata is copied. The configured correlation key defaults to
    /// `correlation_id`.
    pub async fn send_with_metadata<C: Command>(
        &self,
        handle: &Handle<C::Aggregate>,
        command: C,
        extra: HashMap<String, String>,
    ) -> Result<Executed, AggregateError<<C::Aggregate as Aggregate>::Error>>
    where
        <C::Aggregate as Aggregate>::Error: 'static,
    {
        self.nth(0).send_with_metadata(handle, command, extra).await
    }

    /// Like [`send_with_metadata`](Self::send_with_metadata), with an explicit aggregate ID.
    pub async fn send_to_with_metadata<A: Aggregate + 'static>(
        &self,
        handle: &Handle<A>,
        aggregate_id: &str,
        command: A::Command,
        extra: HashMap<String, String>,
    ) -> Result<Executed, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        self.nth(0)
            .send_to_with_metadata(handle, aggregate_id, command, extra)
            .await
    }

    /// The `n`-th command of a step that sends several (see
    /// [`command_id_for`](Self::command_id_for)): `ctx.nth(1).send(&handle, command)`.
    pub fn nth(&self, n: u32) -> NthCommand<'_> {
        NthCommand { ctx: self, n }
    }

    /// Deterministic instance id for a workflow started by `event` (see [`Start::from_event`]).
    ///
    /// [`Start::from_event`]: super::Start::from_event
    pub fn instance_id_for(workflow: &str, event: &LogEvent) -> Uuid {
        let name = [
            workflow,
            &event.aggregate_type,
            &event.aggregate_id,
            &event.sequence.to_string(),
        ]
        .join("\u{1f}");
        Uuid::new_v5(&WORKFLOW_ID_NAMESPACE, name.as_bytes())
    }
}

/// `ctx.nth(n)`: the `send` methods of [`StepCtx`] for the `n`-th command of a step, which has
/// its own command id so that two commands to one aggregate do not shadow each other.
#[derive(Clone, Copy, Debug)]
pub struct NthCommand<'a> {
    ctx: &'a StepCtx,
    n: u32,
}

impl NthCommand<'_> {
    /// [`StepCtx::send`] with command id `n`.
    pub async fn send<C: Command>(
        self,
        handle: &Handle<C::Aggregate>,
        command: C,
    ) -> Result<Executed, AggregateError<<C::Aggregate as Aggregate>::Error>>
    where
        <C::Aggregate as Aggregate>::Error: 'static,
    {
        let id = command.aggregate_id();
        self.send_to(handle, &id, command).await
    }

    /// [`StepCtx::send_with_metadata`] with command id `n`.
    pub async fn send_with_metadata<C: Command>(
        self,
        handle: &Handle<C::Aggregate>,
        command: C,
        extra: HashMap<String, String>,
    ) -> Result<Executed, AggregateError<<C::Aggregate as Aggregate>::Error>>
    where
        <C::Aggregate as Aggregate>::Error: 'static,
    {
        let id = command.aggregate_id();
        self.send_to_with_metadata(handle, &id, command, extra)
            .await
    }

    /// [`StepCtx::send_to_with_metadata`] with command id `n`.
    pub async fn send_to_with_metadata<A: Aggregate + 'static>(
        self,
        handle: &Handle<A>,
        aggregate_id: &str,
        command: A::Command,
        extra: HashMap<String, String>,
    ) -> Result<Executed, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        let mut application = HashMap::new();
        if let Some(correlation) = &self.ctx.correlation_id {
            application.insert(self.ctx.correlation_key.clone(), correlation.clone());
        }
        application.extend(extra);
        let flow = self.ctx.system_metadata_for(self.n);
        handle
            .send_stamped(aggregate_id, command, application, flow)
            .await
    }

    /// [`StepCtx::send_to`] with command id `n`.
    pub async fn send_to<A: Aggregate + 'static>(
        self,
        handle: &Handle<A>,
        aggregate_id: &str,
        command: A::Command,
    ) -> Result<Executed, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        handle
            .send_stamped(
                aggregate_id,
                command,
                HashMap::new(),
                self.ctx.command_metadata_for(self.n),
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_ids_are_stable_per_transition() {
        let id = Uuid::new_v4();
        let a = StepCtx::new("s", id, "A", Utc::now()).with_transition(3);
        let b = StepCtx::new("s", id, "A", Utc::now())
            .with_transition(3)
            .with_attempt(4);
        let c = StepCtx::new("s", id, "B", Utc::now()).with_transition(4);
        assert_eq!(a.command_id(), b.command_id());
        assert_ne!(a.command_id(), c.command_id());
        assert_ne!(a.command_id(), a.command_id_for(1));
    }

    #[test]
    fn the_correlation_id_is_stamped_under_the_configured_key() {
        let ctx = StepCtx::new("s", Uuid::new_v4(), "A", Utc::now())
            .with_correlation_id(Some("c-1".to_owned()));
        assert_eq!(
            ctx.command_metadata()
                .get("correlation_id")
                .map(String::as_str),
            Some("c-1")
        );
        let keyed = ctx.with_correlation_key("trace_id");
        let m = keyed.command_metadata_for(2);
        assert_eq!(m.get("trace_id").map(String::as_str), Some("c-1"));
        assert!(!m.contains_key("correlation_id"));
    }
}
