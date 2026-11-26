//! Helpers shared by the checks. Everything goes through the SPI and the [`Harness`].

use std::collections::HashMap;
use std::future::Future;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use cqrs_es::{Aggregate, AggregateError};
use serde_json::json;
use uuid::Uuid;

use super::Harness;
use super::fixture::{Counter, CounterCommand, CounterError};
use crate::Clock;
use crate::deadline::{RawDeadlineKey, ScheduledDeadline};
use crate::log::LogEvent;
use crate::retry::RetryPolicy;
use crate::store::{
    Claim, DeadlineRecord, DueItem, FlowStore, NextRun, Operation, OperatorAction, StepRecord,
    SubscriptionFailure, SubscriptionTx, WorkflowRecord,
};
use crate::tx::{ScheduleDeadline, SpawnWorkflow};
use crate::worker::WAITS_SUBSCRIPTION;
use crate::workflow::{AwaitSpec, StepCtx, Wake};

/// Lease handed to `claim_due`.
pub(crate) const LEASE: Duration = Duration::from_secs(60);

/// The worker clock's "now".
pub(crate) fn now<H: Harness>(h: &H) -> DateTime<Utc> {
    h.clock().now()
}

pub(crate) fn secs(n: i64) -> chrono::Duration {
    chrono::Duration::seconds(n)
}

/// Polls `f` until it returns true; panics after 30 s.
pub(crate) async fn eventually<F, Fut>(what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let started = Instant::now();
    loop {
        if f().await {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Appends `n` `Added` events to counter `id` (one command) and waits until they are readable.
pub(crate) async fn append<H: Harness>(h: &H, id: &str, n: u64) {
    command(h, id, CounterCommand::Add(n)).await;
}

/// Appends one `Reset` event to counter `id` and waits until it is readable.
pub(crate) async fn reset<H: Harness>(h: &H, id: &str) {
    command(h, id, CounterCommand::Reset).await;
}

async fn command<H: Harness>(h: &H, id: &str, command: CounterCommand) {
    h.commands()
        .execute(id, command, HashMap::new())
        .await
        .expect("appending events through the backend's event store failed");
    h.settle().await;
}

/// Sends `command` carrying `command_id` (or no id) and returns the raw result. Waits for
/// readability afterwards.
pub(crate) async fn send<H: Harness>(
    h: &H,
    id: &str,
    command: CounterCommand,
    command_id: Option<Uuid>,
) -> Result<(), AggregateError<CounterError>> {
    let metadata = command_id
        .map(|c| HashMap::from([(crate::deadline::COMMAND_ID_KEY.to_owned(), c.to_string())]))
        .unwrap_or_default();
    let result = h.commands().execute(id, command, metadata).await;
    h.settle().await;
    result
}

/// Every event in the log, in log order, read through a throw-away subscription.
pub(crate) async fn read_log<H: Harness>(h: &H) -> Vec<LogEvent> {
    h.settle().await;
    let mut tx = begin(h, "conformance.reader").await;
    let events = tx.read_batch(10_000).await.expect("read_batch");
    tx.rollback().await.expect("rollback");
    events
}

/// Number of logged events of counter `id`.
pub(crate) async fn logged<H: Harness>(h: &H, id: &str) -> usize {
    read_log(h)
        .await
        .iter()
        .filter(|e| e.aggregate_type == Counter::TYPE && e.aggregate_id == id)
        .count()
}

/// Opens subscription `name` at the worker clock's now; panics if the store refuses.
pub(crate) async fn begin<H: Harness>(h: &H, name: &str) -> Box<dyn SubscriptionTx> {
    begin_at(h, name, now(h)).await
}

pub(crate) async fn begin_at<H: Harness>(
    h: &H,
    name: &str,
    at: DateTime<Utc>,
) -> Box<dyn SubscriptionTx> {
    h.store()
        .begin_subscription(name, at)
        .await
        .expect("begin_subscription failed")
        .unwrap_or_else(|| panic!("begin_subscription(`{name}`) returned None, expected a tx"))
}

/// The built-in wait matcher over everything logged so far; returns how many instances it woke.
pub(crate) async fn run_matcher<H: Harness>(h: &H) -> u64 {
    h.settle().await;
    let mut tx = begin(h, WAITS_SUBSCRIPTION).await;
    let batch = tx.read_batch(10_000).await.expect("read_batch");
    let mut woken = 0;
    for event in &batch {
        woken += tx.wake_waits(event).await.expect("wake_waits");
    }
    if let Some(last) = batch.last() {
        tx.advance(last.position).await.expect("advance");
    }
    tx.commit().await.expect("commit");
    woken
}

pub(crate) fn policy(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        base: Duration::from_secs(10),
        cap: Duration::from_secs(3600),
        jitter: 0.0,
    }
}

pub(crate) fn failure(
    error: &str,
    at: DateTime<Utc>,
    max_attempts: u32,
    park_now: bool,
) -> SubscriptionFailure<'_> {
    SubscriptionFailure {
        error,
        now: at,
        policy: policy(max_attempts),
        park_now,
    }
}

pub(crate) fn spawn_req(id: Uuid, run_at: DateTime<Utc>) -> SpawnWorkflow {
    SpawnWorkflow {
        workflow: "conformance",
        id,
        step: "Start",
        state: json!({ "payload": "secret-state-Start" }),
        run_at,
        correlation_id: Some("corr".into()),
        parent_id: None,
    }
}

/// Spawns an instance in its own committed transaction; returns whether it was new.
pub(crate) async fn spawn<H: Harness>(h: &H, id: Uuid, run_at: DateTime<Utc>) -> bool {
    spawn_req_in_tx(h, spawn_req(id, run_at)).await
}

pub(crate) async fn spawn_req_in_tx<H: Harness>(h: &H, req: SpawnWorkflow) -> bool {
    let mut tx = begin(h, "conformance.writer").await;
    let created = tx.spawn_workflow(req).await.expect("spawn_workflow");
    tx.commit().await.expect("commit");
    created
}

pub(crate) async fn claim_all<H: Harness>(h: &H, at: DateTime<Utc>) -> Vec<DueItem> {
    h.store()
        .claim_due(at, 10, LEASE, &crate::store::DueRoutes::any())
        .await
        .expect("claim_due")
}

/// Claims exactly one due item, which must be a workflow step.
pub(crate) async fn claim_workflow<H: Harness>(
    h: &H,
    at: DateTime<Utc>,
) -> (Claim, Wake, WorkflowRecord) {
    let mut items = claim_all(h, at).await;
    assert_eq!(
        items.len(),
        1,
        "expected exactly one due item at {at}: {items:?}"
    );
    match items.remove(0) {
        DueItem::Workflow {
            claim,
            wake,
            record,
        } => (claim, wake, record),
        other => panic!("expected a workflow step: {other:?}"),
    }
}

/// Claims exactly one due item, which must be a deadline.
pub(crate) async fn claim_deadline<H: Harness>(
    h: &H,
    at: DateTime<Utc>,
) -> (Claim, DeadlineRecord) {
    let mut items = claim_all(h, at).await;
    assert_eq!(
        items.len(),
        1,
        "expected exactly one due item at {at}: {items:?}"
    );
    match items.remove(0) {
        DueItem::Deadline { claim, record } => (claim, record),
        other => panic!("expected a deadline: {other:?}"),
    }
}

pub(crate) fn advanced(step: &str, next: NextRun) -> StepRecord {
    StepRecord::Advanced {
        step: step.into(),
        state: json!({ "payload": format!("secret-state-{step}") }),
        compensating: false,
        next,
    }
}

/// Wait on counter `id`, restricted to `types` (empty: any event).
pub(crate) fn wait_on(id: &str, types: &[&str]) -> AwaitSpec {
    AwaitSpec {
        aggregate_type: Counter::TYPE.to_owned(),
        aggregate_id: id.to_owned(),
        event_types: types.iter().map(|t| (*t).to_owned()).collect(),
    }
}

pub(crate) fn wait_step(spec: AwaitSpec, until: Option<DateTime<Utc>>) -> StepRecord {
    advanced("Wait", NextRun::Wait { on: spec, until })
}

/// Spawns an instance, claims it and moves it to a waiting step.
pub(crate) async fn armed<H: Harness>(h: &H, on: AwaitSpec, until: Option<DateTime<Utc>>) -> Uuid {
    let id = Uuid::new_v4();
    spawn(h, id, now(h)).await;
    let (claim, _, _) = claim_workflow(h, now(h)).await;
    h.store()
        .finish_step(claim, wait_step(on, until), now(h))
        .await
        .expect("finish_step (arming the wait)");
    id
}

pub(crate) async fn instance<H: Harness>(h: &H, id: Uuid) -> WorkflowRecord {
    h.store()
        .instance(id)
        .await
        .expect("instance")
        .unwrap_or_else(|| panic!("instance {id} does not exist"))
}

/// History kinds of `id`, oldest first.
pub(crate) async fn kinds<H: Harness>(h: &H, id: Uuid) -> Vec<String> {
    h.store()
        .history(id, 1000)
        .await
        .expect("history")
        .into_iter()
        .rev()
        .map(|e| e.kind)
        .collect()
}

/// The command id the worker would hand a step running `record`: what the receiving event
/// store sees, so what must differ between logical transitions.
pub(crate) fn command_id(record: &WorkflowRecord) -> Uuid {
    StepCtx::new(
        "conformance",
        record.meta.id,
        record.meta.step.clone(),
        Utc::now(),
    )
    .with_transition(record.meta.transitions)
    .command_id()
}

pub(crate) fn op(id: Uuid, operation: Operation) -> OperatorAction {
    OperatorAction {
        instance_id: id,
        operation_id: Uuid::new_v4(),
        actor: Some("ops".into()),
        operation,
    }
}

pub(crate) fn key(owner: &str) -> RawDeadlineKey {
    RawDeadlineKey {
        kind: "offer_expiry".into(),
        owner_type: Counter::TYPE.into(),
        owner_id: owner.into(),
        slot: String::new(),
    }
}

pub(crate) fn schedule_req(owner: &str, due_at: DateTime<Utc>, note: &str) -> ScheduleDeadline {
    ScheduleDeadline {
        key: key(owner),
        due_at,
        payload: json!({ "note": note }),
    }
}

/// Schedules a deadline in its own committed transaction.
pub(crate) async fn schedule<H: Harness>(
    h: &H,
    owner: &str,
    due_at: DateTime<Utc>,
    note: &str,
) -> ScheduledDeadline {
    let mut tx = begin(h, "conformance.writer").await;
    let scheduled = tx
        .schedule_deadline(schedule_req(owner, due_at, note))
        .await
        .expect("schedule_deadline");
    tx.commit().await.expect("commit");
    scheduled
}

pub(crate) async fn deadline<H: Harness>(h: &H, id: Uuid) -> DeadlineRecord {
    h.store()
        .deadline(id)
        .await
        .expect("deadline")
        .unwrap_or_else(|| panic!("deadline {id} does not exist"))
}

/// A step record that moves to `step` with a timer at `at`, hinted by `hint`.
pub(crate) fn timer_step(step: &str, at: DateTime<Utc>, hint: Option<AwaitSpec>) -> StepRecord {
    advanced(step, NextRun::at_hinted(at, hint))
}

/// Spawns an instance, claims it (opening its transition's boundary) and moves it to step `Poll`
/// with a timer at `at` and the wake-up hint `hint`. Returns the instance id.
pub(crate) async fn armed_hint<H: Harness>(
    h: &H,
    hint: Option<AwaitSpec>,
    at: DateTime<Utc>,
) -> Uuid {
    let id = Uuid::new_v4();
    spawn(h, id, now(h)).await;
    let (claim, _, _) = claim_workflow(h, now(h)).await;
    h.store()
        .finish_step(claim, timer_step("Poll", at, hint), now(h))
        .await
        .expect("finish_step (arming the timer)");
    id
}
