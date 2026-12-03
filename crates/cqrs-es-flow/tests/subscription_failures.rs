//! Fenced failure recording (a stale handler failure never delays or parks a subscription that
//! has moved on) and the handler time budget, over `MemFlowStore`.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, Utc};
use common::*;
use cqrs_es_flow::log::LogPosition;
use cqrs_es_flow::store::{
    Claim, DeadlineRecord, DeliveryRecord, DueItem, FailureOutcome, FlowStore, HistoryEntry,
    OperationOutcome, OperatorAction, StepRecord, SubscriptionFailure, SubscriptionInfo,
    SubscriptionTx, WorkflowRecord,
};
use cqrs_es_flow::{TickLoop, TickOutcome};
use futures::future::BoxFuture;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type Hook = Box<dyn FnOnce() -> BoxFuture<'static, Result<(), FlowError>> + Send>;

/// Delegates to a store; runs a hook once, right before the first failure is recorded. That is
/// the window in which the worker holds no checkpoint lock.
struct Interposed {
    inner: MemFlowStore,
    before_failure: Mutex<Option<Hook>>,
}

impl Interposed {
    fn new(inner: MemFlowStore, hook: Hook) -> Self {
        Self {
            inner,
            before_failure: Mutex::new(Some(hook)),
        }
    }
}

impl FlowStore for Interposed {
    fn begin_subscription<'a>(
        &'a self,
        name: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn SubscriptionTx>>, FlowError>> {
        self.inner.begin_subscription(name, now)
    }
    fn wait_for_log(&self, max: Duration) -> BoxFuture<'_, ()> {
        self.inner.wait_for_log(max)
    }
    fn record_subscription_failure<'a>(
        &'a self,
        name: &'a str,
        at: LogPosition,
        failure: SubscriptionFailure<'a>,
    ) -> BoxFuture<'a, Result<FailureOutcome, FlowError>> {
        let hook = self.before_failure.lock().unwrap().take();
        Box::pin(async move {
            if let Some(hook) = hook {
                hook().await?;
            }
            self.inner
                .record_subscription_failure(name, at, failure)
                .await
        })
    }
    fn subscription<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SubscriptionInfo>, FlowError>> {
        self.inner.subscription(name)
    }
    fn resume_subscription<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), FlowError>> {
        self.inner.resume_subscription(name)
    }
    fn claim_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
        lease: Duration,
        routes: &'a cqrs_es_flow::store::DueRoutes,
    ) -> BoxFuture<'a, Result<Vec<DueItem>, FlowError>> {
        self.inner.claim_due(now, limit, lease, routes)
    }
    fn finish_step(
        &self,
        claim: Claim,
        record: StepRecord,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<(), FlowError>> {
        self.inner.finish_step(claim, record, now)
    }
    fn finish_delivery(
        &self,
        claim: Claim,
        record: DeliveryRecord,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<(), FlowError>> {
        self.inner.finish_delivery(claim, record, now)
    }
    fn instance(&self, id: Uuid) -> BoxFuture<'_, Result<Option<WorkflowRecord>, FlowError>> {
        self.inner.instance(id)
    }
    fn deadline(&self, id: Uuid) -> BoxFuture<'_, Result<Option<DeadlineRecord>, FlowError>> {
        self.inner.deadline(id)
    }
    fn operate(
        &self,
        action: OperatorAction,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<OperationOutcome, FlowError>> {
        self.inner.operate(action, now)
    }
    fn history(
        &self,
        subject: Uuid,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<HistoryEntry>, FlowError>> {
        self.inner.history(subject, limit)
    }
}

fn failure(
    error: &str,
    now: DateTime<Utc>,
    max_attempts: u32,
    park_now: bool,
) -> SubscriptionFailure<'_> {
    SubscriptionFailure::new(error, now, policy(max_attempts)).with_park_now(park_now)
}

// ---- the race --------------------------------------------------------------------------------

/// Worker 1's handler fails on the first event. Between its rollback and the failure record,
/// worker 2 handles everything and advances the checkpoint. The failure must be dropped.
#[tokio::test]
async fn a_stale_failure_does_not_delay_a_subscription_that_moved_on() {
    let w = World::new();
    for id in ["o1", "o2"] {
        w.place(id).await;
    }
    let healthy = Recorder::new();
    let seen = Arc::clone(&healthy.seen);
    let worker2 = w.builder().event_handler(healthy).build().unwrap();

    let failing = Recorder::new();
    *failing.fail_on.lock().unwrap() = Some("o1".into());
    let hook: Hook = Box::new(move || {
        Box::pin(async move {
            worker2.run_once().await.unwrap();
            Ok(())
        })
    });
    let worker1 = Worker::builder(Interposed::new(w.store.clone(), hook))
        .clock(w.clock.clone())
        .config(test_config())
        .event_handler(failing)
        .build()
        .unwrap();

    let report = worker1.run_once().await.unwrap();
    assert!(report.parked.is_empty(), "{report:?}");
    assert_eq!(*seen.lock().unwrap(), ["o1", "o2"], "worker 2 handled both");
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert_eq!(info.position, w.store.log()[1].position);
    assert_eq!(
        (info.attempts, info.parked, info.last_error, info.retry_at),
        (0, false, None, None),
        "the stale failure was not recorded"
    );
}

/// Same race on the partial-commit path: worker 1 commits `o1`, then its pending error for
/// `o2` is recorded after worker 2 already moved past it.
#[tokio::test]
async fn a_stale_pending_failure_after_a_partial_commit_is_dropped() {
    let w = World::new();
    for id in ["o1", "o2", "o3"] {
        w.place(id).await;
    }
    let worker2 = w.builder().event_handler(Recorder::new()).build().unwrap();
    let failing = Recorder::new();
    *failing.fail_on.lock().unwrap() = Some("o2".into());
    let hook: Hook = Box::new(move || {
        Box::pin(async move {
            worker2.run_once().await.unwrap();
            Ok(())
        })
    });
    let worker1 = Worker::builder(Interposed::new(w.store.clone(), hook))
        .clock(w.clock.clone())
        .config(test_config())
        .event_handler(failing)
        .build()
        .unwrap();

    let report = worker1.run_once().await.unwrap();
    assert_eq!(report.events_handled, 1, "o1 was committed by worker 1");
    assert!(report.parked.is_empty());
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert_eq!(
        info.position,
        w.store.log()[2].position,
        "worker 2 reached o3"
    );
    assert_eq!(
        (info.attempts, info.parked, info.retry_at),
        (0, false, None)
    );
}

#[tokio::test]
async fn live_subscription_reports_error_when_failure_recording_fails() {
    let w = World::new();
    w.place("one").await;
    let store = Interposed::new(
        w.store.clone(),
        Box::new(|| {
            Box::pin(async {
                Err(FlowError::storage(std::io::Error::other(
                    "failure record unavailable",
                )))
            })
        }),
    );
    let (observed, tick) = oneshot::channel();
    let observed = Mutex::new(Some(observed));
    let worker = Worker::builder(store)
        .event_handler(SpawnThenFail)
        .on_tick(move |which, outcome| {
            if which == TickLoop::Subscription("spawn_then_fail")
                && let Some(observed) = observed.lock().unwrap().take()
            {
                let _ = observed.send(outcome);
            }
        })
        .build()
        .unwrap();

    let shutdown = CancellationToken::new();
    let task = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });
    let outcome = tokio::time::timeout(Duration::from_secs(3), tick)
        .await
        .unwrap()
        .unwrap();
    shutdown.cancel();
    task.await.unwrap().unwrap();
    assert_eq!(outcome, TickOutcome::Error);
}

// ---- backend-specific: a held checkpoint ------------------------------------------------------

/// The in-memory store answers a failure against a held checkpoint at once: a consumer that
/// holds the lock counts as moved on. (The shared suite only requires `Stale` once the holder
/// has committed past it; Postgres waits for the holder instead.)
#[tokio::test]
async fn a_held_checkpoint_makes_a_competing_failure_stale_at_once() {
    let w = World::new();
    w.place("o1").await;
    let now = w.clock.now();
    let store = &w.store;

    let tx = store.begin_subscription("s", now).await.unwrap().unwrap();
    let held = store
        .record_subscription_failure("s", LogPosition::START, failure("held", now, 1, true))
        .await
        .unwrap();
    assert_eq!(held, FailureOutcome::Stale);
    drop(tx);
    let info = store.subscription("s").await.unwrap().unwrap();
    assert_eq!((info.attempts, info.parked), (0, false));
}

// ---- the handler time budget -----------------------------------------------------------------

/// Never completes.
struct Hanger;

impl EventHandler for Hanger {
    const NAME: &'static str = "hanger";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    async fn handle(&self, _: &mut FlowTx<'_>, _: &LogEvent) -> Result<(), EventHandlerError> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_handler_times_out_backs_off_and_parks_without_blocking_others() {
    let w = World::new();
    for id in ["o1", "o2"] {
        w.place(id).await;
    }
    let healthy = Recorder::new();
    let seen = Arc::clone(&healthy.seen);
    let rt = w
        .builder()
        .config(test_config().with_handler_timeout(Duration::from_secs(5)))
        .event_handler(Hanger)
        .event_handler(healthy)
        .build()
        .unwrap();
    let t0 = w.clock.now();

    // The stalled subscription times out; the healthy one still ran in the same pass.
    let report = rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1", "o2"]);
    assert_eq!(report.events_handled, 2);
    let info = w.store.subscription("hanger").await.unwrap().unwrap();
    assert_eq!(info.attempts, 1);
    assert!(!info.parked);
    assert_eq!(info.position, LogPosition::START, "nothing was committed");
    assert_eq!(info.retry_at, Some(t0 + chrono::Duration::seconds(10)));
    let error = info.last_error.unwrap();
    assert!(error.contains("timed out"), "{error}");

    // The transaction was rolled back: the checkpoint can be taken again once the backoff is over.
    assert!(
        w.store
            .begin_subscription("hanger", t0)
            .await
            .unwrap()
            .is_none(),
        "backing off"
    );
    w.clock.advance(Duration::from_secs(10));
    drop(
        w.store
            .begin_subscription("hanger", w.clock.now())
            .await
            .unwrap()
            .expect("the checkpoint lock was released"),
    );

    // Repeated stalls exhaust the policy and park (3 attempts in the test config).
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(20));
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.parked, ["hanger"]);
    assert_eq!(
        w.store
            .subscription("hanger")
            .await
            .unwrap()
            .unwrap()
            .attempts,
        3
    );
}

// ---- the per-event limit and the soft batch budget -----------------------------------------

/// Takes `delay` per event and, when `stall_on` names an aggregate, never finishes that one.
/// Records what it saw and the committed checkpoint at each call.
struct Paced {
    delay: Duration,
    stall_on: Option<&'static str>,
    store: MemFlowStore,
    seen: Arc<Mutex<Vec<String>>>,
    checkpoints: Arc<Mutex<Vec<LogPosition>>>,
}

impl Paced {
    fn new(store: &MemFlowStore, delay: Duration, stall_on: Option<&'static str>) -> Self {
        Self {
            delay,
            stall_on,
            store: store.clone(),
            seen: Arc::default(),
            checkpoints: Arc::default(),
        }
    }
}

impl EventHandler for Paced {
    const NAME: &'static str = "paced";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    async fn handle(&self, _: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let committed = self.store.subscription("paced").await.unwrap();
        self.checkpoints
            .lock()
            .unwrap()
            .push(committed.map_or(LogPosition::START, |i| i.position));
        if self.stall_on == Some(event.aggregate_id.as_str()) {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(self.delay).await;
        let mut seen = self.seen.lock().unwrap();
        if !seen.contains(&event.aggregate_id) {
            seen.push(event.aggregate_id.clone());
        }
        Ok(())
    }
}

async fn place_many(w: &World, n: usize) {
    for i in 1..=n {
        w.place(&format!("o{i}")).await;
    }
}

/// 30 events of 100 ms against a 1 s `handler_timeout`: the batch takes three times the limit,
/// but no event does, so nothing fails (the limit is per event, not per batch).
#[tokio::test(start_paused = true)]
async fn a_slow_healthy_handler_never_parks_and_reaches_the_end_of_the_log() {
    let w = World::new();
    place_many(&w, 30).await;
    let paced = Paced::new(&w.store, Duration::from_millis(100), None);
    let seen = Arc::clone(&paced.seen);
    let rt = w
        .builder()
        .config(
            test_config()
                .with_handler_timeout(Duration::from_secs(1))
                .with_subscription_batch(100),
        )
        .event_handler(paced)
        .build()
        .unwrap();

    let report = rt.run_once().await.unwrap();
    assert!(report.parked.is_empty(), "{report:?}");
    assert_eq!(report.events_handled, 30);
    assert_eq!(seen.lock().unwrap().len(), 30);
    let info = w.store.subscription("paced").await.unwrap().unwrap();
    assert_eq!((info.attempts, info.parked), (0, false));
    assert_eq!(info.last_error, None);
    assert_eq!(
        rt.run_once().await.unwrap().events_handled,
        0,
        "the checkpoint is at the end of the log"
    );
}

/// With a 250 ms budget and 100 ms events a batch is cut after three events: each cut commits
/// (progress is visible to others while the rest is still being handled) and is no failure.
#[tokio::test(start_paused = true)]
async fn an_exhausted_batch_budget_commits_what_was_handled_and_is_not_a_failure() {
    let w = World::new();
    place_many(&w, 30).await;
    let paced = Paced::new(&w.store, Duration::from_millis(100), None);
    let (seen, checkpoints) = (Arc::clone(&paced.seen), Arc::clone(&paced.checkpoints));
    let rt = w
        .builder()
        .config(test_config().with_batch_budget(Duration::from_millis(250)))
        .event_handler(paced)
        .build()
        .unwrap();

    let report = rt.run_once().await.unwrap();
    assert!(report.parked.is_empty(), "{report:?}");
    assert_eq!(report.events_handled, 30);
    assert_eq!(seen.lock().unwrap().len(), 30);
    let mut distinct = checkpoints.lock().unwrap().clone();
    distinct.dedup();
    assert_eq!(
        distinct.len(),
        10,
        "ten transactions of three events each: {distinct:?}"
    );
    let info = w.store.subscription("paced").await.unwrap().unwrap();
    assert_eq!((info.attempts, info.parked), (0, false));
}

/// Even with no budget at all a batch handles one event, so the subscription still advances.
#[tokio::test(start_paused = true)]
async fn a_zero_batch_budget_still_handles_one_event_per_transaction() {
    let w = World::new();
    place_many(&w, 5).await;
    let paced = Paced::new(&w.store, Duration::from_millis(10), None);
    let checkpoints = Arc::clone(&paced.checkpoints);
    let rt = w
        .builder()
        .config(test_config().with_batch_budget(Duration::ZERO))
        .event_handler(paced)
        .build()
        .unwrap();

    let report = rt.run_once().await.unwrap();
    assert_eq!(report.events_handled, 5);
    let mut distinct = checkpoints.lock().unwrap().clone();
    distinct.dedup();
    assert_eq!(distinct.len(), 5);
}

/// An event that itself exceeds the limit is charged, not the batch: the events before it are
/// committed first, the failed attempt is recorded after them.
#[tokio::test(start_paused = true)]
async fn an_event_over_the_limit_is_charged_after_the_events_before_it_are_committed() {
    let w = World::new();
    place_many(&w, 8).await;
    let paced = Paced::new(&w.store, Duration::from_millis(10), Some("o6"));
    let seen = Arc::clone(&paced.seen);
    let rt = w
        .builder()
        .config(test_config().with_handler_timeout(Duration::from_millis(300)))
        .event_handler(paced)
        .build()
        .unwrap();
    let t0 = w.clock.now();

    let report = rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1", "o2", "o3", "o4", "o5"]);
    assert_eq!(report.events_handled, 5);
    assert!(report.parked.is_empty());
    let info = w.store.subscription("paced").await.unwrap().unwrap();
    assert_eq!((info.attempts, info.parked), (1, false));
    assert_eq!(info.retry_at, Some(t0 + chrono::Duration::seconds(10)));
    assert!(info.last_error.unwrap().contains("timed out"));
    assert_ne!(
        info.position,
        LogPosition::START,
        "the prefix was committed"
    );

    // The next attempt starts at the slow event (not at the start of the batch) and is charged
    // to it again.
    w.clock.advance(Duration::from_secs(10));
    let before = seen.lock().unwrap().len();
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.events_handled, 0);
    assert_eq!(seen.lock().unwrap().len(), before);
    let info = w.store.subscription("paced").await.unwrap().unwrap();
    assert_eq!(info.attempts, 2);
}

#[test]
fn a_zero_handler_timeout_is_rejected() {
    let err = Worker::builder(MemFlowStore::new())
        .config(WorkerConfig::default().with_handler_timeout(Duration::ZERO))
        .build()
        .unwrap_err();
    assert!(err.to_string().contains("handler_timeout"), "{err}");
}
