//! Fenced failure recording, the handler time budget, and the documented quick-start, on
//! Postgres.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use common::*;
use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::log::{Filter, LogEvent, LogPosition};
use cqrs_es_flow::store::{
    Claim, DeadlineRecord, DeliveryRecord, DueItem, FailureOutcome, FlowStore, HistoryEntry,
    OperationOutcome, OperatorAction, StepRecord, SubscriptionFailure, SubscriptionInfo,
    SubscriptionTx, WorkflowRecord,
};
use cqrs_es_flow::{
    EventHandler, EventHandlerError, FlowError, FlowTx, ManualClock, RetryPolicy, Worker,
    WorkerConfig,
};
use futures::future::BoxFuture;
use postgres_es::postgres_cqrs;
use postgres_es_flow::{CaptureOptions, PgFlowStore, PgFlowStoreOptions, PgTx};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

// ---- a store that lets a test act between a rollback and the failure record ----------------

type Hook = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

struct Interposed {
    inner: PgFlowStore,
    before_failure: Mutex<Option<Hook>>,
    fired: Arc<AtomicBool>,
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
        let hook = self
            .before_failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let fired = Arc::clone(&self.fired);
        Box::pin(async move {
            if let Some(hook) = hook {
                hook().await;
                fired.store(true, Ordering::SeqCst);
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

fn worker_clock_store(pool: &PgPool) -> PgFlowStore {
    PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_use_worker_clock(true),
    )
}

fn retry(max_attempts: u32) -> RetryPolicy {
    RetryPolicy::default()
        .with_max_attempts(max_attempts)
        .with_base(Duration::from_secs(10))
        .with_cap(Duration::from_secs(3600))
        .with_jitter(0.0)
}

fn failure(
    error: &str,
    now: DateTime<Utc>,
    max_attempts: u32,
    park_now: bool,
) -> SubscriptionFailure<'_> {
    SubscriptionFailure::new(error, now, retry(max_attempts)).with_park_now(park_now)
}

async fn head(pool: &PgPool) -> LogPosition {
    let (tx, position): (String, i64) = sqlx::query_as(
        "SELECT tx::text, position FROM flow_log ORDER BY tx DESC, position DESC LIMIT 1",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    LogPosition {
        tx: tx.parse().unwrap(),
        position,
    }
}

// ---- the race --------------------------------------------------------------------------------

/// Worker 1's handler fails; between its rollback and the failure record, worker 2 handles the
/// whole log. `partial` makes the failing event the second one, so worker 1 first commits the
/// event before it (the pending-error path).
async fn stale_failure_race(pool: PgPool, partial: bool) {
    setup(&pool).await;
    let ids: &[&str] = if partial {
        &["X", "A", "Z"]
    } else {
        &["A", "Z"]
    };
    for id in ids {
        append(&pool, "Acct", id, 1, None).await.unwrap();
    }
    let clock = ManualClock::default();

    // Worker 2: healthy, same subscription name, plain store.
    let worker2 = Worker::builder(PgFlowStore::new(pool.clone()))
        .event_handler(SinkEventHandler::<Sink>::new("w2"))
        .build()
        .unwrap();
    let hook: Hook = Box::new({
        let pool = pool.clone();
        move || {
            Box::pin(async move {
                eventually(
                    "worker 2 reaches the head",
                    Duration::from_secs(30),
                    || async {
                        worker2.run_once().await.unwrap();
                        let info = worker2.store().subscription("sink").await.unwrap().unwrap();
                        info.position == head(&pool).await
                    },
                )
                .await;
            })
        }
    });
    let fired = Arc::new(AtomicBool::new(false));
    let store = Interposed {
        inner: worker_clock_store(&pool),
        before_failure: Mutex::new(Some(hook)),
        fired: Arc::clone(&fired),
    };
    let worker1 = Worker::builder(store)
        .clock(clock.clone())
        // One failure would park.
        .config(WorkerConfig::default().with_subscription_retry(retry(1)))
        .event_handler(SinkEventHandler::<Sink>::new("w1").failing_on("A", 1_000))
        .build()
        .unwrap();

    let started = Instant::now();
    while !fired.load(Ordering::SeqCst) {
        let report = worker1.run_once().await.unwrap();
        assert!(report.parked.is_empty(), "{report:?}");
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "hook never ran"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let info = worker1.store().subscription("sink").await.unwrap().unwrap();
    assert_eq!(info.position, head(&pool).await);
    assert_eq!(
        (info.attempts, info.parked, info.last_error, info.retry_at),
        (0, false, None, None),
        "the stale failure must neither delay nor park the subscription"
    );
    DeliveryReport::load(&pool, "sink")
        .await
        .assert_exactly_once_in_order(i64::try_from(ids.len()).unwrap());
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_stale_failure_does_not_park_a_subscription_that_moved_on(pool: PgPool) {
    stale_failure_race(pool, false).await;
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_stale_pending_failure_after_a_partial_commit_is_dropped(pool: PgPool) {
    stale_failure_race(pool, true).await;
}

/// A failure record waits for a consumer that holds the checkpoint, then finds it moved on.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_failure_waits_for_the_lock_holder_and_is_then_stale(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "A", 1, None).await.unwrap();
    let store = PgFlowStore::new(pool.clone());
    let now = Utc::now();
    let mut tx = loop {
        let mut tx = store.begin_subscription("s", now).await.unwrap().unwrap();
        if !tx.read_batch(1).await.unwrap().is_empty() {
            break tx;
        }
        tx.rollback().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let event = tx.read_batch(1).await.unwrap()[0].position;
    let late = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .record_subscription_failure("s", LogPosition::START, failure("late", now, 1, true))
                .await
                .unwrap()
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!late.is_finished(), "must wait on the row lock");
    tx.advance(event).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(late.await.unwrap(), FailureOutcome::Stale);
    assert!(!store.subscription("s").await.unwrap().unwrap().parked);
}

// ---- the handler time budget -----------------------------------------------------------------

/// Writes through the checkpoint transaction (so it holds an xid), then never completes.
struct Hanger {
    entered: Arc<AtomicBool>,
}

impl EventHandler for Hanger {
    const NAME: &'static str = "hanger";

    fn filter(&self) -> Filter {
        Filter::all()
    }

    async fn handle(&self, _: &mut FlowTx<'_>, _: &LogEvent) -> Result<(), EventHandlerError> {
        self.entered.store(true, Ordering::SeqCst);
        std::future::pending().await
    }
}

/// Transactions in this database holding an xid (what holds the xmin horizon back).
async fn xid_holders(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity
          WHERE datname = current_database() AND backend_xid IS NOT NULL AND pid <> pg_backend_pid()",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

/// `true` when every logged event is below the xmin horizon (readable by every subscription).
async fn horizon_past_log(pool: &PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM flow_log l
                            WHERE l.tx >= pg_snapshot_xmin(pg_current_snapshot()))",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_stalled_handler_is_cut_off_and_other_subscriptions_recover(pool: PgPool) {
    setup(&pool).await;
    let timeout = Duration::from_secs(3);
    let entered = Arc::new(AtomicBool::new(false));
    let token = CancellationToken::new();
    let worker = Worker::builder(PgFlowStore::new(pool.clone()))
        .config(
            WorkerConfig::default()
                .with_handler_timeout(timeout)
                .with_poll_interval(Duration::from_millis(50))
                // A is not retried while the test looks at it.
                .with_subscription_retry(retry(10).with_base(Duration::from_secs(600))),
        )
        .event_handler(Hanger {
            entered: Arc::clone(&entered),
        })
        .event_handler(SinkEventHandler::<Sink>::new("b"))
        .build()
        .unwrap();
    let running = tokio::spawn({
        let worker = worker.clone();
        let token = token.clone();
        async move { worker.run(token).await }
    });

    // A starts stalling on the first event, holding its checkpoint transaction (and an xid).
    append(&pool, "Acct", "A", 1, None).await.unwrap();
    eventually("handler stalls", Duration::from_secs(30), || async {
        entered.load(Ordering::SeqCst)
    })
    .await;
    let stalled_at = Instant::now();
    assert!(
        xid_holders(&pool).await >= 1,
        "the stalled batch holds an xid"
    );

    // More events arrive while A is stalled. B only gets them once the stalled transaction is
    // gone, i.e. within the time budget (plus slack), not never.
    append(&pool, "Acct", "B", 2, None).await.unwrap();
    eventually(
        "B receives all events",
        timeout + Duration::from_secs(20),
        || async { sink_count(&pool, "sink").await == 3 },
    )
    .await;
    assert!(
        stalled_at.elapsed() < timeout + Duration::from_secs(20),
        "{:?}",
        stalled_at.elapsed()
    );

    // A was failed with a timeout and backs off; the horizon is released.
    eventually("A records the timeout", Duration::from_secs(20), || async {
        worker
            .store()
            .subscription("hanger")
            .await
            .unwrap()
            .is_some_and(|i| i.attempts == 1)
    })
    .await;
    let a = worker
        .store()
        .subscription("hanger")
        .await
        .unwrap()
        .unwrap();
    assert!(a.last_error.unwrap().contains("timed out"));
    assert!(!a.parked);
    assert!(a.retry_at.is_some());
    assert_eq!(
        a.position,
        LogPosition::START,
        "nothing of the stalled batch was committed"
    );
    eventually("xid holders gone", Duration::from_secs(10), || async {
        xid_holders(&pool).await == 0
    })
    .await;
    assert!(
        horizon_past_log(&pool).await,
        "new events are visible to every reader"
    );

    // B keeps receiving new events promptly.
    append(&pool, "Acct", "C", 1, None).await.unwrap();
    eventually(
        "B receives a later event",
        Duration::from_secs(10),
        || async { sink_count(&pool, "sink").await == 4 },
    )
    .await;
    DeliveryReport::load(&pool, "sink")
        .await
        .assert_exactly_once_in_order(4);

    token.cancel();
    tokio::time::timeout(Duration::from_secs(20), running)
        .await
        .expect("run() shuts down")
        .unwrap()
        .unwrap();
}

/// Blocks inside a database statement, as a handler does when a row lock is held elsewhere.
struct DbStall {
    entered: Arc<AtomicBool>,
}

impl EventHandler for DbStall {
    const NAME: &'static str = "dbstall";

    fn filter(&self) -> Filter {
        Filter::all()
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, _: &LogEvent) -> Result<(), EventHandlerError> {
        self.entered.store(true, Ordering::SeqCst);
        let pg = tx.backend::<PgTx>().expect("running on postgres");
        sqlx::query("SELECT pg_sleep(60)")
            .execute(pg.sqlx())
            .await
            .map_err(EventHandlerError::other)?;
        Ok(())
    }
}

/// Dropping the handler's future does not stop a running statement, so the worker cancels it
/// (`pg_cancel_backend`): the checkpoint lock and xid are gone within about `handler_timeout`,
/// the other subscription is served, and shutdown does not wait for the statement.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_handler_stalled_in_a_db_statement_is_cancelled_at_the_limit(pool: PgPool) {
    setup(&pool).await;
    let timeout = Duration::from_secs(1);
    let entered = Arc::new(AtomicBool::new(false));
    let token = CancellationToken::new();
    let worker = Worker::builder(PgFlowStore::new(pool.clone()))
        .config(
            WorkerConfig::default()
                .with_handler_timeout(timeout)
                .with_poll_interval(Duration::from_millis(50))
                .with_subscription_retry(retry(10).with_base(Duration::from_secs(600))),
        )
        .event_handler(DbStall {
            entered: Arc::clone(&entered),
        })
        .event_handler(SinkEventHandler::<Sink>::new("b"))
        .build()
        .unwrap();
    let running = tokio::spawn({
        let worker = worker.clone();
        let token = token.clone();
        async move { worker.run(token).await }
    });

    append(&pool, "Acct", "A", 1, None).await.unwrap();
    eventually("handler stalls", Duration::from_secs(30), || async {
        entered.load(Ordering::SeqCst)
    })
    .await;
    let stalled_at = Instant::now();
    append(&pool, "Acct", "B", 2, None).await.unwrap();

    // Far below the 60 s the statement would run for, and below the server-side backstop
    // (limit + 5 s): the cancel, not the server timeout, ended it.
    eventually(
        "the other subscription gets all events",
        timeout + Duration::from_secs(4),
        || async { sink_count(&pool, "sink").await == 3 },
    )
    .await;
    eventually("xid holders gone", Duration::from_secs(4), || async {
        xid_holders(&pool).await == 0
    })
    .await;
    assert!(
        stalled_at.elapsed() < timeout + Duration::from_secs(4),
        "{:?}",
        stalled_at.elapsed()
    );
    assert!(
        horizon_past_log(&pool).await,
        "new events are visible to every reader"
    );

    // Charged as a timeout, backing off, nothing committed.
    eventually(
        "the timeout is recorded",
        Duration::from_secs(4),
        || async {
            worker
                .store()
                .subscription("dbstall")
                .await
                .unwrap()
                .is_some_and(|i| i.attempts == 1)
        },
    )
    .await;
    let a = worker
        .store()
        .subscription("dbstall")
        .await
        .unwrap()
        .unwrap();
    assert!(a.last_error.unwrap().contains("timed out"));
    assert!(!a.parked);
    assert_eq!(a.position, LogPosition::START);

    token.cancel();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("run() shuts down without waiting for the statement")
        .unwrap()
        .unwrap();
}

async fn setting(conn: &mut sqlx::PgConnection, name: &str) -> String {
    sqlx::query_scalar(&format!("SHOW {name}"))
        .fetch_one(conn)
        .await
        .unwrap()
}

/// The server-side limits are `SET LOCAL`: handler limit plus 5 s while handlers run, lifted
/// for the checkpoint update and the commit, and gone with the transaction.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_server_side_limits_are_transaction_local_and_lifted_for_the_commit(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "A", 1, None).await.unwrap();
    // One connection, so the "after" check sees the very session the transaction ran on.
    let one = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = PgFlowStore::new(one.clone());
    let mut tx = loop {
        let mut tx = store
            .begin_subscription("s", Utc::now())
            .await
            .unwrap()
            .unwrap();
        if !tx.read_batch(1).await.unwrap().is_empty() {
            break tx;
        }
        tx.rollback().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let event = tx.read_batch(1).await.unwrap()[0].position;
    tx.limit_handler_calls(Duration::from_secs(2))
        .await
        .unwrap();
    {
        let pg = tx.as_any_mut().downcast_mut::<PgTx>().unwrap();
        assert_eq!(setting(pg.sqlx(), "statement_timeout").await, "7s");
        assert_eq!(
            setting(pg.sqlx(), "idle_in_transaction_session_timeout").await,
            "7s"
        );
    }
    tx.advance(event).await.unwrap();
    {
        let pg = tx.as_any_mut().downcast_mut::<PgTx>().unwrap();
        assert_eq!(setting(pg.sqlx(), "statement_timeout").await, "0");
    }
    tx.rollback().await.unwrap();
    let mut conn = one.acquire().await.unwrap();
    assert_eq!(setting(&mut conn, "statement_timeout").await, "0");
    assert_eq!(
        setting(&mut conn, "idle_in_transaction_session_timeout").await,
        "0"
    );
    drop(conn);
    one.close().await;
}

/// A failure record never blocks for long on a checkpoint row someone else holds: it gives up
/// (stale, nothing recorded) instead of stalling the subscription loop.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_failure_record_gives_up_on_a_checkpoint_held_too_long(pool: PgPool) {
    setup(&pool).await;
    let store = PgFlowStore::new(pool.clone());
    sqlx::query("INSERT INTO flow_checkpoints (name) VALUES ('s')")
        .execute(&pool)
        .await
        .unwrap();
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM flow_checkpoints WHERE name = 's' FOR UPDATE")
        .execute(&mut *holder)
        .await
        .unwrap();

    let started = Instant::now();
    let outcome = store
        .record_subscription_failure(
            "s",
            LogPosition::START,
            failure("late", Utc::now(), 1, false),
        )
        .await
        .unwrap();
    assert_eq!(outcome, FailureOutcome::Stale);
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    holder.rollback().await.unwrap();
    let info = store.subscription("s").await.unwrap().unwrap();
    assert_eq!((info.attempts, info.parked), (0, false));

    // Without a holder the same call records.
    let outcome = store
        .record_subscription_failure(
            "s",
            LogPosition::START,
            failure("late", Utc::now(), 1, false),
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        FailureOutcome::Recorded { attempts: 1, .. }
    ));
}

// ---- the documented quick-start --------------------------------------------------------------

#[derive(Debug, Default, Serialize, Deserialize)]
struct Counter {
    total: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum CounterEvent {
    Added { total: u64 },
}

struct Add;

#[derive(Debug, thiserror::Error)]
#[error("counter error")]
struct CounterError;

impl Aggregate for Counter {
    const TYPE: &'static str = "Counter";
    type Command = Add;
    type Event = CounterEvent;
    type Error = CounterError;
    type Services = ();

    async fn handle(
        &mut self,
        _command: Add,
        _services: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), CounterError> {
        let total = self.total + 1;
        sink.write(CounterEvent::Added { total }, self).await;
        Ok(())
    }

    fn apply(&mut self, event: CounterEvent) {
        let CounterEvent::Added { total } = event;
        self.total = total;
    }
}

/// The README quick-start, step by step: `migrate`, `install_capture`, `PgFlowStore::new`,
/// `Worker::builder(store).event_handler(..).build()`, `worker.run(token)`. A handler-only
/// worker (no workflows, no deadline owners) against the real store and real postgres-es
/// writes: every event is handled exactly once and `run` shuts down cleanly.
#[sqlx::test(migrations = false)]
async fn readme_quick_start_handler_only_worker_runs_end_to_end(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    create_events_table(&pool).await;
    sqlx::query(
        "CREATE TABLE sink
         (
             id             bigserial PRIMARY KEY,
             subscription   text   NOT NULL,
             consumer       text   NOT NULL,
             aggregate_type text   NOT NULL,
             aggregate_id   text   NOT NULL,
             sequence       bigint NOT NULL,
             position       bigint NOT NULL,
             tx             text   NOT NULL
         )",
    )
    .execute(&pool)
    .await
    .unwrap();
    postgres_es_flow::install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();

    let store = PgFlowStore::new(pool.clone());
    let worker = Worker::builder(store)
        .event_handler(SinkEventHandler::<Sink>::new("quick-start"))
        .config(WorkerConfig::default().with_poll_interval(Duration::from_millis(50)))
        .build()
        .unwrap();
    let shutdown_token = CancellationToken::new();
    let running = tokio::spawn({
        let worker = worker.clone();
        let token = shutdown_token.clone();
        async move { worker.run(token).await }
    });

    let cqrs = postgres_cqrs::<Counter>(pool.clone(), vec![], ());
    for id in ["c-1", "c-2", "c-1", "c-3", "c-2", "c-1"] {
        cqrs.execute(id, Add).await.unwrap();
    }
    eventually("all handled", Duration::from_secs(60), || async {
        sink_count(&pool, "sink").await >= 6
    })
    .await;
    // Give an erroneous second delivery time to show up.
    tokio::time::sleep(Duration::from_millis(500)).await;

    shutdown_token.cancel();
    tokio::time::timeout(Duration::from_secs(20), running)
        .await
        .expect("run() returns after cancellation")
        .unwrap()
        .expect("run() shuts down cleanly");

    DeliveryReport::load(&pool, "sink")
        .await
        .assert_exactly_once_in_order(6);
    // The built-in wait matcher ran too and reached the head; nothing parked.
    let state: Vec<(String, bool)> =
        sqlx::query_as("SELECT name, parked FROM flow_checkpoints ORDER BY name")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        state,
        [("flow.waits".to_owned(), false), ("sink".to_owned(), false)]
    );
    let head = head(&pool).await;
    for name in ["flow.waits", "sink"] {
        let info = worker.store().subscription(name).await.unwrap().unwrap();
        assert_eq!(info.position, head, "{name}");
        assert_eq!(info.attempts, 0);
    }
}
