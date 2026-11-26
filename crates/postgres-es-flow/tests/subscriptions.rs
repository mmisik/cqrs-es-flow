//! Subscription behaviour specific to Postgres (`parked_at`, the database clock, NOTIFY, the
//! real worker over the real store). The store-level contract every backend shares is in the
//! conformance suite, `tests/conformance.rs`.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use common::*;
use cqrs_es_flow::log::LogPosition;
use cqrs_es_flow::store::{FailureOutcome, FlowStore, SubscriptionFailure};
use cqrs_es_flow::{Clock, ManualClock, RetryPolicy, Worker, WorkerConfig};
use postgres_es_flow::{CaptureOptions, PgFlowStore, PgFlowStoreOptions};
use sqlx::PgPool;

fn worker_clock_store(pool: &PgPool) -> PgFlowStore {
    PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_use_worker_clock(true),
    )
}

/// Records a failure fenced on `at`, with a jitter-free policy whose first backoff is `base`.
async fn fail_at(
    store: &PgFlowStore,
    name: &str,
    at: LogPosition,
    error: &str,
    now: DateTime<Utc>,
    base: Duration,
    park_now: bool,
) -> FailureOutcome {
    let policy = RetryPolicy::default()
        .with_max_attempts(100)
        .with_base(base)
        .with_cap(Duration::from_secs(86_400))
        .with_jitter(0.0);
    store
        .record_subscription_failure(
            name,
            at,
            SubscriptionFailure::new(error, now, policy).with_park_now(park_now),
        )
        .await
        .unwrap()
}

/// `parked_at` is Postgres bookkeeping for operators: stamped when a subscription parks,
/// cleared on resume. (The park / resume behaviour itself is in the shared conformance suite.)
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn parked_at_is_stamped_on_park_and_cleared_on_resume(pool: PgPool) {
    setup(&pool).await;
    let store = worker_clock_store(&pool);
    let now = ManualClock::default().now();
    let parked_at = || async {
        sqlx::query_scalar::<_, Option<DateTime<Utc>>>(
            "SELECT parked_at FROM flow_checkpoints WHERE name = 's'",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };

    fail_at(
        &store,
        "s",
        LogPosition::START,
        "boom",
        now,
        Duration::from_secs(1),
        false,
    )
    .await;
    assert!(parked_at().await.is_none(), "a plain failure does not park");
    fail_at(
        &store,
        "s",
        LogPosition::START,
        "fatal",
        now,
        Duration::ZERO,
        true,
    )
    .await;
    assert!(store.subscription("s").await.unwrap().unwrap().parked);
    assert!(parked_at().await.is_some());
    store.resume_subscription("s").await.unwrap();
    assert!(parked_at().await.is_none());
}

/// Without `use_worker_clock`, `retry_at` is compared with the database clock.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn retry_at_uses_the_database_clock_by_default(pool: PgPool) {
    setup(&pool).await;
    let store = PgFlowStore::new(pool.clone());
    let far_future = DateTime::<Utc>::from_timestamp(4_000_000_000, 0).unwrap();
    fail_at(
        &store,
        "s",
        LogPosition::START,
        "e",
        Utc::now(),
        Duration::from_secs(3600),
        false,
    )
    .await;
    // The worker's `now` is ignored.
    assert!(
        store
            .begin_subscription("s", far_future)
            .await
            .unwrap()
            .is_none()
    );
    fail_at(
        &store,
        "s",
        LogPosition::START,
        "e",
        Utc::now() - chrono::Duration::seconds(2),
        Duration::from_secs(1),
        false,
    )
    .await;
    assert!(
        store
            .begin_subscription("s", DateTime::<Utc>::UNIX_EPOCH)
            .await
            .unwrap()
            .is_some()
    );
}

// ---- through the worker ---------------------------------------------------------------------

fn failing_worker(
    pool: &PgPool,
    clock: &ManualClock,
    handler: SinkEventHandler<Sink>,
    max_attempts: u32,
) -> Worker {
    Worker::builder(worker_clock_store(pool))
        .clock(clock.clone())
        .config(
            WorkerConfig::default().with_subscription_retry(
                RetryPolicy::default()
                    .with_max_attempts(max_attempts)
                    .with_base(Duration::from_secs(10))
                    .with_cap(Duration::from_secs(3600))
                    .with_jitter(0.0),
            ),
        )
        .event_handler(handler)
        .build()
        .unwrap()
}

async fn sink_ids(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT aggregate_id FROM sink ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn handler_failure_is_not_skipped_and_retry_at_is_honoured(pool: PgPool) {
    setup(&pool).await;
    for agg in ["X", "A", "Z"] {
        append(&pool, "Acct", agg, 1, None).await.unwrap();
    }
    let clock = ManualClock::default();
    let handler = SinkEventHandler::<Sink>::new("c").failing_on("A", 2);
    let rt = failing_worker(&pool, &clock, handler, 10);
    let info = |rt: &Worker| {
        let store = rt.store().clone();
        async move { store.subscription("sink").await.unwrap().unwrap() }
    };

    // First failure: X (before the failing event) is committed, A is not skipped.
    eventually("first failure", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        info(&rt).await.attempts == 1
    })
    .await;
    assert_eq!(sink_ids(&pool).await, ["X"]);
    let i = info(&rt).await;
    assert_eq!(i.last_error.as_deref(), Some("boom"));
    assert_eq!(
        i.retry_at,
        Some(clock.now() + chrono::Duration::seconds(10))
    );
    assert!(!i.parked);
    let x_position =
        sqlx::query_scalar::<_, i64>("SELECT position FROM flow_log WHERE aggregate_id = 'X'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        i.position.position, x_position,
        "checkpoint is just before A"
    );

    // retry_at in the future: the worker does not touch the subscription.
    for _ in 0..3 {
        let report = rt.run_once().await.unwrap();
        assert_eq!(report.events_handled, 0);
    }
    assert_eq!(info(&rt).await.attempts, 1);

    clock.advance(Duration::from_secs(11));
    rt.run_once().await.unwrap();
    let i = info(&rt).await;
    assert_eq!(i.attempts, 2);
    assert_eq!(
        i.retry_at,
        Some(clock.now() + chrono::Duration::seconds(20))
    );

    clock.advance(Duration::from_secs(21));
    eventually("recovery", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        sink_ids(&pool).await.len() == 3
    })
    .await;
    assert_eq!(sink_ids(&pool).await, ["X", "A", "Z"]);
    let i = info(&rt).await;
    assert_eq!(
        (i.attempts, i.last_error, i.retry_at, i.parked),
        (0, None, None, false)
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn subscription_parks_after_policy_and_resumes(pool: PgPool) {
    setup(&pool).await;
    for agg in ["A", "Z"] {
        append(&pool, "Acct", agg, 1, None).await.unwrap();
    }
    let clock = ManualClock::default();
    let handler = SinkEventHandler::<Sink>::new("c").failing_on("A", 1_000);
    let failures = handler.failures.clone();
    let rt = failing_worker(&pool, &clock, handler, 3);

    let mut parked = false;
    for _ in 0..200 {
        let report = rt.run_once().await.unwrap();
        parked |= report.parked.contains(&"sink".to_owned());
        let info = rt.store().subscription("sink").await.unwrap().unwrap();
        if info.parked {
            break;
        }
        // Past any backoff; the log may need a moment to become readable.
        clock.advance(Duration::from_secs(3600));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(info.parked && parked, "{info:?}");
    assert_eq!(info.attempts, 3);
    assert_eq!(sink_ids(&pool).await, Vec::<String>::new());

    // Parked: further passes do nothing, even with time moving.
    clock.advance(Duration::from_secs(86_400));
    rt.run_once().await.unwrap();
    assert_eq!(
        rt.store()
            .subscription("sink")
            .await
            .unwrap()
            .unwrap()
            .attempts,
        3
    );

    // Fix the cause, resume: the failing event is retried first, then the rest.
    failures.store(0, Ordering::SeqCst);
    rt.store().resume_subscription("sink").await.unwrap();
    eventually("delivery after resume", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        sink_ids(&pool).await.len() == 2
    })
    .await;
    assert_eq!(sink_ids(&pool).await, ["A", "Z"]);
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(!info.parked);
    assert_eq!(info.attempts, 0);
}

// ---- waiting for the log ---------------------------------------------------------------------

/// A parked subscription does not keep `wait_for_log` awake (it would spin).
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn wait_for_log_ignores_parked_subscriptions(pool: PgPool) {
    setup(&pool).await;
    let store = PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_peek_interval(Duration::from_millis(20)),
    );
    store.begin_subscription("s", Utc::now()).await.unwrap();
    fail_at(
        &store,
        "s",
        LogPosition::START,
        "e",
        Utc::now(),
        Duration::ZERO,
        true,
    )
    .await;
    append(&pool, "Acct", "A", 1, None).await.unwrap();
    let started = Instant::now();
    store.wait_for_log(Duration::from_millis(600)).await;
    assert!(started.elapsed() >= Duration::from_millis(590));
}

/// With the capture trigger's `notify` and `listen`, a NOTIFY wakes the wait long before the
/// (deliberately slow) poll would.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn wait_for_log_wakes_early_on_notify(pool: PgPool) {
    setup_with(&pool, CaptureOptions::default().with_notify(true)).await;
    let store = PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default()
            .with_peek_interval(Duration::from_secs(5))
            .with_listen(true),
    );
    store.begin_subscription("s", Utc::now()).await.unwrap();
    // xmin is cluster-wide: a transaction open in another test database can hide the new row
    // for a moment, and then only the (5 s) poll would find it. Try a few times.
    let mut waits = Vec::new();
    for _ in 0..4 {
        let waiter = {
            let store = store.clone();
            tokio::spawn(async move {
                let started = Instant::now();
                store.wait_for_log(Duration::from_secs(20)).await;
                started.elapsed()
            })
        };
        // Let the listener connect, then write.
        tokio::time::sleep(Duration::from_millis(500)).await;
        append(&pool, "Acct", "A", 1, None).await.unwrap();
        let waited = waiter.await.unwrap();
        waits.push(waited);
        if waited < Duration::from_secs(4) {
            return;
        }
    }
    panic!("woken by the 5 s poll, never by NOTIFY: {waits:?}");
}
