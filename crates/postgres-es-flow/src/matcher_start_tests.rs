//! Where the built-in wait matcher (`flow.waits`) starts, and why starting at the readable head
//! cannot lose a wake (`docs/notes/runtime.md`, "The matcher's first start").
//!
//! Like `tests.rs`, these drive `PgFlowStore` through the `FlowStore` SPI and write `flow_log`
//! rows directly, so they need neither the capture trigger nor the worker.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es_flow::log::LogPosition;
use cqrs_es_flow::store::{Claim, DueItem, FlowStore, NextRun, StepRecord, WorkflowStatus};
use cqrs_es_flow::tx::SpawnWorkflow;
use cqrs_es_flow::worker::WAITS_SUBSCRIPTION;
use cqrs_es_flow::workflow::AwaitSpec;
use cqrs_es_flow::{Clock, ManualClock};
use serde_json::json;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::{PgFlowStore, writes};

const LEASE: Duration = Duration::from_secs(60);

fn t0() -> DateTime<Utc> {
    ManualClock::default().now()
}

fn store(pool: &PgPool) -> PgFlowStore {
    PgFlowStore::with_options(
        pool.clone(),
        crate::PgFlowStoreOptions::default().with_use_worker_clock(true),
    )
}

async fn log_event(pool: &PgPool, id: &str, seq: i64) {
    sqlx::query(
        "INSERT INTO flow_log (aggregate_type, aggregate_id, sequence, event_type, event_version,
                               payload, metadata)
         VALUES ('Payment', $1, $2, 'Captured', '1.0', '{}', '{}')",
    )
    .bind(id)
    .bind(seq)
    .execute(pool)
    .await
    .unwrap();
}

/// Waits until every logged row is below the xmin horizon (a transaction of a concurrently
/// running test in another database can hide fresh rows for a moment).
async fn settle(pool: &PgPool) {
    let started = std::time::Instant::now();
    while sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM flow_log l WHERE l.tx >= pg_snapshot_xmin(pg_current_snapshot()))",
    )
    .fetch_one(pool)
    .await
    .unwrap()
    {
        assert!(started.elapsed() < Duration::from_secs(30), "log never settled");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The last log row, in read order. Sort by the underlying xid8, before decoding it as text.
async fn head(pool: &PgPool) -> LogPosition {
    let row = sqlx::query(
        "SELECT l.tx::text AS tx, l.position FROM flow_log l
         ORDER BY l.tx DESC, l.position DESC LIMIT 1",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    LogPosition::new(
        row.get::<String, _>("tx").parse().unwrap(),
        row.get("position"),
    )
}

/// The stored checkpoint of `name`, if its row exists.
async fn checkpoint(pool: &PgPool, name: &str) -> Option<LogPosition> {
    sqlx::query("SELECT tx::text AS tx, position FROM flow_checkpoints WHERE name = $1")
        .bind(name)
        .fetch_optional(pool)
        .await
        .unwrap()
        .map(|row| {
            LogPosition::new(
                row.get::<String, _>("tx").parse().unwrap(),
                row.get("position"),
            )
        })
}

/// What `Worker` does the first time it reaches a subscription: open its transaction (creating
/// the checkpoint row), then give it back.
async fn first_begin(store: &PgFlowStore, name: &str) {
    let tx = store
        .begin_subscription(name, t0())
        .await
        .unwrap()
        .expect("the subscription is not parked or contended");
    tx.rollback().await.unwrap();
}

async fn spawn_and_claim(pool: &PgPool, store: &PgFlowStore) -> (Uuid, Claim) {
    let id = Uuid::new_v4();
    let mut tx = pool.begin().await.unwrap();
    writes::spawn_workflow(
        &mut tx,
        SpawnWorkflow::new("probe", id, "Probe", json!({}), t0()),
        t0(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let mut items = store
        .claim_due(t0(), 10, LEASE, &cqrs_es_flow::store::DueRoutes::any())
        .await
        .unwrap();
    let Some(DueItem::Workflow { claim, .. }) = items.pop() else {
        panic!("expected the workflow to be due");
    };
    (id, claim)
}

async fn arm(store: &PgFlowStore, claim: Claim) {
    let next = NextRun::wait(
        AwaitSpec::new("Payment", "pay-1").events(["Captured"]),
        None,
    );
    store
        .finish_step(
            claim,
            StepRecord::advanced("Wait", json!({}), false, next),
            t0(),
        )
        .await
        .unwrap();
}

async fn status(store: &PgFlowStore, id: Uuid) -> WorkflowStatus {
    store.instance(id).await.unwrap().unwrap().meta.status
}

/// Holds an open transaction with an xid, so rows committed meanwhile stay above the horizon.
async fn hold_horizon(pool: &PgPool) -> sqlx::pool::PoolConnection<sqlx::Postgres> {
    let mut holder = pool.acquire().await.unwrap();
    sqlx::query("BEGIN").execute(&mut *holder).await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *holder)
        .await
        .unwrap();
    holder
}

#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn the_matcher_first_starts_at_the_readable_head_and_event_handlers_at_the_start(
    pool: PgPool,
) {
    let store = store(&pool);
    // Cross a digit boundary so sorting the text alias would pick xid 99 over xid 103.
    sqlx::query(
        "INSERT INTO flow_log (aggregate_type, aggregate_id, sequence, event_type, event_version,
                               payload, metadata, tx)
         SELECT 'Payment', 'pay-backlog', seq, 'Captured', '1.0', '{}', '{}', (98 + seq)::text::xid8
           FROM generate_series(1, 5) AS seq",
    )
    .execute(&pool)
    .await
    .unwrap();
    settle(&pool).await;

    first_begin(&store, WAITS_SUBSCRIPTION).await;
    first_begin(&store, "an-event-handler").await;

    assert_eq!(
        checkpoint(&pool, WAITS_SUBSCRIPTION).await,
        Some(head(&pool).await),
        "the matcher does not replay the backlog"
    );
    assert_eq!(
        checkpoint(&pool, "an-event-handler").await,
        Some(LogPosition::START),
        "event handlers keep their configured backfill"
    );

    // The first creation wins: later events are read, not skipped.
    let at = checkpoint(&pool, WAITS_SUBSCRIPTION).await.unwrap();
    log_event(&pool, "pay-backlog", 6).await;
    first_begin(&store, WAITS_SUBSCRIPTION).await;
    assert_eq!(checkpoint(&pool, WAITS_SUBSCRIPTION).await, Some(at));
}

#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn the_matchers_start_is_the_horizon_safe_head_not_the_highest_position(pool: PgPool) {
    let store = store(&pool);
    log_event(&pool, "pay-old", 1).await;
    settle(&pool).await;
    let readable = head(&pool).await;

    let mut holder = hold_horizon(&pool).await;
    log_event(&pool, "pay-hidden", 1).await; // committed, but above the horizon
    assert!(head(&pool).await > readable);

    first_begin(&store, WAITS_SUBSCRIPTION).await;
    assert_eq!(
        checkpoint(&pool, WAITS_SUBSCRIPTION).await,
        Some(readable),
        "a row that is not readable yet must stay ahead of the matcher"
    );
    sqlx::query("ROLLBACK").execute(&mut *holder).await.unwrap();
}

#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn the_matcher_starts_at_the_start_on_an_empty_log(pool: PgPool) {
    first_begin(&store(&pool), WAITS_SUBSCRIPTION).await;
    assert_eq!(
        checkpoint(&pool, WAITS_SUBSCRIPTION).await,
        Some(LogPosition::START)
    );
}

/// The first wait of a database creates the matcher's row itself (before the worker's matcher
/// ever ran), and it too starts at the head.
#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn arming_the_first_wait_creates_the_matcher_row_at_the_head(pool: PgPool) {
    let store = store(&pool);
    for seq in 1..=3 {
        log_event(&pool, "pay-backlog", seq).await;
    }
    settle(&pool).await;
    assert_eq!(checkpoint(&pool, WAITS_SUBSCRIPTION).await, None);
    let (_, claim) = spawn_and_claim(&pool, &store).await;
    arm(&store, claim).await;
    assert_eq!(
        checkpoint(&pool, WAITS_SUBSCRIPTION).await,
        Some(head(&pool).await)
    );
}

/// The wait's boundary (its first claim) is earlier than the matcher's start, and the awaited
/// event committed in between: the matcher never reads it, and the arming catch-up must find it.
#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn a_wait_whose_boundary_predates_the_matchers_start_still_sees_events_after_it(
    pool: PgPool,
) {
    let store = store(&pool);
    log_event(&pool, "pay-1", 1).await; // before the claim: not after the boundary
    let (id, claim) = spawn_and_claim(&pool, &store).await;
    log_event(&pool, "pay-1", 2).await; // after the claim, before the matcher exists
    settle(&pool).await;
    assert_eq!(checkpoint(&pool, WAITS_SUBSCRIPTION).await, None);

    arm(&store, claim).await; // creates the matcher row at the head, past both events

    assert_eq!(
        checkpoint(&pool, WAITS_SUBSCRIPTION).await,
        Some(head(&pool).await)
    );
    assert_eq!(
        status(&store, id).await,
        WorkflowStatus::Ready,
        "woken at arming by the event after the boundary"
    );
}

/// Same, with the event above the horizon when the wait is armed: the matcher starts below it
/// and still delivers it later.
#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn an_event_above_the_horizon_at_the_matchers_start_is_delivered_by_the_matcher(
    pool: PgPool,
) {
    let store = store(&pool);
    log_event(&pool, "pay-old", 1).await;
    settle(&pool).await;
    let (id, claim) = spawn_and_claim(&pool, &store).await;

    let mut holder = hold_horizon(&pool).await;
    log_event(&pool, "pay-1", 1).await; // after the claim, hidden from readers
    arm(&store, claim).await;
    assert_eq!(status(&store, id).await, WorkflowStatus::Waiting);
    assert!(checkpoint(&pool, WAITS_SUBSCRIPTION).await.unwrap() < head(&pool).await);
    sqlx::query("ROLLBACK").execute(&mut *holder).await.unwrap();
    settle(&pool).await;

    // The matcher's first batch starts after its checkpoint and reads the event.
    let mut tx = store
        .begin_subscription(WAITS_SUBSCRIPTION, t0())
        .await
        .unwrap()
        .unwrap();
    let events = tx.read_batch(10).await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].aggregate_id, "pay-1");
    assert_eq!(tx.wake_waits(&events[0]).await.unwrap(), 1);
    tx.commit().await.unwrap();
    assert_eq!(status(&store, id).await, WorkflowStatus::Ready);
}
