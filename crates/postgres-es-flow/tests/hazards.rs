//! Ordering hazards against the real store and worker: late commits, the early-xid writer,
//! `strict_order`, missing predecessors.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::Duration;

use common::*;
use cqrs_es_flow::{FlowError, Worker};
use postgres_es_flow::CaptureOptions;
use sqlx::PgPool;

fn worker(pool: &PgPool) -> Worker {
    Worker::builder(store(pool))
        .event_handler(SinkEventHandler::<Sink>::new("c"))
        .build()
        .unwrap()
}

/// `run_once` until the sink holds `expected` rows. Other tests on the cluster may hold an xid
/// open and delay visibility (xmin is cluster-wide), never correctness.
async fn pump_to(rt: &Worker, pool: &PgPool, expected: i64) {
    eventually("sink rows", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        sink_count(pool, "sink").await >= expected
    })
    .await;
}

/// `run_once` until subscription `sink` is parked.
async fn pump_until_parked(rt: &Worker) {
    eventually("subscription parks", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        rt.store()
            .subscription("sink")
            .await
            .unwrap()
            .is_some_and(|i| i.parked)
    })
    .await;
}

/// Tx A inserts first (lower xid) and commits last; tx B commits first. A reader that
/// checkpoints on position would skip A forever. This one hides B until A is done.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn late_commit_is_not_skipped(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "warm", 40, None).await.unwrap();
    let rt = worker(&pool);
    pump_to(&rt, &pool, 40).await;

    let mut a = pool.begin().await.unwrap();
    insert_event(&mut a, "Acct", "A", 1).await.unwrap();
    let mut b = pool.begin().await.unwrap();
    insert_event(&mut b, "Acct", "B", 1).await.unwrap();
    b.commit().await.unwrap();

    // B is committed and A is not: A's xid holds xmin, B stays hidden.
    for _ in 0..3 {
        rt.run_once().await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(sink_count(&pool, "sink").await, 40, "B must not overtake A");

    a.commit().await.unwrap();
    pump_to(&rt, &pool, 42).await;
    let order: Vec<String> = sqlx::query_scalar(
        "SELECT aggregate_id FROM sink WHERE aggregate_id IN ('A', 'B') ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(order, ["A", "B"]);
    DeliveryReport::load(&pool, "sink")
        .await
        .assert_exactly_once_in_order(42);
}

/// T1 gets its xid early, T2 (later xid) writes A#1 and commits, then T1 writes A#2 under the
/// LOWER xid. `(tx, position)` order puts A#2 first. The guard delivers the safe prefix, then
/// parks the subscription immediately (no retries), checkpoint just before the offender.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn early_xid_writer_parks_immediately_after_safe_prefix(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "warm", 3, None).await.unwrap();

    let mut t1 = pool.begin().await.unwrap();
    let x1: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *t1)
        .await
        .unwrap();
    append(&pool, "Acct", "A", 1, None).await.unwrap(); // T2: A#1, later xid
    insert_event(&mut t1, "Acct", "A", 2).await.unwrap();
    t1.commit().await.unwrap();
    let a2_tx: String = sqlx::query_scalar(
        "SELECT tx::text FROM flow_log WHERE aggregate_id = 'A' AND sequence = 2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(a2_tx, x1);
    let warm_head: (String, i64) = sqlx::query_as(
        "SELECT l.tx::text, l.position FROM flow_log l WHERE aggregate_id = 'warm' ORDER BY l.tx DESC, l.position DESC LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    let rt = worker(&pool);
    pump_until_parked(&rt).await;

    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(info.parked);
    assert_eq!(info.attempts, 1, "parked at once, no retry budget spent");
    assert!(
        info.last_error.as_deref().is_some_and(
            |e| e.contains("Acct sequence 2") && e.contains("sorts before its predecessor")
        ),
        // The message names the offending row by aggregate type and sequence, never by
        // aggregate id: ids are subject-linked and this text
        // lands in logs as well as `flow_checkpoints.last_error`.
        "{:?}",
        info.last_error
    );
    assert_eq!(
        (info.position.tx.to_string(), info.position.position),
        warm_head,
        "checkpoint is the last safe event, not past the offender"
    );
    assert_eq!(sink_count(&pool, "sink").await, 3, "safe prefix delivered");
    let parked_at: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT parked_at FROM flow_checkpoints WHERE name = 'sink'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(parked_at.is_some());

    // Parked is sticky; nothing more is delivered.
    rt.run_once().await.unwrap();
    assert_eq!(sink_count(&pool, "sink").await, 3);

    // The SPI reports the violation to the caller when no safe prefix remains.
    rt.store().resume_subscription("sink").await.unwrap();
    let mut tx = rt
        .store()
        .begin_subscription("sink", chrono::Utc::now())
        .await
        .unwrap()
        .expect("resumed");
    match tx.read_batch(100).await {
        // Type + sequence, never the aggregate id (see the parked-error assertion above).
        Err(FlowError::OrderingViolation(m)) => assert!(m.contains("Acct sequence 2"), "{m}"),
        other => panic!("expected OrderingViolation, got {other:?}"),
    }
    tx.rollback().await.unwrap();

    // Resuming does not fix the cause: it parks again at once.
    pump_until_parked(&rt).await;
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(info.parked);
    assert_eq!(info.attempts, 1);
    assert_eq!(sink_count(&pool, "sink").await, 3);
}

/// `strict_order` turns the same hazard into a retryable 40001 for the writer; the retry gets a
/// fresh xid and everything is delivered in order.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn strict_order_rejects_early_xid_writer_with_40001(pool: PgPool) {
    setup_with(&pool, CaptureOptions::default().with_strict_order(true)).await;
    let mut t1 = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *t1)
        .await
        .unwrap();
    append(&pool, "Acct", "A", 1, None).await.unwrap();
    let err = insert_event(&mut t1, "Acct", "A", 2).await.unwrap_err();
    let code = err.as_database_error().and_then(|d| d.code());
    assert_eq!(code.as_deref(), Some("40001"), "{err}");
    drop(t1);

    append(&pool, "Acct", "A", 1, None).await.unwrap(); // the retry: A#2 with a fresh xid
    let rt = worker(&pool);
    pump_to(&rt, &pool, 2).await;
    DeliveryReport::load(&pool, "sink")
        .await
        .assert_exactly_once_in_order(2);
    assert!(
        !rt.store()
            .subscription("sink")
            .await
            .unwrap()
            .unwrap()
            .parked
    );
}

/// A row whose predecessor is not in the log (deleted, or installed without backfill) parks too.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn missing_predecessor_parks(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "A", 2, None).await.unwrap();
    sqlx::query("DELETE FROM flow_log WHERE aggregate_id = 'A' AND sequence = 1")
        .execute(&pool)
        .await
        .unwrap();
    let rt = worker(&pool);
    pump_until_parked(&rt).await;
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(info.last_error.unwrap().contains("no predecessor"));
    assert_eq!(sink_count(&pool, "sink").await, 0);
}

/// The cursor compares xids numerically (a text comparison would put "10" before "9").
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn log_is_read_in_numeric_xid_order(pool: PgPool) {
    setup(&pool).await;
    sqlx::query(
        "INSERT INTO flow_log (tx, aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('100', 'T', 'c', 1, 'E', '1', '{}', '{}'),
                ('10',  'T', 'b', 1, 'E', '1', '{}', '{}'),
                ('9',   'T', 'a', 1, 'E', '1', '{}', '{}')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let rt = worker(&pool);
    pump_to(&rt, &pool, 3).await;
    let order: Vec<String> = sqlx::query_scalar("SELECT aggregate_id FROM sink ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(order, ["a", "b", "c"]);
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert_eq!(info.position.tx, 100);
}
