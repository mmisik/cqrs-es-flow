//! Ordering hazards: the classic skipped-position bug, xid-vs-commit order,
//! the early-xid per-aggregate reorder, and xmin hold-back.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]

mod common;

use std::time::{Duration, Instant};

use common::{
    ADMIN_URL, SinkHandler, TestDb, append, delivery_report, is_serialization_failure, setup,
    sink_count,
};
use log_gate::guard::OrderingViolation;
use log_gate::reader::{read_all_tx_order, read_batch, read_naive};
use log_gate::{
    BatchOutcome, CaptureOptions, Cursor, FlowError, Handler, LogEvent, Subscription,
    SubscriptionConfig,
};
use sqlx::{Connection, PgConnection, PgPool};

/// Calls `run_once` until `subscription`'s sink holds `expected` rows.
/// Tolerates idle rounds: other tests (and other databases on the cluster) may
/// hold an xid open and delay visibility, never correctness.
async fn drain<H: Handler>(sub: &Subscription, handler: &mut H, pool: &PgPool, expected: i64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while sink_count(pool, sub.name()).await < expected {
        assert!(Instant::now() < deadline, "drain timed out");
        match sub.run_once(handler).await.unwrap() {
            BatchOutcome::Delivered { .. } => {}
            BatchOutcome::Idle | BatchOutcome::Contended => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

/// Calls `run_once` until it does something other than idle.
async fn next_outcome<H: Handler>(
    sub: &Subscription,
    handler: &mut H,
) -> Result<BatchOutcome, FlowError> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match sub.run_once(handler).await {
            Ok(BatchOutcome::Idle | BatchOutcome::Contended) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            other => return other,
        }
    }
}

async fn insert_one(conn: &mut PgConnection, agg: &str, seq: i64) {
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('Acct', $1, $2, 'Appended', '1.0', '{}', '{}')",
    )
    .bind(agg)
    .bind(seq)
    .execute(conn)
    .await
    .unwrap();
}

async fn position_of(conn: &mut PgConnection, agg: &str, seq: i64) -> (i64, u64) {
    let (p, tx): (i64, String) = sqlx::query_as(
        "SELECT position, tx::text FROM flow_log WHERE aggregate_id = $1 AND sequence = $2",
    )
    .bind(agg)
    .bind(seq)
    .fetch_one(conn)
    .await
    .unwrap();
    (p, tx.parse().unwrap())
}

/// Tx A takes position 41 and commits late; tx B takes 42 and commits first.
/// `position > last` skips 41 forever; the (tx, position) / xmin reader does
/// not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn classic_late_commit_naive_skips_ours_does_not() {
    let db = TestDb::new("classic", 10).await;
    let pool = db.pool.clone();
    setup(&pool, "events", CaptureOptions::default()).await;
    append(&pool, "events", "Acct", "warmup", 40, None)
        .await
        .unwrap();

    let sub = Subscription::new(pool.clone(), "ours", SubscriptionConfig::default())
        .await
        .unwrap();
    let mut handler = SinkHandler::new("ours", "c");
    drain(&sub, &mut handler, &pool, 40).await;

    let mut a = pool.begin().await.unwrap();
    insert_one(&mut a, "A", 1).await;
    let (pos_a, tx_a) = position_of(&mut a, "A", 1).await;
    let mut b = pool.begin().await.unwrap();
    insert_one(&mut b, "B", 1).await;
    let (pos_b, tx_b) = position_of(&mut b, "B", 1).await;
    b.commit().await.unwrap();
    assert_eq!((pos_a, pos_b), (41, 42));
    assert!(tx_a < tx_b);

    // Naive reader runs while A is still open.
    let mut conn = pool.acquire().await.unwrap();
    let first = read_naive(&mut conn, 40, 100).await.unwrap();
    let naive_seen: Vec<i64> = first.iter().map(|e| e.position).collect();
    assert_eq!(
        naive_seen,
        vec![42],
        "naive sees B (42) but not uncommitted A (41)"
    );
    let naive_last = 42;

    // Ours runs while A is still open: B is invisible to it too, because A's
    // xid holds the snapshot xmin at or below tx_a < tx_b.
    assert_eq!(
        sub.run_once(&mut handler).await.unwrap(),
        BatchOutcome::Idle
    );
    assert_eq!(sink_count(&pool, "ours").await, 40);

    a.commit().await.unwrap();

    let second = read_naive(&mut conn, naive_last, 100).await.unwrap();
    assert!(
        second.is_empty(),
        "naive reader never sees position 41: SKIPPED"
    );
    println!("naive reader delivered positions {naive_seen:?} then {second:?}: position 41 lost");

    drain(&sub, &mut handler, &pool, 42).await;
    let delivered: Vec<i64> = sqlx::query_scalar(
        "SELECT position FROM sink WHERE subscription = 'ours' AND position > 40 ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(delivered, vec![41, 42]);
    println!("(tx, position) reader delivered {delivered:?}");
    drop(conn);
    db.drop_db().await;
}

/// `ORDER BY tx` must be numeric xid8 order, not text order ("10" < "9").
#[tokio::test]
async fn reader_orders_by_xid_numerically() {
    let db = TestDb::new("xidorder", 4).await;
    let pool = db.pool.clone();
    setup(&pool, "events", CaptureOptions::default()).await;
    sqlx::query(
        "INSERT INTO flow_log (tx, aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('100', 'T', 'c', 1, 'E', '1', '{}', '{}'),
                ('10',  'T', 'b', 1, 'E', '1', '{}', '{}'),
                ('9',   'T', 'a', 1, 'E', '1', '{}', '{}')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut conn = pool.acquire().await.unwrap();
    let all = read_batch(&mut conn, Cursor::default(), 10).await.unwrap();
    let txs: Vec<u64> = all.iter().map(|e| e.tx).collect();
    assert_eq!(txs, vec![9, 10, 100]);
    let after = read_batch(&mut conn, all[0].cursor(), 10).await.unwrap();
    let txs: Vec<u64> = after.iter().map(|e| e.tx).collect();
    assert_eq!(txs, vec![10, 100]);
    drop(conn);
    db.drop_db().await;
}

/// THE xid-ordering hazard. T1 acquires its xid early, T2 (later xid) writes
/// A#1 and commits, then T1 reads A and writes A#2. In (tx, position) order
/// A#2 comes BEFORE A#1. Unguarded delivery silently reorders; the guard parks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn early_xid_reorders_aggregate_guard_parks() {
    let db = TestDb::new("earlyxid", 10).await;
    let pool = db.pool.clone();
    setup(&pool, "events", CaptureOptions::default()).await;

    let mut t1 = pool.begin().await.unwrap();
    let x1: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *t1)
        .await
        .unwrap();
    append(&pool, "events", "Acct", "A", 1, None).await.unwrap(); // T2: A#1
    let seq: i64 = sqlx::query_scalar(
        "SELECT coalesce(max(sequence), 0) FROM events WHERE aggregate_type = 'Acct' AND aggregate_id = 'A'",
    )
    .fetch_one(&mut *t1)
    .await
    .unwrap();
    assert_eq!(seq, 1, "T1 sees T2's committed A#1 (READ COMMITTED)");
    insert_one(&mut t1, "A", 2).await;
    t1.commit().await.unwrap();

    let mut conn = pool.acquire().await.unwrap();
    let (pos1, tx1) = position_of(&mut conn, "A", 1).await;
    let (pos2, tx2) = position_of(&mut conn, "A", 2).await;
    assert_eq!(tx2.to_string(), x1);
    assert!(tx2 < tx1 && pos1 < pos2);
    let order: Vec<i64> = read_all_tx_order(&mut conn)
        .await
        .unwrap()
        .iter()
        .map(|e| e.sequence)
        .collect();
    assert_eq!(
        order,
        vec![2, 1],
        "(tx, position) order puts A#2 before A#1"
    );
    println!(
        "A#1 at (tx {tx1}, pos {pos1}), A#2 at (tx {tx2}, pos {pos2}): log order delivers A#2 first"
    );
    drop(conn);

    // Unguarded: silently reorders.
    let unguarded = Subscription::new(
        pool.clone(),
        "unguarded",
        SubscriptionConfig {
            ordering_guard: false,
            ..SubscriptionConfig::default()
        },
    )
    .await
    .unwrap();
    drain(
        &unguarded,
        &mut SinkHandler::new("unguarded", "u"),
        &pool,
        2,
    )
    .await;
    let report = delivery_report(&pool, "events", "unguarded").await;
    assert_eq!(report.order_violations, 2, "unguarded delivered A#2, A#1");

    // Guarded: parks, delivers nothing, checkpoint untouched.
    let guarded = Subscription::new(pool.clone(), "guarded", SubscriptionConfig::default())
        .await
        .unwrap();
    let mut handler = SinkHandler::new("guarded", "g");
    let err = next_outcome(&guarded, &mut handler).await.unwrap_err();
    println!("guarded subscription: {err}");
    match err {
        FlowError::Parked {
            violation:
                OrderingViolation::OutOfOrder {
                    sequence,
                    at,
                    predecessor_at,
                    ..
                },
            ..
        } => {
            assert_eq!(sequence, 2);
            assert_eq!(
                at,
                Cursor {
                    tx: tx2,
                    position: pos2
                }
            );
            assert_eq!(
                predecessor_at,
                Cursor {
                    tx: tx1,
                    position: pos1
                }
            );
        }
        other => panic!("expected Parked/OutOfOrder, got {other:?}"),
    }
    assert_eq!(sink_count(&pool, "guarded").await, 0);
    assert_eq!(guarded.checkpoint().await.unwrap(), Cursor::default());
    // Parking is sticky: the next attempt parks again rather than skipping.
    assert!(matches!(
        guarded.run_once(&mut handler).await,
        Err(FlowError::Parked { .. })
    ));
    db.drop_db().await;
}

/// With `strict_order` the trigger refuses T1's insert (SQLSTATE 40001), the
/// writer retries with a fresh xid, and the log order is correct.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_order_trigger_rejects_early_xid_writer() {
    let db = TestDb::new("strict", 10).await;
    let pool = db.pool.clone();
    setup(
        &pool,
        "events",
        CaptureOptions {
            strict_order: true,
            ..CaptureOptions::default()
        },
    )
    .await;

    let mut t1 = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *t1)
        .await
        .unwrap();
    append(&pool, "events", "Acct", "A", 1, None).await.unwrap();
    let err = sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('Acct', 'A', 2, 'Appended', '1.0', '{}', '{}')",
    )
    .execute(&mut *t1)
    .await
    .unwrap_err();
    assert!(is_serialization_failure(&err), "{err}");
    println!("strict_order rejected early-xid writer: {err}");
    t1.rollback().await.unwrap();
    append(&pool, "events", "Acct", "A", 1, None).await.unwrap(); // retry -> A#2

    let sub = Subscription::new(pool.clone(), "s", SubscriptionConfig::default())
        .await
        .unwrap();
    drain(&sub, &mut SinkHandler::new("s", "c"), &pool, 2).await;
    delivery_report(&pool, "events", "s")
        .await
        .assert_exactly_once_in_order(2);
    db.drop_db().await;
}

/// A consumer that appends events inside its checkpoint transaction (a
/// process manager / saga) already holds an xid (the checkpoint FOR UPDATE),
/// so it is an early-xid writer: a concurrent writer can slip a predecessor in
/// under a later xid.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consumer_appending_in_checkpoint_tx_is_an_early_xid_writer() {
    struct Saga {
        pool: PgPool,
    }
    impl Handler for Saga {
        async fn handle(
            &mut self,
            conn: &mut PgConnection,
            _batch: &[LogEvent],
        ) -> Result<(), log_gate::subscription::BoxError> {
            // Our xid was assigned by SELECT ... FOR UPDATE. A concurrent
            // writer now commits Target#1 under a later xid ...
            append(&self.pool, "events", "Acct", "Target", 1, None).await?;
            // ... and we read Target (seeing #1) and append Target#2.
            let seq: i64 = sqlx::query_scalar(
                "SELECT coalesce(max(sequence), 0) FROM events WHERE aggregate_type = 'Acct' AND aggregate_id = 'Target'",
            )
            .fetch_one(&mut *conn)
            .await?;
            sqlx::query(
                "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
                 VALUES ('Acct', 'Target', $1, 'Appended', '1.0', '{}', '{}')",
            )
            .bind(seq + 1)
            .execute(&mut *conn)
            .await?;
            Ok(())
        }
    }

    let db = TestDb::new("saga", 10).await;
    let pool = db.pool.clone();
    setup(&pool, "events", CaptureOptions::default()).await;
    append(&pool, "events", "Acct", "Trigger", 1, None)
        .await
        .unwrap();
    let saga = Subscription::new(pool.clone(), "saga", SubscriptionConfig::default())
        .await
        .unwrap();
    let mut handler = Saga { pool: pool.clone() };
    assert!(matches!(
        next_outcome(&saga, &mut handler).await.unwrap(),
        BatchOutcome::Delivered { events: 1, .. }
    ));

    let mut conn = pool.acquire().await.unwrap();
    let (_, tx1) = position_of(&mut conn, "Target", 1).await;
    let (_, tx2) = position_of(&mut conn, "Target", 2).await;
    assert!(
        tx2 < tx1,
        "saga's Target#2 logged under an older xid than Target#1"
    );
    drop(conn);
    let downstream = Subscription::new(pool.clone(), "downstream", SubscriptionConfig::default())
        .await
        .unwrap();
    let mut sink = SinkHandler::new("downstream", "d");
    let err = loop {
        match next_outcome(&downstream, &mut sink).await {
            Ok(_) => {}
            Err(e) => break e,
        }
    };
    println!("downstream of an in-transaction saga: {err}");
    assert!(matches!(
        err,
        FlowError::Parked {
            violation: OrderingViolation::OutOfOrder { .. },
            ..
        }
    ));
    db.drop_db().await;
}

/// Any transaction holding an xid ANYWHERE in the cluster (here: another
/// database) holds back the snapshot xmin and therefore every reader. A
/// read-only transaction without an xid does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreign_long_transaction_holds_back_reader() {
    let db = TestDb::new("xminhold", 10).await;
    let pool = db.pool.clone();
    setup(&pool, "events", CaptureOptions::default()).await;
    let sub = Subscription::new(pool.clone(), "s", SubscriptionConfig::default())
        .await
        .unwrap();
    let mut handler = SinkHandler::new("s", "c");

    // Read-only, snapshot-holding transaction elsewhere: no xid, no hold-back.
    let mut ro = PgConnection::connect(ADMIN_URL).await.unwrap();
    sqlx::raw_sql("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM pg_class;")
        .execute(&mut ro)
        .await
        .unwrap();
    append(&pool, "events", "Acct", "A", 3, None).await.unwrap();
    drain(&sub, &mut handler, &pool, 3).await;

    // Write transaction (has an xid) in the ADMIN database, not ours.
    let mut other = PgConnection::connect(ADMIN_URL).await.unwrap();
    sqlx::raw_sql("BEGIN; SELECT pg_current_xact_id();")
        .execute(&mut other)
        .await
        .unwrap();
    append(&pool, "events", "Acct", "A", 2, None).await.unwrap();
    let held = Instant::now();
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(
        sub.run_once(&mut handler).await.unwrap(),
        BatchOutcome::Idle
    );
    assert_eq!(
        sink_count(&pool, "s").await,
        3,
        "held back by a foreign xid"
    );
    sqlx::raw_sql("COMMIT").execute(&mut other).await.unwrap();
    drain(&sub, &mut handler, &pool, 5).await;
    println!(
        "events committed {:?} earlier were invisible while another database held an xid",
        held.elapsed()
    );
    sqlx::raw_sql("COMMIT").execute(&mut ro).await.unwrap();
    db.drop_db().await;
}
