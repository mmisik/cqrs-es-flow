//! Logical restores (review round 3, P1): data copied from another cluster carries that
//! cluster's transaction ids. A new event would sort before the restored checkpoints and the
//! subscriptions would read nothing, silently. The store now refuses to read and the log refuses
//! new rows (`FLW03`) until `rebase_after_logical_restore` rewrote the ids, keeping the log's
//! order, every checkpoint and every boundary snapshot.
//!
//! A restore into a cluster whose counter is lower is simulated by moving every stored id
//! `SHIFT` into the future, which is what such a restore looks like from the new cluster.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use chrono::Utc;
use common::*;
use cqrs_es_flow::FlowError;
use cqrs_es_flow::log::LogPosition;
use cqrs_es_flow::store::FlowStore;
use postgres_es_flow::{RebaseReport, rebase_after_logical_restore, restored_from_another_cluster};
use sqlx::PgPool;
use uuid::Uuid;

const SHIFT: i64 = 1_000_000_000;

/// Moves the log, command ledger, checkpoints and boundary snapshots `SHIFT` ahead.
async fn arrive_from_a_cluster_ahead(pool: &PgPool) {
    let shift = |col: &str| format!("({col}::text::numeric + {SHIFT})::text::xid8");
    let snap = |col: &str| {
        format!(
            "format('%s:%s:%s', {xmin}, {xmax},
                    coalesce((SELECT string_agg({x}::text, ',' ORDER BY x)
                                FROM pg_snapshot_xip({col}) AS x), ''))::pg_snapshot",
            xmin = shift(&format!("pg_snapshot_xmin({col})")),
            xmax = shift(&format!("pg_snapshot_xmax({col})")),
            x = shift("x"),
        )
    };
    for sql in [
        format!("UPDATE flow_log SET tx = {}", shift("tx")),
        format!("UPDATE flow_commands SET tx = {}", shift("tx")),
        format!(
            "UPDATE flow_checkpoints SET tx = {} WHERE tx <> '0'",
            shift("tx")
        ),
        format!(
            "UPDATE flow_sagas SET claim_snapshot = {} WHERE claim_snapshot IS NOT NULL",
            snap("claim_snapshot")
        ),
        format!(
            "UPDATE flow_waits SET after_snapshot = {} WHERE after_snapshot IS NOT NULL",
            snap("after_snapshot")
        ),
    ] {
        sqlx::query(&sql).execute(pool).await.unwrap();
    }
}

/// The log in reading order, as (aggregate id, sequence).
async fn log_order(pool: &PgPool) -> Vec<(String, i64)> {
    sqlx::query_as("SELECT aggregate_id, sequence FROM flow_log ORDER BY tx, position")
        .fetch_all(pool)
        .await
        .unwrap()
}

/// Reads and commits events of subscription `name` until `n` arrived (an event is readable once
/// it is below every open transaction, and other tests share the cluster); returns them.
async fn consume(
    store: &postgres_es_flow::PgFlowStore,
    name: &str,
    n: usize,
) -> Vec<(String, i64)> {
    let mut got = Vec::new();
    let started = std::time::Instant::now();
    while got.len() < n {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "{name}: {got:?} of {n}"
        );
        let mut tx = store
            .begin_subscription(name, Utc::now())
            .await
            .unwrap()
            .expect("not blocked");
        let events = tx.read_batch(n - got.len()).await.unwrap();
        if let Some(last) = events.last() {
            tx.advance(last.position).await.unwrap();
        }
        tx.commit().await.unwrap();
        got.extend(
            events
                .into_iter()
                .map(|e| (e.aggregate_id, i64::try_from(e.sequence).unwrap())),
        );
        if got.len() < n {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    got
}

fn sqlstate(err: &sqlx::Error) -> Option<String> {
    err.as_database_error()
        .and_then(|d| d.code())
        .map(|c| c.into_owned())
}

const COMMAND_BATCH: &str = r#"
    INSERT INTO events
    SELECT 'T', 'a', n, 'Added', '1', '{}', json_build_object('flow.command_id', $1::text)
      FROM generate_series($2::bigint, $2::bigint + 1) AS n"#;

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn restored_command_cannot_reuse_the_retrying_transactions_id(pool: PgPool) {
    setup(&pool).await;
    sqlx::query(COMMAND_BATCH)
        .bind("original")
        .bind(1_i64)
        .execute(&pool)
        .await
        .unwrap();
    arrive_from_a_cluster_ahead(&pool).await;

    // Reserve the exact destination xid instead of guessing the cluster's next xid while
    // concurrent tests allocate them. READ COMMITTED sees the completed restore on retry.
    let mut retry = pool.begin().await.unwrap();
    let xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *retry)
        .await
        .unwrap();
    sqlx::query("UPDATE flow_commands SET tx = $1::text::xid8")
        .bind(xid)
        .execute(&pool)
        .await
        .unwrap();
    let report = rebase_after_logical_restore(&pool).await.unwrap();
    assert_eq!(report.rows, 2);
    let err = sqlx::query(COMMAND_BATCH)
        .bind("original")
        .bind(3_i64)
        .execute(&mut *retry)
        .await
        .unwrap_err();
    assert_eq!(sqlstate(&err).as_deref(), Some("FLW01"));
    retry.rollback().await.unwrap();

    // A genuinely new command may still insert several events with one command ID.
    sqlx::query(COMMAND_BATCH)
        .bind("new")
        .bind(3_i64)
        .execute(&pool)
        .await
        .unwrap();
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events), (SELECT count(*) FROM flow_log),
                (SELECT count(*) FROM flow_commands)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(counts, (4, 4, 2));
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn finish_repairs_a_future_command_id_even_without_log_work(pool: PgPool) {
    setup(&pool).await;
    sqlx::query(COMMAND_BATCH)
        .bind("original")
        .bind(1_i64)
        .execute(&pool)
        .await
        .unwrap();
    // An earlier version already rebased the log. Only the ledger is still foreign.
    sqlx::query("UPDATE flow_commands SET tx = (tx::text::bigint + $1)::text::xid8")
        .bind(SHIFT)
        .execute(&pool)
        .await
        .unwrap();
    let before = sqlx::query_scalar::<_, String>("SELECT recorded_at::text FROM flow_commands")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT flow_rebase_finish()")
        .execute(&pool)
        .await
        .unwrap();
    let ledger = "SELECT tx::text, recorded_at::text, xmin::text FROM flow_commands";
    let repaired: (String, String, String) = sqlx::query_as(ledger).fetch_one(&pool).await.unwrap();
    assert_eq!(repaired.0, "0");
    assert_eq!(repaired.1, before);
    assert_eq!(
        rebase_after_logical_restore(&pool).await.unwrap(),
        RebaseReport::default()
    );
    let again: (String, String, String) = sqlx::query_as(ledger).fetch_one(&pool).await.unwrap();
    assert_eq!(again, repaired);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_restored_log_is_refused_until_rebased_then_resumes_where_it_was(pool: PgPool) {
    setup(&pool).await;
    let store = store(&pool);
    append(&pool, "T", "a", 3, None).await.unwrap();
    append(&pool, "T", "b", 2, None).await.unwrap();
    append(&pool, "T", "a", 1, None).await.unwrap();
    assert_eq!(consume(&store, "s", 3).await.len(), 3);
    let before = log_order(&pool).await;

    arrive_from_a_cluster_ahead(&pool).await;
    assert!(restored_from_another_cluster(&pool).await.unwrap());

    // Before: the new event sorted before the checkpoint, and the subscription read nothing.
    // Now the read is refused with the way out in the message...
    let err = store
        .begin_subscription("s", Utc::now())
        .await
        .err()
        .expect("refused");
    assert!(
        matches!(&err, FlowError::Invalid(m) if m.contains("rebase_after_logical_restore")),
        "{err:?}"
    );
    // ...a brand-new subscription too (the log itself is from the future)...
    assert!(store.begin_subscription("new", Utc::now()).await.is_err());
    // ...and so is the write.
    let err = append(&pool, "T", "c", 1, None).await.unwrap_err();
    assert_eq!(sqlstate(&err).as_deref(), Some("FLW03"), "{err:?}");

    let report = rebase_after_logical_restore(&pool).await.unwrap();
    assert_eq!(report.rows, 6);
    assert_eq!(report.transactions, 1, "no snapshot tells the rows apart");
    assert_eq!(
        report.checkpoints, 2,
        "`s`, and `new` (created by the refused begin)"
    );
    assert!(!restored_from_another_cluster(&pool).await.unwrap());
    assert_eq!(log_order(&pool).await, before, "the log keeps its order");
    assert_eq!(
        rebase_after_logical_restore(&pool).await.unwrap(),
        RebaseReport::default(),
        "a second run has nothing to do"
    );

    append(&pool, "T", "c", 1, None).await.unwrap();
    assert_eq!(
        consume(&store, "s", 4).await,
        [
            ("b".into(), 1),
            ("b".into(), 2),
            ("a".into(), 4),
            ("c".into(), 1)
        ],
        "the rest of the restored log, then the new event"
    );
    assert_eq!(
        consume(&store, "new", 7).await.len(),
        7,
        "a new one reads it all"
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn boundary_snapshots_keep_seeing_exactly_the_same_events(pool: PgPool) {
    setup(&pool).await;
    // Four writer transactions t1 < t2 < t3 < t4, one event each.
    for id in ["t1", "t2", "t3", "t4"] {
        append(&pool, "T", id, 1, None).await.unwrap();
    }
    let txs: Vec<String> = sqlx::query_scalar("SELECT tx::text FROM flow_log ORDER BY tx")
        .fetch_all(&pool)
        .await
        .unwrap();
    // A boundary that saw t1 and t3, but not t2 (in progress) or t4 (after it).
    let snapshot = format!("{}:{}:{}", txs[1], txs[3], txs[1]);
    let (instance, waiting) = (Uuid::new_v4(), Uuid::new_v4());
    for id in [instance, waiting] {
        sqlx::query(
            "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status,
                                     claim_snapshot)
             VALUES ($1, 'w', 'S', '{}', 'S', '{}', 'running', $2::pg_snapshot)",
        )
        .bind(id)
        .bind(&snapshot)
        .execute(&pool)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO flow_waits (instance_id, aggregate_type, aggregate_id, transition,
                                 after_snapshot)
         VALUES ($1, 'T', 't2', 0, $2::pg_snapshot)",
    )
    .bind(waiting)
    .bind(&snapshot)
    .execute(&pool)
    .await
    .unwrap();
    let seen = |sql: &'static str, id: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_as::<_, (String, bool)>(sql)
                .bind(id)
                .fetch_all(&pool)
                .await
                .unwrap()
        }
    };
    const CLAIM: &str = "SELECT l.aggregate_id, pg_visible_in_snapshot(l.tx, s.claim_snapshot)
                           FROM flow_log l, flow_sagas s WHERE s.id = $1
                          ORDER BY l.tx, l.position";
    const WAIT: &str = "SELECT l.aggregate_id, pg_visible_in_snapshot(l.tx, w.after_snapshot)
                          FROM flow_log l, flow_waits w WHERE w.instance_id = $1
                         ORDER BY l.tx, l.position";
    let expected: Vec<(String, bool)> = [("t1", true), ("t2", false), ("t3", true), ("t4", false)]
        .into_iter()
        .map(|(id, v)| (id.to_owned(), v))
        .collect();
    assert_eq!(seen(CLAIM, instance).await, expected);

    arrive_from_a_cluster_ahead(&pool).await;
    assert_eq!(
        seen(CLAIM, instance).await,
        expected,
        "the shift keeps visibility"
    );

    // An interrupted run: the work list and one group are done, then the run stops.
    let rows: i64 = sqlx::query_scalar("SELECT flow_rebase_prepare()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(rows, 4);
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT flow_rebase_step()")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    let err = sqlx::query("SELECT flow_rebase_finish()")
        .execute(&pool)
        .await
        .unwrap_err();
    assert_eq!(
        sqlstate(&err).as_deref(),
        Some("55000"),
        "finish refuses a partial rewrite"
    );

    let report = rebase_after_logical_restore(&pool).await.unwrap();
    assert_eq!(report.rows, 3, "the rows left by the interrupted run");
    assert_eq!(
        report.transactions, 3,
        "t1 | t2 | t3 | t4 are told apart by the snapshot: four groups, one done before"
    );
    assert!(!restored_from_another_cluster(&pool).await.unwrap());
    assert_eq!(seen(CLAIM, instance).await, expected, "the claim boundary");
    assert_eq!(seen(CLAIM, waiting).await, expected);
    assert_eq!(seen(WAIT, waiting).await, expected, "the wait boundary");

    // An event written after the rebase is after every boundary.
    append(&pool, "T", "t5", 1, None).await.unwrap();
    let after = seen(CLAIM, instance).await;
    assert_eq!(after.last(), Some(&("t5".to_owned(), false)), "{after:?}");
    assert_eq!(
        seen(WAIT, waiting).await.last(),
        Some(&("t5".to_owned(), false))
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn restored_checkpoints_without_their_log_restart_from_the_beginning(pool: PgPool) {
    setup(&pool).await;
    let store = store(&pool);
    append(&pool, "T", "a", 2, None).await.unwrap();
    assert_eq!(consume(&store, "s", 2).await.len(), 2);
    arrive_from_a_cluster_ahead(&pool).await;
    // The checkpoints came along, the log did not (it is rebuilt by a backfill).
    sqlx::query("DELETE FROM flow_log")
        .execute(&pool)
        .await
        .unwrap();
    assert!(restored_from_another_cluster(&pool).await.unwrap());
    let err = store
        .begin_subscription("s", Utc::now())
        .await
        .err()
        .expect("refused");
    assert!(matches!(err, FlowError::Invalid(_)), "{err:?}");
    let err = append(&pool, "T", "b", 1, None).await.unwrap_err();
    assert_eq!(sqlstate(&err).as_deref(), Some("FLW03"), "{err:?}");

    let report = rebase_after_logical_restore(&pool).await.unwrap();
    assert_eq!((report.rows, report.checkpoints), (0, 1));
    let info = store.subscription("s").await.unwrap().unwrap();
    assert_eq!(info.position, LogPosition::START);
}

/// Review round 4, P1: the due queue is gated like the subscriptions. Before, `claim_due` handed
/// out a workflow on a restored database whose subscriptions were refused, so a worker started
/// early ran a step (with its side effects) against pre-rebase state. Now nothing is claimed from
/// the restore until the rebase has finished, including while it is half done.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn no_due_work_is_claimed_until_the_rebase_has_finished(pool: PgPool) {
    use cqrs_es_flow::store::DueRoutes;
    setup(&pool).await;
    let store = store(&pool);
    for id in ["t1", "t2"] {
        append(&pool, "T", id, 1, None).await.unwrap();
    }
    let txs: Vec<String> = sqlx::query_scalar("SELECT tx::text FROM flow_log ORDER BY tx")
        .fetch_all(&pool)
        .await
        .unwrap();
    // A due workflow whose boundary tells t1 and t2 apart (two groups: the rebase takes two
    // transactions, so there is a half-done state).
    let due = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status, run_at,
                                 claim_snapshot)
         VALUES ($1, 'w', 'S', '{}', 'S', '{}', 'ready', now() - interval '1 hour',
                 $2::pg_snapshot)",
    )
    .bind(due)
    .bind(format!("{}:{}:", txs[1], txs[1]))
    .execute(&pool)
    .await
    .unwrap();
    arrive_from_a_cluster_ahead(&pool).await;
    let routes = DueRoutes::any();
    let claim = || store.claim_due(Utc::now(), 10, std::time::Duration::from_secs(60), &routes);
    let refused = |what: &str, result: Result<Vec<cqrs_es_flow::store::DueItem>, FlowError>| {
        let err = result.err().unwrap_or_else(|| panic!("{what}: claimed"));
        assert!(
            matches!(&err, FlowError::Invalid(m) if m.contains("rebase_after_logical_restore")),
            "{what}: {err:?}"
        );
    };

    refused("restored", claim().await);
    sqlx::query("SELECT flow_rebase_prepare()")
        .execute(&pool)
        .await
        .unwrap();
    refused("work list built", claim().await);
    sqlx::query("SELECT flow_rebase_step()")
        .execute(&pool)
        .await
        .unwrap();
    refused("one group of two rewritten", claim().await);
    assert!(store.begin_subscription("s", Utc::now()).await.is_err());
    sqlx::query("SELECT flow_rebase_step()")
        .execute(&pool)
        .await
        .unwrap();
    // Every row is rewritten, but the checkpoints and boundaries are not yet: still closed.
    refused("all groups rewritten, not finished", claim().await);
    assert!(store.begin_subscription("s", Utc::now()).await.is_err());
    let err = append(&pool, "T", "t2", 1, None).await.unwrap_err();
    assert_eq!(sqlstate(&err).as_deref(), Some("FLW03"), "{err:?}");

    rebase_after_logical_restore(&pool).await.unwrap();
    append(&pool, "T", "t2", 1, None).await.unwrap();
    let items = claim().await.unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
    assert!(
        store
            .begin_subscription("s", Utc::now())
            .await
            .unwrap()
            .is_some()
    );
}
