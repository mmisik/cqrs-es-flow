//! The finished-instance prune cannot delete an instance an operator made live again.
//!
//! Regression tests for the prune/operator race (review 2026-11-30, P2-N1): `flow_sagas` rows
//! that left the finished statuses are not pruned, because the prune's batch SELECT takes
//! `FOR NO KEY UPDATE` on every candidate row (migration 4) and `operate` takes `FOR UPDATE`
//! on the instance row. The two statements therefore serialize, and whichever commits first
//! decides the outcome - both outcomes are safe. Each test drives one side deterministically
//! by holding the instance row lock from a second connection while the prune's batch SELECT
//! waits on it (visible in `pg_stat_activity`), then committing the retry.
//!
//! Needs a database (`DATABASE_URL`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use cqrs_es_flow::FlowError;
use cqrs_es_flow::store::{FlowStore, Operation, OperationOutcome, OperatorAction};
use postgres_es_flow::PgFlowStore;
use sqlx::{ConnectOptions, Connection, PgPool};
use uuid::Uuid;

/// An aged `failed` instance with one history row (like a `step.failed` record); returns its id.
async fn aged_failed_instance(pool: &PgPool) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status,
            wake, updated_at, created_at)
         VALUES ($1, 'prune_locking', 'Failed', '{}', 'Start', '{}', 'failed',
            '{\"kind\":\"event\"}', clock_timestamp() - interval '100 days',
            clock_timestamp() - interval '100 days')",
    )
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO flow_history (subject_id, kind) VALUES ($1, 'step.failed')")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    id
}

/// Runs one finished-instances prune batch on its own connection and transaction (a pool
/// connection is not enough: the batch must be the only thing the connection does while the
/// test observes it waiting on the row locks).
async fn one_prune_batch(pool: &PgPool) -> (i64, i64, i64) {
    let url = pool.connect_options().to_url_lossy().to_string();
    let mut conn = sqlx::postgres::PgConnection::connect(&url).await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    let (instances, waits, history) = sqlx::query_as::<_, (i64, i64, i64)>(
        "SELECT instance_rows, wait_rows, history_rows
           FROM flow_prune_finished_instances_step(now() - interval '90 days', 100)",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("prune step");
    tx.commit().await.expect("prune commit");
    (instances, waits, history)
}

/// Waits until at least `want` other backends of this database wait on a lock, then returns.
async fn until_blocked(pool: &PgPool, want: i64) {
    for _ in 0..100 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity
              WHERE datname = current_database()
                AND wait_event_type = 'Lock'
                AND pid <> pg_backend_pid()",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting >= want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no backend was seen waiting on a lock; the deterministic interleave did not happen");
}

/// The prune picked the row and then the operator's `Retry` committed: the prune must skip it.
///
/// Deterministic interleave: an uncommitted transaction takes the instance row (`FOR NO KEY
/// UPDATE`, the lock the prune's batch SELECT wants) and rewrites the row to `ready` - exactly
/// what `operate`'s retry does - while also writing its `operator.retry` history row. The
/// prune's batch SELECT blocks on that lock; on the retry's commit EvalPlanQual re-checks the
/// WHERE clause against the reanimated row: no longer finished, no longer aged - not selected,
/// nothing deleted. (Before migration 4 the prune picked the batch unlocked, the retry slipped
/// in while it was blocked later in the batch, and the prune deleted the live instance and the
/// retry's history row.)
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_retry_committed_mid_batch_keeps_the_instance(pool: PgPool) {
    let id = aged_failed_instance(&pool).await;
    let operation_id = Uuid::new_v4();

    // The "operator retry" as one transaction: locks the instance row, reanimates it, records
    // its history row - uncommitted.
    let mut retry = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE flow_sagas SET status = 'ready', attempts = 0, run_at = clock_timestamp(),
            updated_at = clock_timestamp(), last_error = NULL, claim_token = NULL,
            claimed_until = NULL
         WHERE id = $1",
    )
    .bind(id)
    .execute(&mut *retry)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO flow_history (subject_id, kind, operation_id)
         VALUES ($1, 'operator.retry', $2)",
    )
    .bind(id)
    .bind(operation_id)
    .execute(&mut *retry)
    .await
    .unwrap();

    // The prune runs its batch and blocks on the retry's instance-row lock.
    let prune = tokio::spawn({
        let pool = pool.clone();
        async move { one_prune_batch(&pool).await }
    });
    until_blocked(&pool, 1).await;

    // The retry commits while the prune's batch SELECT is in flight. The prune now re-checks
    // the reanimated row under the lock and must not select it.
    retry.commit().await.unwrap();
    let (instances, waits, history) = prune.await.unwrap();
    assert_eq!(
        (instances, waits, history),
        (0, 0, 0),
        "the prune must have skipped the reanimated row"
    );

    // The instance is live, the retry's history row (and its spent operation id) survived.
    let status: String = sqlx::query_scalar("SELECT status FROM flow_sagas WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "ready");
    let history_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM flow_history WHERE subject_id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        history_rows, 2,
        "the retry's history row survived the prune"
    );
    // The operation id is still spent: a replay through the store is idempotent, not a fresh
    // operation (the prune used to delete the row that proved that).
    let store = PgFlowStore::new(pool.clone());
    let outcome = store
        .operate(
            OperatorAction::new(id, operation_id, Operation::Retry),
            chrono::Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(outcome, OperationOutcome::AlreadyApplied);
}

/// The prune locked the row first: the operator's retry serializes behind it and answers
/// `NotFound` - it cannot silently revive a pruned instance, and its operation id is never
/// consumed.
///
/// Deterministic interleave: a blocker holds the instance's `flow_history` rows, so the prune
/// (which locks the instance row in its batch SELECT first) blocks on the history delete with
/// the instance row already locked. The real `store.operate(Retry)` then waits for that row
/// lock. After the blocker releases, the prune finishes (the instance was finished the whole
/// time), and the retry finds no row: `NotFound`, nothing written. (Before migration 4 the
/// prune took no lock: the retry committed first, then the prune deleted the live instance and
/// the retry's own history row - un-spending the operation id - with no error anywhere.)
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_retry_behind_the_prune_answers_not_found(pool: PgPool) {
    let id = aged_failed_instance(&pool).await;
    let operation_id = Uuid::new_v4();

    // Hold the history rows, so the prune blocks after its batch SELECT locked the instance.
    let mut conn_b = pool.acquire().await.unwrap();
    let mut blocker = conn_b.begin().await.expect("blocker transaction");
    sqlx::query("DELETE FROM flow_history WHERE subject_id = $1")
        .bind(id)
        .execute(&mut *blocker)
        .await
        .unwrap();

    // The prune: locks the instance row, then blocks on the history rows.
    let prune = tokio::spawn({
        let pool = pool.clone();
        async move { one_prune_batch(&pool).await }
    });
    until_blocked(&pool, 1).await;

    // The operator retries through the real path: `operate` takes FOR UPDATE on the instance
    // row and waits for the prune's transaction.
    let store = PgFlowStore::new(pool.clone());
    let operate = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .operate(
                    OperatorAction::new(id, operation_id, Operation::Retry),
                    chrono::Utc::now(),
                )
                .await
        }
    });
    until_blocked(&pool, 2).await;

    // Release the history rows: the prune finishes and commits; the retry wakes behind it.
    blocker.rollback().await.unwrap();
    let (instances, waits, history) = prune.await.unwrap();
    assert_eq!(
        (instances, waits, history),
        (1, 0, 1),
        "the pruned instance"
    );
    let outcome = operate.await.unwrap();
    assert!(
        matches!(outcome, Err(FlowError::NotFound(_))),
        "the retry must answer NotFound behind the prune, got {outcome:?}"
    );

    // Nothing of the instance or the retry is left; the operation id was not consumed.
    let sagas: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_sagas WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(sagas, 0, "the pruned instance is gone");
    let history_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM flow_history WHERE subject_id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(history_rows, 0, "no retry row was ever written");
}
