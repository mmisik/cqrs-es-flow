//! Retention pruning on the real schema: only qualifying rows go (aged ledger rows, aged
//! finished instances with their history), batching and the budget behave, the ledger tradeoff
//! works both directions, and pruning finished instances never touches a live wait.
//!
//! Needs a database (`DATABASE_URL`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::Duration;

use common::*;
use cqrs_es_flow::Worker;
use postgres_es_flow::PruneOptions;
use sqlx::PgPool;
use uuid::Uuid;

// ---- fixtures ----------------------------------------------------------------------------------

async fn scalar(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

async fn instance_count(pool: &PgPool, sql: &str, id: Uuid) -> i64 {
    sqlx::query_scalar(sql)
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// An aged instance of any status with one history row; returns its id.
async fn aged_instance(pool: &PgPool, age: &str, status: &str) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(&format!(
        "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status,
                                 updated_at, created_at)
         VALUES ($1, 'audit', 'WaitNote', '{{}}', 'WaitNote', '{{}}', '{status}',
                 clock_timestamp() - interval '{age}', clock_timestamp() - interval '{age}')"
    ))
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO flow_history (subject_id, kind, at)
         VALUES ($1, 'step.completed', clock_timestamp() - interval '{age}')"
    ))
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
    id
}

async fn aged_command(pool: &PgPool, id: &str, command: &str, age: &str) {
    sqlx::query(&format!(
        "INSERT INTO flow_commands (aggregate_type, aggregate_id, command_id, tx, recorded_at)
         VALUES ('Order', '{id}', '{command}', '0', clock_timestamp() - interval '{age}')"
    ))
    .execute(pool)
    .await
    .unwrap();
}

fn worker(pool: &PgPool) -> Worker {
    Worker::builder(store(pool))
        .event_handler(SinkEventHandler::<Sink>::new("c"))
        .build()
        .unwrap()
}

async fn pump_to(rt: &Worker, pool: &PgPool, expected: i64) {
    eventually("sink rows", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        sink_count(pool, "sink").await >= expected
    })
    .await;
}

// ---- tests -------------------------------------------------------------------------------------

/// Only qualifying rows go: aged ledger rows and aged finished instances (with their history),
/// never recent rows and never running, ready or waiting instances — however old.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn pruning_removes_only_qualifying_rows(pool: PgPool) {
    for (id, cmd, age) in [
        ("old-1", "c1", "40 days"),
        ("old-2", "c2", "40 days"),
        ("old-3", "c3", "40 days"),
        ("new-1", "c4", "1 day"),
        ("new-2", "c5", "1 day"),
    ] {
        aged_command(&pool, id, cmd, age).await;
    }
    let done_old = aged_instance(&pool, "100 days", "completed").await;
    let failed_old = aged_instance(&pool, "100 days", "failed").await;
    let done_new = aged_instance(&pool, "1 day", "completed").await;
    let cancelled_new = aged_instance(&pool, "1 day", "cancelled").await;
    // Aged but live instances are never pruned, whatever their age.
    let running = aged_instance(&pool, "100 days", "running").await;
    let ready = aged_instance(&pool, "100 days", "ready").await;
    let waiting = aged_instance(&pool, "100 days", "waiting").await;

    let report = postgres_es_flow::prune(&pool, &PruneOptions::default())
        .await
        .unwrap();
    assert_eq!(report.commands, 3);
    assert_eq!(
        report.instances, 2,
        "the aged completed and failed instances"
    );
    assert_eq!(report.history, 2);
    assert_eq!(report.waits, 0);
    assert!(report.complete, "{report:?}");

    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_commands").await, 2);
    let left: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM flow_sagas ORDER BY created_at, id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(left.len(), 5, "{left:?}");
    for id in [done_new, cancelled_new, running, ready, waiting] {
        assert!(left.contains(&id), "live instance {id} was pruned");
    }
    assert!(!left.contains(&done_old) && !left.contains(&failed_old));
    let kept_history: Vec<Uuid> =
        sqlx::query_scalar("SELECT subject_id FROM flow_history ORDER BY subject_id")
            .fetch_all(&pool)
            .await
            .unwrap();
    let mut expected = [cancelled_new, done_new, ready, running, waiting].to_vec();
    expected.sort();
    assert_eq!(
        kept_history, expected,
        "only the pruned instances' history went"
    );

    // Pruning a pruned database again removes nothing (one cheap empty batch per job).
    let again = postgres_es_flow::prune(&pool, &PruneOptions::default())
        .await
        .unwrap();
    assert_eq!(again.commands, 0);
    assert_eq!(again.instances, 0);
    assert_eq!(again.waits, 0);
    assert_eq!(again.history, 0);
    assert!(again.complete);
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_sagas").await, 5);
}

/// Batches and ages: a small `batch_size` takes several batches; `max_batches` stops a pass
/// early (`complete = false`) and the next passes continue until a short batch ends the job; a
/// `None` age keeps its job off.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn pruning_honors_ages_batches_and_the_budget(pool: PgPool) {
    for i in 0..5 {
        aged_command(&pool, &format!("b-{i}"), &format!("c{i}"), "40 days").await;
    }
    aged_instance(&pool, "100 days", "completed").await;

    // batch_size 2: 5 rows take 3 batches; the finished-instances job is off.
    let report = postgres_es_flow::prune(
        &pool,
        &PruneOptions::default()
            .with_batch_size(2)
            .with_finished_after(None),
    )
    .await
    .unwrap();
    assert_eq!(report.commands, 5);
    assert_eq!(report.batches, 3);
    assert!(report.complete);

    // max_batches stops a pass early; the next passes continue where it stopped.
    for i in 5..9 {
        aged_command(&pool, &format!("b-{i}"), &format!("c{i}"), "40 days").await;
    }
    let options = PruneOptions::default()
        .with_batch_size(2)
        .with_finished_after(None)
        .with_max_batches(Some(1));
    let first = postgres_es_flow::prune(&pool, &options).await.unwrap();
    assert_eq!(first.commands, 2);
    assert!(!first.complete, "the budget stopped a full batch");
    let second = postgres_es_flow::prune(&pool, &options).await.unwrap();
    assert_eq!(second.commands, 2);
    let third = postgres_es_flow::prune(&pool, &options).await.unwrap();
    assert_eq!(third.commands, 0, "a short batch ends the job");
    assert!(third.complete);
    let fourth = postgres_es_flow::prune(&pool, &options).await.unwrap();
    assert_eq!(fourth.commands, 0, "an empty pass is a no-op");
    assert!(fourth.complete);
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_commands").await, 0);

    // The finished-instances job alone: batch_size 1, the two aged finished instances.
    aged_instance(&pool, "100 days", "failed").await;
    let report = postgres_es_flow::prune(
        &pool,
        &PruneOptions::default()
            .with_commands_older_than(None)
            .with_batch_size(1),
    )
    .await
    .unwrap();
    assert_eq!(report.instances, 2, "both aged finished instances");
    assert_eq!(report.history, 2);
    assert_eq!(report.commands, 0);
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_sagas").await, 0);
}

/// The documented ledger tradeoff, both directions: a re-sent command id is refused (`23505`)
/// while the row is kept, and accepted again once the row is pruned.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_pruned_command_id_can_be_accepted_again(pool: PgPool) {
    aged_command(&pool, "again-1", "cmd-again", "40 days").await;

    let dup = sqlx::query(
        "INSERT INTO flow_commands (aggregate_type, aggregate_id, command_id, tx)
         VALUES ('Order', 'again-1', 'cmd-again', '0')",
    )
    .execute(&pool)
    .await;
    assert!(is_conflict(&dup.unwrap_err()), "the ledger refuses it");

    let report = postgres_es_flow::prune(&pool, &PruneOptions::default())
        .await
        .unwrap();
    assert_eq!(report.commands, 1);

    sqlx::query(
        "INSERT INTO flow_commands (aggregate_type, aggregate_id, command_id, tx)
         VALUES ('Order', 'again-1', 'cmd-again', '0')",
    )
    .execute(&pool)
    .await
    .unwrap();
}

/// Pruning finished instances cannot break a live wait: a waiting instance — however old —
/// keeps its wait row, and the live matcher still wakes it after the pass. A stale wait row on
/// a finished instance (one no path leaves behind, defensive only) goes with the instance.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn pruning_finished_instances_never_touches_a_live_wait(pool: PgPool) {
    setup(&pool).await;
    let rt = worker(&pool);
    // Real wait arming initializes the matcher checkpoint. This fixture inserts the
    // wait directly, so start the matcher before its awaited event enters the log.
    rt.run_once().await.unwrap();

    let waiting = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status,
                                 run_at, wake, updated_at, created_at)
         VALUES ($1, 'audit', 'WaitNote', '{}', 'WaitNote', '{}', 'waiting',
                 clock_timestamp() + interval '1 hour', '{\"kind\":\"wait_expired\"}',
                 clock_timestamp() - interval '100 days', clock_timestamp() - interval '100 days')",
    )
    .bind(waiting)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO flow_waits (instance_id, aggregate_type, aggregate_id, until, transition)
         VALUES ($1, 'Note', 'n-live', clock_timestamp() + interval '1 hour', 0)",
    )
    .bind(waiting)
    .execute(&pool)
    .await
    .unwrap();

    // A finished instance with a stale wait row (a row no path leaves behind, defensive
    // cleanup) and its history.
    let finished = aged_instance(&pool, "100 days", "completed").await;
    sqlx::query(
        "INSERT INTO flow_waits (instance_id, aggregate_type, aggregate_id, transition)
         VALUES ($1, 'Note', 'n-dead', 99)",
    )
    .bind(finished)
    .execute(&pool)
    .await
    .unwrap();

    let report = postgres_es_flow::prune(&pool, &PruneOptions::default())
        .await
        .unwrap();
    assert_eq!(report.instances, 1);
    assert_eq!(report.waits, 1, "only the finished instance's stale wait");
    assert_eq!(report.history, 1);
    assert_eq!(
        instance_count(
            &pool,
            "SELECT count(*) FROM flow_waits WHERE instance_id = $1",
            waiting
        )
        .await,
        1,
        "the live wait survives"
    );

    // The live matcher still wakes the waiting instance: append its awaited event and run.
    append(&pool, "Note", "n-live", 1, None).await.unwrap();
    // The sink's delivery does not imply the matcher ran; poll the wake itself.
    eventually(
        "the matcher wakes the instance after the prune",
        Duration::from_secs(30),
        || async {
            rt.run_once().await.unwrap();
            let status: String = sqlx::query_scalar("SELECT status FROM flow_sagas WHERE id = $1")
                .bind(waiting)
                .fetch_one(&pool)
                .await
                .unwrap();
            status == "ready"
        },
    )
    .await;
    pump_to(&rt, &pool, 1).await;
    assert_eq!(
        instance_count(
            &pool,
            "SELECT count(*) FROM flow_waits WHERE instance_id = $1",
            waiting
        )
        .await,
        0,
        "the wake spent the wait"
    );
}

/// The same pass inside a transaction: everything commits together, and a rolled-back pass
/// pruned nothing.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_transaction_prune_commits_and_rolls_back_whole(pool: PgPool) {
    aged_command(&pool, "tx-1", "c1", "40 days").await;
    aged_instance(&pool, "100 days", "completed").await;

    {
        let mut tx = pool.begin().await.unwrap();
        let report = postgres_es_flow::prune_in_transaction(&mut tx, &PruneOptions::default())
            .await
            .unwrap();
        assert_eq!(report.commands, 1);
        assert_eq!(report.instances, 1);
        assert!(report.complete);
        tx.rollback().await.unwrap();
    }
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_commands").await, 1);
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_sagas").await, 1);

    let mut tx = pool.begin().await.unwrap();
    let report = postgres_es_flow::prune_in_transaction(&mut tx, &PruneOptions::default())
        .await
        .unwrap();
    assert_eq!(report.commands, 1);
    assert_eq!(report.instances, 1);
    tx.commit().await.unwrap();
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_commands").await, 0);
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_sagas").await, 0);
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_history").await, 0);
}

/// A batch size of 0 is refused before anything runs.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_zero_batch_size_is_refused(pool: PgPool) {
    let err = postgres_es_flow::prune(&pool, &PruneOptions::default().with_batch_size(0))
        .await
        .unwrap_err();
    assert!(
        matches!(err, cqrs_es_flow::FlowError::Invalid(_)),
        "{err:?}"
    );
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_commands").await, 0);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn invalid_ages_reject_the_whole_pass(pool: PgPool) {
    aged_command(&pool, "old", "one", "40 days").await;
    aged_command(&pool, "new", "two", "0 days").await;
    aged_instance(&pool, "100 days", "failed").await;
    let negative = Some(chrono::Duration::days(-1));
    for options in [
        PruneOptions::default().with_commands_older_than(negative),
        PruneOptions::default().with_finished_after(negative),
    ] {
        use cqrs_es_flow::FlowError::Invalid;
        assert!(matches!(
            postgres_es_flow::preview_prune(&pool, &options).await,
            Err(Invalid(_))
        ));
        assert!(matches!(
            postgres_es_flow::prune(&pool, &options).await,
            Err(Invalid(_))
        ));
        let mut tx = pool.begin().await.unwrap();
        assert!(matches!(
            postgres_es_flow::prune_in_transaction(&mut tx, &options).await,
            Err(Invalid(_))
        ));
        tx.commit().await.unwrap();
        assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_commands").await, 2);
        assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_sagas").await, 1);
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn one_batch_reaches_finished_instances_and_preview_is_read_only(pool: PgPool) {
    use postgres_es_flow::{PrunePreview, preview_prune};
    let options = PruneOptions::default().with_max_batches(Some(1));
    for transactional in [false, true] {
        aged_command(&pool, "old", "one", "40 days").await;
        aged_instance(&pool, "100 days", "completed").await;
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *tx)
            .await
            .unwrap();
        let preview = preview_prune(&mut *tx, &options).await.unwrap();
        assert_eq!(
            preview,
            PrunePreview {
                commands: 1,
                instances: 1,
                history: 1,
                waits: 0
            }
        );
        tx.commit().await.unwrap();
        for finished in [false, true] {
            let report = if transactional {
                let mut tx = pool.begin().await.unwrap();
                let report = postgres_es_flow::prune_in_transaction(&mut tx, &options)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                report
            } else {
                postgres_es_flow::prune(&pool, &options).await.unwrap()
            };
            assert_eq!(report.batches, 1);
            assert_eq!(report.commands, u64::from(!finished));
            assert_eq!(report.instances, u64::from(finished));
            assert_eq!(report.history, u64::from(finished));
            assert_eq!(report.complete, finished);
        }
        assert_eq!(
            preview_prune(&pool, &options).await.unwrap(),
            PrunePreview::default()
        );
    }
}
