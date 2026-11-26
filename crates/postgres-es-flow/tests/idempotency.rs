//! Receiver-side command deduplication on Postgres: the capture trigger's command ledger
//! (`flow_commands`, SQLSTATE `FLW01`, opt-out), `CommandDeadline` redelivery and racing
//! transactions. The contract as seen through the event store (duplicates recognised, scoped
//! per instance, several events as one, not deduplicated without key / events, concurrent
//! duplicates) is in the shared conformance suite, `tests/conformance.rs`.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use common::*;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateError};
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::deadline::COMMAND_ID_KEY;
use cqrs_es_flow::idempotency::{DUPLICATE_COMMAND_MARKER, DUPLICATE_COMMAND_SQLSTATE};
use cqrs_es_flow::{
    CommandDeadline, Deadline, DeadlineOwner, Elapsed, Executed, Outcome, RawDeadlineKey,
    execute_command, is_duplicate_command,
};
use postgres_es::{PostgresCqrs, postgres_cqrs};
use postgres_es_flow::CaptureOptions;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Default, Serialize, Deserialize)]
struct Counter {
    total: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum CounterEvent {
    Added { total: u64 },
}

/// Emits `times` events in one command (one transaction).
struct Add {
    times: u64,
}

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
        command: Add,
        _services: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), CounterError> {
        for _ in 0..command.times {
            let total = self.total + 1;
            sink.write(CounterEvent::Added { total }, self).await;
        }
        Ok(())
    }

    fn apply(&mut self, event: CounterEvent) {
        let CounterEvent::Added { total } = event;
        self.total = total;
    }
}

type Cqrs = PostgresCqrs<Counter>;

fn cqrs(pool: &PgPool) -> Arc<Cqrs> {
    Arc::new(postgres_cqrs::<Counter>(pool.clone(), vec![], ()))
}

fn meta(id: impl ToString) -> std::collections::HashMap<String, String> {
    [(COMMAND_ID_KEY.to_owned(), id.to_string())].into()
}

async fn events(pool: &PgPool, id: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn ledger(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM flow_commands")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[derive(Clone, Serialize, Deserialize)]
struct Tick;
impl Deadline for Tick {
    const KIND: &'static str = "tick";
}

fn elapsed(owner_id: &str, generation: u64) -> Elapsed<Tick> {
    let key = RawDeadlineKey {
        kind: "tick".into(),
        owner_type: "Counter".into(),
        owner_id: owner_id.into(),
        slot: String::new(),
    };
    Elapsed::new(key, generation, Utc::now(), Tick)
}

/// The reviewer's case: one `CommandDeadline` delivery replayed commits exactly one event.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_replayed_command_deadline_delivery_commits_once(pool: PgPool) {
    setup(&pool).await;
    let owner = CommandDeadline::new(cqrs(&pool), |_: &Elapsed<Tick>| Add { times: 1 });
    let delivery = elapsed("c-1", 1);

    assert_eq!(
        owner.elapsed(delivery.clone()).await.unwrap(),
        Outcome::Applied
    );
    assert_eq!(
        owner.elapsed(delivery.clone()).await.unwrap(),
        Outcome::Applied
    );
    assert_eq!(
        owner.elapsed(delivery.clone()).await.unwrap(),
        Outcome::Applied
    );

    assert_eq!(events(&pool, "c-1").await, 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM flow_log WHERE metadata ->> 'flow.command_id' IS NOT NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert_eq!(ledger(&pool).await, 1);

    // A new generation is a new command.
    let next = Elapsed::new(delivery.key.clone(), 2, delivery.due_at, Tick);
    assert_eq!(owner.elapsed(next.clone()).await.unwrap(), Outcome::Applied);
    assert_eq!(events(&pool, "c-1").await, 2);

    // So is the next delivery round of a generation the owner rescheduled.
    let again = next.clone().with_round(1);
    assert_eq!(owner.elapsed(again).await.unwrap(), Outcome::Applied);
    assert_eq!(events(&pool, "c-1").await, 3);
}

/// What the reviewer saw: without the ledger a replay commits twice. Opt-out is explicit.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn without_the_ledger_a_replay_commits_twice(pool: PgPool) {
    setup_with(&pool, CaptureOptions::default().with_dedupe_commands(false)).await;
    let cqrs = cqrs(&pool);
    let id = Uuid::new_v4();
    for _ in 0..2 {
        cqrs.execute_with_metadata("c-1", Add { times: 1 }, meta(id))
            .await
            .unwrap();
    }
    assert_eq!(events(&pool, "c-1").await, 2);
    assert_eq!(ledger(&pool).await, 0);
}

/// The duplicate surfaces as an unexpected error carrying SQLSTATE FLW01 (not the retryable
/// 23505 conflict), and the generic helper recognises it.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_duplicate_error_is_distinct_from_a_conflict(pool: PgPool) {
    setup(&pool).await;
    let cqrs = cqrs(&pool);
    let id = Uuid::new_v4();
    cqrs.execute_with_metadata("c-1", Add { times: 1 }, meta(id))
        .await
        .unwrap();
    let err = cqrs
        .execute_with_metadata("c-1", Add { times: 1 }, meta(id))
        .await
        .unwrap_err();
    assert!(is_duplicate_command(&err), "{err:?}");
    assert!(err.to_string().contains(DUPLICATE_COMMAND_MARKER));
    let AggregateError::UnexpectedError(inner) = &err else {
        panic!("expected UnexpectedError, got {err:?}");
    };
    let db = inner
        .downcast_ref::<sqlx::Error>()
        .and_then(|e| e.as_database_error())
        .expect("a database error");
    assert_eq!(db.code().as_deref(), Some(DUPLICATE_COMMAND_SQLSTATE));
    assert_eq!(DUPLICATE_COMMAND_SQLSTATE, "FLW01");
    // Neither a conflict nor a connection error is mistaken for it.
    assert!(!is_duplicate_command::<CounterError>(
        &AggregateError::AggregateConflict
    ));
}

/// Eight concurrent deliveries of one command: exactly one commits, the others report a
/// duplicate (after at most some optimistic-lock retries).
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn concurrent_duplicate_commits_commit_exactly_once(pool: PgPool) {
    setup(&pool).await;
    let cqrs = cqrs(&pool);
    for round in 0..5 {
        let agg = format!("c-{round}");
        let id = Uuid::new_v4();
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let (cqrs, agg) = (Arc::clone(&cqrs), agg.clone());
            tasks.push(tokio::spawn(async move {
                loop {
                    match execute_command(&cqrs, &agg, Add { times: 2 }, meta(id)).await {
                        Err(AggregateError::AggregateConflict) => tokio::task::yield_now().await,
                        other => return other.unwrap(),
                    }
                }
            }));
        }
        let mut applied = 0;
        for t in tasks {
            if t.await.unwrap() == Executed::Applied {
                applied += 1;
            }
        }
        assert_eq!(applied, 1, "{agg}");
        assert_eq!(events(&pool, &agg).await, 2, "{agg}");
    }
    assert_eq!(ledger(&pool).await, 5);
}

/// The ledger itself, without the events table's primary key doing the work: two transactions
/// insert DIFFERENT sequences of one aggregate with the same command id. The second waits for
/// the first and fails with FLW01 when it commits.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_ledger_serializes_racing_transactions(pool: PgPool) {
    setup(&pool).await;
    let id = Uuid::new_v4().to_string();
    let insert = |seq: i64| {
        let pool = pool.clone();
        let id = id.clone();
        async move {
            let mut tx = pool.begin().await?;
            sqlx::query("INSERT INTO events VALUES ('Counter', 'x', $1, 'E', '1', '{}', $2)")
                .bind(seq)
                .bind(serde_json::json!({ COMMAND_ID_KEY: id }))
                .execute(&mut *tx)
                .await?;
            Ok::<_, sqlx::Error>(tx)
        }
    };
    let a = insert(1).await.unwrap();
    let pool_b = pool.clone();
    let id_b = id.clone();
    let b = tokio::spawn(async move {
        let mut tx = pool_b.begin().await?;
        sqlx::query("INSERT INTO events VALUES ('Counter', 'x', 2, 'E', '1', '{}', $1)")
            .bind(serde_json::json!({ COMMAND_ID_KEY: id_b }))
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !b.is_finished(),
        "B must wait for A's uncommitted ledger row"
    );
    a.commit().await.unwrap();
    let err = b.await.unwrap().unwrap_err();
    assert_eq!(
        err.as_database_error().and_then(|d| d.code()).as_deref(),
        Some("FLW01"),
        "{err}"
    );
    assert_eq!(events(&pool, "x").await, 1);
    assert_eq!(ledger(&pool).await, 1);
}

/// If the first transaction rolls back, the waiting one takes the key.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_rolled_back_first_commit_does_not_block_the_second(pool: PgPool) {
    setup(&pool).await;
    let id = Uuid::new_v4().to_string();
    let mut a = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO events VALUES ('Counter', 'x', 1, 'E', '1', '{}', $1)")
        .bind(serde_json::json!({ COMMAND_ID_KEY: id }))
        .execute(&mut *a)
        .await
        .unwrap();
    let pool_b = pool.clone();
    let id_b = id.clone();
    let b = tokio::spawn(async move {
        let mut tx = pool_b.begin().await?;
        sqlx::query("INSERT INTO events VALUES ('Counter', 'x', 2, 'E', '1', '{}', $1)")
            .bind(serde_json::json!({ COMMAND_ID_KEY: id_b }))
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    a.rollback().await.unwrap();
    b.await.unwrap().unwrap();
    assert_eq!(events(&pool, "x").await, 1);
    assert_eq!(ledger(&pool).await, 1);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn reinstalling_toggles_the_ledger_and_keeps_existing_rows(pool: PgPool) {
    setup(&pool).await;
    let cqrs = cqrs(&pool);
    let id = Uuid::new_v4();
    cqrs.execute_with_metadata("c-1", Add { times: 1 }, meta(id))
        .await
        .unwrap();

    let def = |pool: PgPool| async move {
        sqlx::query_scalar::<_, String>(
            "SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgname = 'flow_log_capture'",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    assert!(def(pool.clone()).await.contains("'dedupe_commands'"));

    let off = CaptureOptions::default().with_dedupe_commands(false);
    postgres_es_flow::install_capture(&pool, "events", off)
        .await
        .unwrap();
    assert!(!def(pool.clone()).await.contains("dedupe_commands"));
    cqrs.execute_with_metadata("c-1", Add { times: 1 }, meta(id))
        .await
        .unwrap();
    assert_eq!(events(&pool, "c-1").await, 2);

    postgres_es_flow::install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    postgres_es_flow::install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    let again = execute_command(&cqrs, "c-1", Add { times: 1 }, meta(id)).await;
    assert_eq!(again.unwrap(), Executed::Duplicate, "ledger row survived");
}

/// The ledger holds one row per `(aggregate type, id, command id)`: several events of one
/// command are one row, the same command id on another instance or aggregate type is another,
/// and commands without the key or without events leave none. (Behaviour as seen through the
/// event store is in the shared conformance suite.)
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_ledger_has_one_row_per_aggregate_instance_and_command(pool: PgPool) {
    setup(&pool).await;
    let cqrs = cqrs(&pool);
    let id = Uuid::new_v4();
    cqrs.execute_with_metadata("c-1", Add { times: 3 }, meta(id))
        .await
        .unwrap();
    assert_eq!(events(&pool, "c-1").await, 3);
    assert_eq!(ledger(&pool).await, 1, "three events, one command, one row");

    cqrs.execute_with_metadata("c-2", Add { times: 1 }, meta(id))
        .await
        .unwrap();
    assert_eq!(ledger(&pool).await, 2, "another instance, same command id");
    // Another aggregate TYPE with the same id and command id is independent too.
    sqlx::query("INSERT INTO events VALUES ('Other', 'c-1', 1, 'E', '1', '{}', $1)")
        .bind(serde_json::json!({ COMMAND_ID_KEY: id.to_string() }))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(ledger(&pool).await, 3);

    // Not recorded: no key, and no events.
    cqrs.execute("c-3", Add { times: 1 }).await.unwrap();
    cqrs.execute_with_metadata("c-4", Add { times: 0 }, meta(Uuid::new_v4()))
        .await
        .unwrap();
    assert_eq!(ledger(&pool).await, 3);
}
