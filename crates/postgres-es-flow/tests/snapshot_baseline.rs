//! Task 5.1 — Reference behavior of pinned `cqrs-es` 0.5.0 / `postgres-es` 0.5.0
//! compared against full ordered replay.
//!
//! These tests capture the reusable `DeterministicCounter` + `full_replay_oracle` fixtures and
//! observe the upstream baseline behavior without depending on upstream bugs remaining present
//! across future dependency patch updates:
//! 1. `EventSink::write` applies each event to the aggregate during `handle()` before `commit()`.
//! 2. `PersistedEventStore::new_event_store` (`postgres_cqrs`) matches full ordered replay.
//! 3. Diagnostic comparisons against `postgres_snapshot_cqrs` / `PostgresEventRepository::update`
//!    record any observed state divergence, post-commit conflict reporting, or multi-row snapshots
//!    relative to the oracle without breaking if upstream fixes those behaviors.
#![allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout
)]

mod common;

use std::collections::HashMap;
use std::sync::Arc;

use common::snapshot_fixture::{
    CounterCommand, DeterministicCounter, UPSTREAM_SNAPSHOTS_DDL, full_replay_oracle,
};
use common::*;
use cqrs_es::event_sink::EventSink;
use cqrs_es::persist::PersistedEventStore;
use cqrs_es::{Aggregate, AggregateError, CqrsFramework, EventStore};
use postgres_es::{PostgresEventRepository, postgres_cqrs, postgres_snapshot_cqrs};
use sqlx::{PgPool, Row};

async fn setup_with_upstream_snapshots(pool: &PgPool) {
    setup(pool).await;
    sqlx::query(UPSTREAM_SNAPSHOTS_DDL)
        .execute(pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn event_sink_already_applies_events_before_commit() {
    let mut agg = DeterministicCounter::default();
    let sink = EventSink::<DeterministicCounter>::default();
    agg.handle(
        CounterCommand::IncrementMany {
            deltas: vec![3, 5, 7],
        },
        &(),
        &sink,
    )
    .await
    .unwrap();
    let collected = sink.collect().await;
    assert_eq!(collected.len(), 3);
    assert_eq!(agg.total, 15);
    assert_eq!(agg.applied_events, 3);
    assert_eq!(agg.last_delta, 7);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn pinned_event_store_matches_full_replay_oracle(pool: PgPool) {
    setup(&pool).await;
    let cqrs = postgres_cqrs::<DeterministicCounter>(pool.clone(), vec![], ());
    cqrs.execute(
        "c-event-only",
        CounterCommand::IncrementMany {
            deltas: vec![1, 2, 3],
        },
    )
    .await
    .unwrap();
    cqrs.execute(
        "c-event-only",
        CounterCommand::IncrementMany { deltas: vec![4, 5] },
    )
    .await
    .unwrap();

    let (oracle_state, oracle_seq) =
        full_replay_oracle::<DeterministicCounter>(&pool, "c-event-only").await;
    assert_eq!(oracle_seq, 5);
    assert_eq!(oracle_state.total, 15);
    assert_eq!(oracle_state.applied_events, 5);
    assert_eq!(oracle_state.last_delta, 5);

    let store = PersistedEventStore::<_, DeterministicCounter>::new_event_store(
        PostgresEventRepository::new(pool.clone()),
    );
    let loaded = store.load_aggregate("c-event-only").await.unwrap();
    assert_eq!(loaded.aggregate, oracle_state);
    assert_eq!(loaded.current_sequence, 5);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn upstream_snapshot_store_comparison_against_oracle(pool: PgPool) {
    setup_with_upstream_snapshots(&pool).await;
    let cqrs = postgres_snapshot_cqrs::<DeterministicCounter>(pool.clone(), vec![], 3, ());

    cqrs.execute(
        "c-snap-1",
        CounterCommand::IncrementMany {
            deltas: vec![1, 2, 3],
        },
    )
    .await
    .unwrap();

    let (oracle_state, oracle_seq) =
        full_replay_oracle::<DeterministicCounter>(&pool, "c-snap-1").await;
    assert_eq!(oracle_seq, 3);
    assert_eq!(oracle_state.total, 6);
    assert_eq!(oracle_state.applied_events, 3);

    let row = sqlx::query(
        "SELECT last_sequence, current_snapshot, payload
           FROM snapshots
          WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(DeterministicCounter::TYPE)
    .bind("c-snap-1")
    .fetch_one(&pool)
    .await
    .unwrap();
    let snap_seq: i64 = row.get("last_sequence");
    let snap_gen: i64 = row.get("current_snapshot");
    let snap_state: DeterministicCounter = serde_json::from_value(row.get("payload")).unwrap();
    assert_eq!(snap_seq, 3);
    assert_eq!(snap_gen, 1);
    println!(
        "baseline snapshot vs oracle: snap={snap_state:?}, oracle={oracle_state:?}, diverged={}",
        snap_state != oracle_state
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn upstream_snapshot_store_stale_update_observation(pool: PgPool) {
    setup_with_upstream_snapshots(&pool).await;

    let repo = PostgresEventRepository::new(pool.clone());
    let store = PersistedEventStore::<_, DeterministicCounter>::new_snapshot_store(repo, 2);
    let cqrs = CqrsFramework::new(store, vec![], ());

    cqrs.execute(
        "c-stale",
        CounterCommand::IncrementMany { deltas: vec![1, 2] },
    )
    .await
    .unwrap();

    let store_b = PersistedEventStore::<_, DeterministicCounter>::new_snapshot_store(
        PostgresEventRepository::new(pool.clone()),
        2,
    );
    let mut ctx_c = store_b.load_aggregate("c-stale").await.unwrap();
    sqlx::query(
        "UPDATE snapshots SET current_snapshot = 9
          WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(DeterministicCounter::TYPE)
    .bind("c-stale")
    .execute(&pool)
    .await
    .unwrap();

    let sink_c = EventSink::<DeterministicCounter>::default();
    ctx_c
        .aggregate
        .handle(
            CounterCommand::IncrementMany { deltas: vec![7, 8] },
            &(),
            &sink_c,
        )
        .await
        .unwrap();
    let err = store_b
        .commit(sink_c.collect().await, ctx_c, HashMap::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err, AggregateError::AggregateConflict),
        "expected AggregateConflict, got {err}"
    );

    let event_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(DeterministicCounter::TYPE)
    .bind("c-stale")
    .fetch_one(&pool)
    .await
    .unwrap();
    println!(
        "baseline stale update after conflict: events_committed_despite_conflict={}",
        event_count > 2
    );
    assert!(event_count >= 2);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn upstream_snapshot_store_concurrent_writers_with_bounded_retries(pool: PgPool) {
    setup_with_upstream_snapshots(&pool).await;
    let cqrs = Arc::new(postgres_snapshot_cqrs::<DeterministicCounter>(
        pool.clone(),
        vec![],
        2,
        (),
    ));

    let mut handles = Vec::new();
    for worker in 0..4u64 {
        let cqrs = Arc::clone(&cqrs);
        handles.push(tokio::spawn(async move {
            let mut reported_ok = 0u64;
            let mut reported_conflicts = 0u64;
            let mut exhausted = 0u64;
            for step in 0..3u64 {
                let mut attempts = 0usize;
                loop {
                    attempts += 1;
                    match cqrs
                        .execute(
                            "c-race",
                            CounterCommand::IncrementMany {
                                deltas: vec![worker + 1, step + 1],
                            },
                        )
                        .await
                    {
                        Ok(()) => {
                            reported_ok += 1;
                            break;
                        }
                        Err(AggregateError::AggregateConflict) => {
                            reported_conflicts += 1;
                            if attempts >= 8 {
                                exhausted += 1;
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                        Err(e) => panic!("unexpected error after {attempts} attempts: {e}"),
                    }
                }
            }
            (reported_ok, reported_conflicts, exhausted)
        }));
    }

    let mut total_ok = 0u64;
    let mut total_conflicts = 0u64;
    let mut total_exhausted = 0u64;
    for h in handles {
        let (ok, conf, exh) = h.await.unwrap();
        total_ok += ok;
        total_conflicts += conf;
        total_exhausted += exh;
    }

    let event_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(DeterministicCounter::TYPE)
    .bind("c-race")
    .fetch_one(&pool)
    .await
    .unwrap();
    let flow_log_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flow_log WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(DeterministicCounter::TYPE)
    .bind("c-race")
    .fetch_one(&pool)
    .await
    .unwrap();
    let snapshot_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM snapshots WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(DeterministicCounter::TYPE)
    .bind("c-race")
    .fetch_one(&pool)
    .await
    .unwrap();

    println!(
        "baseline concurrent run: reported_ok={total_ok}, reported_conflicts={total_conflicts}, \
         exhausted={total_exhausted}, events={event_rows}, flow_log={flow_log_rows}, \
         snapshots={snapshot_rows}"
    );

    assert_eq!(flow_log_rows, event_rows);
    let (_oracle_state, oracle_seq) =
        full_replay_oracle::<DeterministicCounter>(&pool, "c-race").await;
    assert_eq!(i64::try_from(oracle_seq).unwrap(), event_rows);
    assert!(snapshot_rows >= 1);
}
