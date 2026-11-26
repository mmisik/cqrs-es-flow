//! `PgFlowStore` against the shared conformance suite (`cqrs_es_flow::conformance`), through
//! real postgres-es writes and the capture trigger.
#![allow(
    missing_docs,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use cqrs_es_flow::ManualClock;
use cqrs_es_flow::conformance::{Commands, Counter, CounterCommand, Harness};
use postgres_es::{PostgresCqrs, postgres_cqrs};
use postgres_es_flow::{CaptureOptions, PgFlowStore, PgFlowStoreOptions, install_capture};
use sqlx::PgPool;

/// postgres-es 0.5.0 `db/init.sql`, events table.
const EVENTS_DDL: &str = "CREATE TABLE events
(
    aggregate_type text                         NOT NULL,
    aggregate_id   text                         NOT NULL,
    sequence       bigint CHECK (sequence >= 0) NOT NULL,
    event_type     text                         NOT NULL,
    event_version  text                         NOT NULL,
    payload        json                         NOT NULL,
    metadata       json                         NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id, sequence)
)";

struct PgHarness {
    pool: PgPool,
    store: PgFlowStore,
    clock: ManualClock,
    bus: Arc<PostgresCqrs<Counter>>,
}

impl PgHarness {
    async fn new(pool: PgPool) -> Self {
        sqlx::raw_sql(EVENTS_DDL).execute(&pool).await.unwrap();
        install_capture(&pool, "events", CaptureOptions::default())
            .await
            .unwrap();
        let store = PgFlowStore::with_options(
            pool.clone(),
            PgFlowStoreOptions::default()
                .with_use_worker_clock(true)
                .with_peek_interval(Duration::from_millis(5)),
        );
        let bus = Arc::new(postgres_cqrs::<Counter>(pool.clone(), vec![], ()));
        Self {
            pool,
            store,
            clock: ManualClock::default(),
            bus,
        }
    }
}

impl Harness for PgHarness {
    type Store = PgFlowStore;

    fn store(&self) -> &PgFlowStore {
        &self.store
    }

    fn clock(&self) -> &ManualClock {
        &self.clock
    }

    fn commands(&self) -> Arc<dyn Commands> {
        self.bus.clone()
    }

    /// The reader only takes rows below the cluster-wide xmin horizon, so a transaction of a
    /// concurrently running test (any database) can hide fresh events for a moment.
    async fn settle(&self) {
        let started = Instant::now();
        loop {
            let hidden: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM flow_log l
                                 WHERE l.tx >= pg_snapshot_xmin(pg_current_snapshot()))",
            )
            .fetch_one(&self.pool)
            .await
            .unwrap();
            if !hidden {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "the log never settled"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// T1 gets its xid early; T2 (later xid) writes sequence 1 and commits; then T1 writes
    /// sequence 2 under the lower xid, which `(tx, position)` order puts first.
    async fn inject_ordering_violation(&self, aggregate_id: &str) -> bool {
        let mut t1 = self.pool.begin().await.unwrap();
        sqlx::query("SELECT pg_current_xact_id()")
            .execute(&mut *t1)
            .await
            .unwrap();
        self.bus
            .execute(aggregate_id, CounterCommand::Add(1))
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
             VALUES ($1, $2, 2, 'Added', '1.0', $3, '{}')",
        )
        .bind(<Counter as cqrs_es::Aggregate>::TYPE)
        .bind(aggregate_id)
        .bind(serde_json::json!({ "Added": { "total": 2 } }))
        .execute(&mut *t1)
        .await
        .unwrap();
        t1.commit().await.unwrap();
        true
    }
}

cqrs_es_flow::conformance_tests! {
    #[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
    fn(pool: PgPool) => PgHarness::new(pool).await
}
