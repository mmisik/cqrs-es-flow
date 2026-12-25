//! Task 5.7 — Benchmark comparing event-only, snapshot interval 1, and snapshot interval 100
//! on identical fixed-size and growing aggregates, reporting latency, bytes written,
//! contention, and write counts separately.
#![cfg(feature = "snapshot")]
#![allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout
)]

mod common;
#[path = "common/workload.rs"]
mod workload;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateError, CqrsFramework};
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow_snapshot::{Snapshot, SnapshotCommitReport, SnapshotLoadReport};
use postgres_es::postgres_cqrs;
use postgres_es_flow::snapshot::{SNAPSHOTS_DDL, pg_snapshot_store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, DomainEvent)]
enum BenchEvent {
    FixedTick { delta: u64 },
    GrowEntry { entry: String },
}

#[derive(Debug, thiserror::Error)]
#[error("bench error")]
struct BenchError;

// ---- Fixed-size aggregate ------------------------------------------------------------------

#[derive(Debug, Default, Clone, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 1, version = 1)]
struct FixedSnap1 {
    total: u64,
    count: u64,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 100, version = 1)]
struct FixedSnap100 {
    total: u64,
    count: u64,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct FixedEventOnly {
    total: u64,
    count: u64,
}

macro_rules! impl_fixed {
    ($ty:ty) => {
        impl Aggregate for $ty {
            const TYPE: &'static str = "BenchFixed";
            type Command = u64;
            type Event = BenchEvent;
            type Error = BenchError;
            type Services = ();

            async fn handle(
                &mut self,
                delta: u64,
                _: &(),
                sink: &EventSink<Self>,
            ) -> Result<(), BenchError> {
                sink.write(BenchEvent::FixedTick { delta }, self).await;
                Ok(())
            }

            fn apply(&mut self, event: BenchEvent) {
                if let BenchEvent::FixedTick { delta } = event {
                    self.total += delta;
                    self.count += 1;
                }
            }
        }
    };
}

impl_fixed!(FixedSnap1);
impl_fixed!(FixedSnap100);
impl_fixed!(FixedEventOnly);

// ---- Growing aggregate ---------------------------------------------------------------------

#[derive(Debug, Default, Clone, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 1, version = 1)]
struct GrowingSnap1 {
    entries: Vec<String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 100, version = 1)]
struct GrowingSnap100 {
    entries: Vec<String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct GrowingEventOnly {
    entries: Vec<String>,
}

macro_rules! impl_growing {
    ($ty:ty) => {
        impl Aggregate for $ty {
            const TYPE: &'static str = "BenchGrowing";
            type Command = String;
            type Event = BenchEvent;
            type Error = BenchError;
            type Services = ();

            async fn handle(
                &mut self,
                entry: String,
                _: &(),
                sink: &EventSink<Self>,
            ) -> Result<(), BenchError> {
                sink.write(BenchEvent::GrowEntry { entry }, self).await;
                Ok(())
            }

            fn apply(&mut self, event: BenchEvent) {
                if let BenchEvent::GrowEntry { entry } = event {
                    self.entries.push(entry);
                }
            }
        }
    };
}

impl_growing!(GrowingSnap1);
impl_growing!(GrowingSnap100);
impl_growing!(GrowingEventOnly);

#[derive(Debug)]
struct BenchStats {
    mode: &'static str,
    workload: &'static str,
    commands: usize,
    events_written: i64,
    snapshots_written: usize,
    replayed_events_total: usize,
    max_replayed_per_load: usize,
    snapshot_payload_bytes_written: usize,
    snapshot_encoded_bytes_written: usize,
    events_table_bytes: i64,
    snapshots_table_bytes: i64,
    total_elapsed: Duration,
    p50: Duration,
    p95: Duration,
    conflicts: u64,
}

fn percentile(sorted: &[Duration], pct: usize) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = (sorted.len() - 1) * pct / 100;
    sorted[idx]
}

async fn table_bytes(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar("SELECT pg_total_relation_size($1::regclass)")
        .bind(table)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn run_fixed_snap<A>(pool: &PgPool, mode: &'static str, commands: usize) -> BenchStats
where
    A: Aggregate<Command = u64, Event = BenchEvent, Error = BenchError, Services = ()>
        + Snapshot
        + serde::Serialize
        + serde::de::DeserializeOwned
        + Send
        + Sync
        + 'static,
{
    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let commits: Arc<Mutex<Vec<SnapshotCommitReport>>> = Arc::default();
    let store = pg_snapshot_store::<A>(pool.clone())
        .on_load({
            let loads = Arc::clone(&loads);
            move |r| loads.lock().unwrap().push(r)
        })
        .on_commit({
            let commits = Arc::clone(&commits);
            move |r| commits.lock().unwrap().push(r)
        });
    let cqrs = CqrsFramework::new(store, vec![], ());

    let mut latencies = Vec::with_capacity(commands);
    let total_start = Instant::now();
    for i in 1..=commands {
        let t0 = Instant::now();
        cqrs.execute("fixed-1", i as u64).await.unwrap();
        latencies.push(t0.elapsed());
    }
    let total_elapsed = total_start.elapsed();
    latencies.sort();

    let events_written: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(pool)
        .await
        .unwrap();
    let events_table_bytes = table_bytes(pool, "events").await;
    let snapshots_table_bytes = table_bytes(pool, "aggregate_snapshots").await;

    let loads = loads.lock().unwrap();
    let commits = commits.lock().unwrap();

    BenchStats {
        mode,
        workload: "fixed",
        commands,
        events_written,
        snapshots_written: commits.iter().filter(|c| c.snapshot_written).count(),
        replayed_events_total: loads.iter().map(|l| l.replayed_events).sum(),
        max_replayed_per_load: loads.iter().map(|l| l.replayed_events).max().unwrap_or(0),
        snapshot_payload_bytes_written: commits.iter().map(|c| c.snapshot_bytes).sum(),
        snapshot_encoded_bytes_written: commits.iter().map(|c| c.encoded_snapshot_bytes).sum(),
        events_table_bytes,
        snapshots_table_bytes,
        total_elapsed,
        p50: percentile(&latencies, 50),
        p95: percentile(&latencies, 95),
        conflicts: 0,
    }
}

async fn run_growing_snap<A>(pool: &PgPool, mode: &'static str, commands: usize) -> BenchStats
where
    A: Aggregate<Command = String, Event = BenchEvent, Error = BenchError, Services = ()>
        + Snapshot
        + serde::Serialize
        + serde::de::DeserializeOwned
        + Send
        + Sync
        + 'static,
{
    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let commits: Arc<Mutex<Vec<SnapshotCommitReport>>> = Arc::default();
    let store = pg_snapshot_store::<A>(pool.clone())
        .on_load({
            let loads = Arc::clone(&loads);
            move |r| loads.lock().unwrap().push(r)
        })
        .on_commit({
            let commits = Arc::clone(&commits);
            move |r| commits.lock().unwrap().push(r)
        });
    let cqrs = CqrsFramework::new(store, vec![], ());

    let mut latencies = Vec::with_capacity(commands);
    let total_start = Instant::now();
    for i in 1..=commands {
        let t0 = Instant::now();
        cqrs.execute("grow-1", format!("entry-{i:06}-padding-0123456789"))
            .await
            .unwrap();
        latencies.push(t0.elapsed());
    }
    let total_elapsed = total_start.elapsed();
    latencies.sort();

    let events_written: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(pool)
        .await
        .unwrap();
    let events_table_bytes = table_bytes(pool, "events").await;
    let snapshots_table_bytes = table_bytes(pool, "aggregate_snapshots").await;

    let loads = loads.lock().unwrap();
    let commits = commits.lock().unwrap();

    BenchStats {
        mode,
        workload: "growing",
        commands,
        events_written,
        snapshots_written: commits.iter().filter(|c| c.snapshot_written).count(),
        replayed_events_total: loads.iter().map(|l| l.replayed_events).sum(),
        max_replayed_per_load: loads.iter().map(|l| l.replayed_events).max().unwrap_or(0),
        snapshot_payload_bytes_written: commits.iter().map(|c| c.snapshot_bytes).sum(),
        snapshot_encoded_bytes_written: commits.iter().map(|c| c.encoded_snapshot_bytes).sum(),
        events_table_bytes,
        snapshots_table_bytes,
        total_elapsed,
        p50: percentile(&latencies, 50),
        p95: percentile(&latencies, 95),
        conflicts: 0,
    }
}

async fn run_fixed_event_only(pool: &PgPool, commands: usize) -> BenchStats {
    let cqrs = postgres_cqrs::<FixedEventOnly>(pool.clone(), vec![], ());
    let mut latencies = Vec::with_capacity(commands);
    let total_start = Instant::now();
    for i in 1..=commands {
        let t0 = Instant::now();
        cqrs.execute("fixed-eo", i as u64).await.unwrap();
        latencies.push(t0.elapsed());
    }
    let total_elapsed = total_start.elapsed();
    latencies.sort();
    let events_written: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(pool)
        .await
        .unwrap();
    let replayed_events_total = commands * (commands - 1) / 2;

    BenchStats {
        mode: "event_only",
        workload: "fixed",
        commands,
        events_written,
        snapshots_written: 0,
        replayed_events_total,
        max_replayed_per_load: commands.saturating_sub(1),
        snapshot_payload_bytes_written: 0,
        snapshot_encoded_bytes_written: 0,
        events_table_bytes: table_bytes(pool, "events").await,
        snapshots_table_bytes: table_bytes(pool, "aggregate_snapshots").await,
        total_elapsed,
        p50: percentile(&latencies, 50),
        p95: percentile(&latencies, 95),
        conflicts: 0,
    }
}

async fn run_growing_event_only(pool: &PgPool, commands: usize) -> BenchStats {
    let cqrs = postgres_cqrs::<GrowingEventOnly>(pool.clone(), vec![], ());
    let mut latencies = Vec::with_capacity(commands);
    let total_start = Instant::now();
    for i in 1..=commands {
        let t0 = Instant::now();
        cqrs.execute("grow-eo", format!("entry-{i:06}-padding-0123456789"))
            .await
            .unwrap();
        latencies.push(t0.elapsed());
    }
    let total_elapsed = total_start.elapsed();
    latencies.sort();
    let events_written: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(pool)
        .await
        .unwrap();
    let replayed_events_total = commands * (commands - 1) / 2;

    BenchStats {
        mode: "event_only",
        workload: "growing",
        commands,
        events_written,
        snapshots_written: 0,
        replayed_events_total,
        max_replayed_per_load: commands.saturating_sub(1),
        snapshot_payload_bytes_written: 0,
        snapshot_encoded_bytes_written: 0,
        events_table_bytes: table_bytes(pool, "events").await,
        snapshots_table_bytes: table_bytes(pool, "aggregate_snapshots").await,
        total_elapsed,
        p50: percentile(&latencies, 50),
        p95: percentile(&latencies, 95),
        conflicts: 0,
    }
}

async fn measure_contention_fixed<A>(pool: &PgPool, id: &str) -> u64
where
    A: Aggregate<Command = u64, Event = BenchEvent, Error = BenchError, Services = ()>
        + Snapshot
        + serde::Serialize
        + serde::de::DeserializeOwned
        + Send
        + Sync
        + 'static,
{
    let cqrs = Arc::new(CqrsFramework::new(
        pg_snapshot_store::<A>(pool.clone()),
        vec![],
        (),
    ));
    let conflicts = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let cqrs = Arc::clone(&cqrs);
        let conflicts = Arc::clone(&conflicts);
        let id = id.to_owned();
        tasks.push(tokio::spawn(async move {
            for _ in 0..10 {
                let mut attempts = 0usize;
                loop {
                    attempts += 1;
                    match cqrs.execute(&id, 1).await {
                        Ok(()) => break,
                        Err(AggregateError::AggregateConflict) if attempts < 64 => {
                            conflicts.fetch_add(1, Ordering::Relaxed);
                            tokio::task::yield_now().await;
                        }
                        Err(e) => panic!("contention bench error: {e}"),
                    }
                }
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    conflicts.load(Ordering::Relaxed)
}

async fn reset_tables(pool: &PgPool) {
    sqlx::query("TRUNCATE events, aggregate_snapshots")
        .execute(pool)
        .await
        .unwrap();
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn benchmark_event_only_vs_interval_1_and_100(pool: PgPool) {
    setup(&pool).await;
    sqlx::query(SNAPSHOTS_DDL).execute(&pool).await.unwrap();

    let mut results = Vec::new();

    // Fixed-size: 1,000 commands from empty state for each mode.
    reset_tables(&pool).await;
    let mut fixed_eo = run_fixed_event_only(&pool, 1000).await;
    // Measure contention separately on event-only
    let eo_cqrs = Arc::new(postgres_cqrs::<FixedEventOnly>(pool.clone(), vec![], ()));
    let eo_conflicts = Arc::new(AtomicU64::new(0));
    let mut eo_tasks = Vec::new();
    for _ in 0..4 {
        let cqrs = Arc::clone(&eo_cqrs);
        let conflicts = Arc::clone(&eo_conflicts);
        eo_tasks.push(tokio::spawn(async move {
            for _ in 0..10 {
                let mut attempts = 0usize;
                loop {
                    attempts += 1;
                    match cqrs.execute("fixed-eo-cont", 1).await {
                        Ok(()) => break,
                        Err(AggregateError::AggregateConflict) if attempts < 64 => {
                            conflicts.fetch_add(1, Ordering::Relaxed);
                            tokio::task::yield_now().await;
                        }
                        Err(e) => panic!("eo contention error: {e}"),
                    }
                }
            }
        }));
    }
    for t in eo_tasks {
        t.await.unwrap();
    }
    fixed_eo.conflicts = eo_conflicts.load(Ordering::Relaxed);
    results.push(fixed_eo);

    reset_tables(&pool).await;
    let mut fixed_1 = run_fixed_snap::<FixedSnap1>(&pool, "interval_1", 1000).await;
    assert_eq!(fixed_1.snapshots_written, 1000);
    assert_eq!(fixed_1.max_replayed_per_load, 0);
    fixed_1.conflicts = measure_contention_fixed::<FixedSnap1>(&pool, "fixed-1-cont").await;
    results.push(fixed_1);

    reset_tables(&pool).await;
    let mut fixed_100 = run_fixed_snap::<FixedSnap100>(&pool, "interval_100", 1000).await;
    assert_eq!(fixed_100.snapshots_written, 10);
    assert!(fixed_100.max_replayed_per_load <= 99);
    fixed_100.conflicts = measure_contention_fixed::<FixedSnap100>(&pool, "fixed-100-cont").await;
    results.push(fixed_100);

    // Growing aggregate: 300 commands from empty state for each mode.
    reset_tables(&pool).await;
    results.push(run_growing_event_only(&pool, 300).await);

    reset_tables(&pool).await;
    let grow_1 = run_growing_snap::<GrowingSnap1>(&pool, "interval_1", 300).await;
    assert_eq!(grow_1.snapshots_written, 300);
    assert_eq!(grow_1.max_replayed_per_load, 0);
    results.push(grow_1);

    reset_tables(&pool).await;
    let grow_100 = run_growing_snap::<GrowingSnap100>(&pool, "interval_100", 300).await;
    assert_eq!(grow_100.snapshots_written, 3);
    assert!(grow_100.max_replayed_per_load <= 99);
    results.push(grow_100);

    println!(
        "{:<13} {:<8} {:>6} {:>7} {:>6} {:>9} {:>7} {:>10} {:>10} {:>10} {:>10} {:>9} {:>7} {:>7} {:>9}",
        "mode",
        "workload",
        "cmds",
        "ev_wr",
        "sn_wr",
        "replayed",
        "max_rp",
        "sn_pay_b",
        "sn_enc_b",
        "ev_tbl_b",
        "sn_tbl_b",
        "total_ms",
        "p50_us",
        "p95_us",
        "conflicts"
    );
    for r in &results {
        println!(
            "{:<13} {:<8} {:>6} {:>7} {:>6} {:>9} {:>7} {:>10} {:>10} {:>10} {:>10} {:>9.1} {:>7} {:>7} {:>9}",
            r.mode,
            r.workload,
            r.commands,
            r.events_written,
            r.snapshots_written,
            r.replayed_events_total,
            r.max_replayed_per_load,
            r.snapshot_payload_bytes_written,
            r.snapshot_encoded_bytes_written,
            r.events_table_bytes,
            r.snapshots_table_bytes,
            r.total_elapsed.as_secs_f64() * 1000.0,
            r.p50.as_micros(),
            r.p95.as_micros(),
            r.conflicts
        );
    }
}

impl Snapshot for common::snapshot_fixture::DeterministicCounter {
    const EVERY: std::num::NonZeroU64 = std::num::NonZeroU64::new(100).unwrap();
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn seeded_uniform(pool: PgPool) {
    run_seeded(pool, workload::Traffic::Uniform).await;
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn seeded_skewed(pool: PgPool) {
    run_seeded(pool, workload::Traffic::Skewed).await;
}

async fn run_seeded(pool: PgPool, traffic: workload::Traffic) {
    setup(&pool).await;
    sqlx::query(SNAPSHOTS_DDL).execute(&pool).await.unwrap();
    workload::run(&pool, traffic, || pg_snapshot_store(pool.clone())).await;
    let persisted: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM aggregate_snapshots)")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(persisted, "the trace must cross the snapshot threshold");
}
