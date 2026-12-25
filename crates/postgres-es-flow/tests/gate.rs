//! The phase-0 gate, against the REAL store and the REAL worker: 16 concurrent writers,
//! hot aggregates, multi-event and slow-committing transactions, and two workers ("processes")
//! competing for the same subscription. Every event must reach the sink exactly once, in
//! per-aggregate order.
#![allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout
)]

mod common;
#[path = "common/workload.rs"]
mod workload;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::*;
use cqrs_es_flow::{Worker, WorkerConfig};
use postgres_es_flow::{PgFlowStore, PgFlowStoreOptions};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio_util::sync::CancellationToken;

const WRITERS: usize = 16;
const HOT: usize = 4;
const COLD: usize = 800;

#[derive(Default)]
struct WriteStats {
    transactions: AtomicU64,
    conflicts: AtomicU64,
    multi_event_tx: AtomicU64,
    sleepy_tx: AtomicU64,
}

/// Each loop: reserve 1..=5 events, pick an aggregate (25 % one of 4 hot ones shared by all
/// writers, else one of 800 cold ones), append in one transaction (3 % sleep 20-120 ms before
/// commit so later xids commit first), retry on PK conflict.
fn spawn_writers(
    pool: &PgPool,
    stats: &Arc<WriteStats>,
    total: i64,
) -> Vec<tokio::task::JoinHandle<()>> {
    let budget = Arc::new(AtomicI64::new(total));
    (0..WRITERS)
        .map(|w| {
            let pool = pool.clone();
            let budget = budget.clone();
            let stats = stats.clone();
            tokio::spawn(async move {
                let mut rng = fastrand::Rng::with_seed(0x5eed + w as u64);
                loop {
                    let want = if rng.u8(0..100) < 30 {
                        rng.i64(2..=5)
                    } else {
                        1
                    };
                    let mut remaining = budget.load(Ordering::SeqCst);
                    let count = loop {
                        if remaining <= 0 {
                            return;
                        }
                        let count = want.min(remaining);
                        match budget.compare_exchange_weak(
                            remaining,
                            remaining - count,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        ) {
                            Ok(_) => break count,
                            Err(current) => remaining = current,
                        }
                    };
                    let agg = if rng.u8(0..100) < 25 {
                        format!("hot-{}", rng.usize(0..HOT))
                    } else {
                        format!("agg-{}", rng.usize(0..COLD))
                    };
                    let sleep =
                        (rng.u8(0..100) < 3).then(|| Duration::from_millis(rng.u64(20..120)));
                    for attempt in 1..=64 {
                        match append(&pool, "Gate", &agg, count, sleep).await {
                            Ok(()) => break,
                            Err(e) if is_conflict(&e) => {
                                stats.conflicts.fetch_add(1, Ordering::Relaxed);
                                assert!(
                                    attempt < 64,
                                    "writer {w} exhausted 64 attempts on {agg}: {e}"
                                );
                                tokio::task::yield_now().await;
                            }
                            Err(e) => panic!("writer {w}: {e}"),
                        }
                    }
                    stats.transactions.fetch_add(1, Ordering::Relaxed);
                    if count > 1 {
                        stats.multi_event_tx.fetch_add(1, Ordering::Relaxed);
                    }
                    if sleep.is_some() {
                        stats.sleepy_tx.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
        })
        .collect()
}

fn worker(pool: &PgPool, consumer: &str, with_solo: bool) -> Worker {
    let store = PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_peek_interval(Duration::from_millis(25)),
    );
    let mut b = Worker::builder(store)
        .config(
            WorkerConfig::default()
                .with_subscription_batch(200)
                .with_poll_interval(Duration::from_millis(100)),
        )
        .event_handler(SinkEventHandler::<Gate>::new(consumer));
    if with_solo {
        b = b.event_handler(SinkEventHandler::<Solo>::new("s"));
    }
    b.build().unwrap()
}

async fn run_gate(pool: PgPool, total: i64) {
    let token = CancellationToken::new();
    let rt_a = worker(&pool, "a", true);
    let rt_b = worker(&pool, "b", false);
    let stats = Arc::new(WriteStats::default());
    let start = Instant::now();
    // Establish a handoff on the same stream before starting the competing workers. An
    // uncoordinated run may legitimately have one worker win every checkpoint lock.
    for (worker, delivered) in [(&rt_a, 1), (&rt_b, 2)] {
        append(&pool, "Gate", "handoff", 1, None).await.unwrap();
        stats.transactions.fetch_add(1, Ordering::Relaxed);
        eventually("handoff event", Duration::from_secs(30), || async {
            worker.run_once().await.unwrap();
            sink_count(&pool, "gate").await == delivered
        })
        .await;
    }

    // Both workers now compete for "gate". Only the first consumes "solo".
    let handles: Vec<_> = [rt_a, rt_b]
        .into_iter()
        .map(|rt| {
            let token = token.clone();
            tokio::spawn(async move { rt.run(token).await })
        })
        .collect();

    for w in spawn_writers(&pool, &stats, total - 2) {
        w.await.unwrap();
    }
    let write_elapsed = start.elapsed();
    let at_write_end = sink_count(&pool, "gate").await;

    let caught_up = Instant::now();
    for sub in ["gate", "solo"] {
        eventually(sub, Duration::from_secs(180), || async {
            sink_count(&pool, sub).await >= total
        })
        .await;
    }
    let catch_up = caught_up.elapsed();
    // Let stray consumers deliver duplicates if fencing were broken.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    token.cancel();
    for h in handles {
        h.await.unwrap().unwrap();
    }

    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    let logged: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    let gate = DeliveryReport::load(&pool, "gate").await;
    let solo = DeliveryReport::load(&pool, "solo").await;
    let parked: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_checkpoints WHERE parked")
        .fetch_one(&pool)
        .await
        .unwrap();

    println!("=== GATE ({total} events) ===");
    println!(
        "writes: {events} events in {} tx ({} multi-event, {} sleepy) by {WRITERS} writers in {write_elapsed:?} = {:.0} events/s; {} PK-conflict retries",
        stats.transactions.load(Ordering::Relaxed),
        stats.multi_event_tx.load(Ordering::Relaxed),
        stats.sleepy_tx.load(Ordering::Relaxed),
        events as f64 / write_elapsed.as_secs_f64(),
        stats.conflicts.load(Ordering::Relaxed),
    );
    println!("gate: {at_write_end} delivered when writers finished; caught up {catch_up:?} later");
    println!("gate report: {gate:?}");
    println!("solo report: {solo:?}");

    assert_eq!(events, total);
    assert_eq!(logged, total);
    assert_eq!(parked, 0, "nothing may park");
    gate.assert_exactly_once_in_order(total);
    solo.assert_exactly_once_in_order(total);
    assert_eq!(
        gate.per_consumer.len(),
        2,
        "both workers must have delivered events during the handoff: {gate:?}"
    );
    assert!(
        stats.conflicts.load(Ordering::Relaxed) > 0,
        "hot aggregates never conflicted"
    );
    let head: (String, i64) =
        sqlx::query_as("SELECT tx::text, position FROM flow_checkpoints WHERE name = 'gate'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let max: (String, i64) = sqlx::query_as(
        "SELECT l.tx::text, l.position FROM flow_log l ORDER BY l.tx DESC, l.position DESC LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(head, max, "final checkpoint is the log head");
}

async fn big_pool(pool: &PgPool) -> PgPool {
    PgPoolOptions::new()
        .max_connections(40)
        .acquire_timeout(Duration::from_secs(60))
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

/// 10k events finish in about 12 s even in a debug build, so the full gate always runs.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn gate_16_writers_10k_events_two_workers_exactly_once(pool: PgPool) {
    let pool = big_pool(&pool).await;
    setup(&pool).await;
    run_gate(pool, 10_000).await;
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
    workload::run(&pool, traffic, || {
        cqrs_es::persist::PersistedEventStore::new_event_store(
            postgres_es::PostgresEventRepository::new(pool.clone()),
        )
    })
    .await;
}
