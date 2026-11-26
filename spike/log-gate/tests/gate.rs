//! THE GATE: 16 concurrent writers, 10,000 events, concurrent fenced consumers.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::{
    SinkHandler, TestDb, append, delivery_report, is_conflict, setup, sink_count, wait_for_sink,
};
use log_gate::subscription::RunStats;
use log_gate::{CaptureOptions, Fencing, Subscription, SubscriptionConfig};
use tokio::sync::watch;

const TOTAL: i64 = 10_000;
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

/// Spawns the 16 writers. Each loop: reserve 1..=5 events from the budget,
/// pick an aggregate (25 % one of 4 hot ones shared by all writers, else one of
/// 800 cold ones, also shared), append in one transaction, 3 % of
/// transactions sleep 20-120 ms before commit (so later xids commit first),
/// retry on PK conflict.
fn spawn_writers(pool: &sqlx::PgPool, stats: &Arc<WriteStats>) -> Vec<tokio::task::JoinHandle<()>> {
    let budget = Arc::new(AtomicI64::new(TOTAL));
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
                    let Ok(prev) = budget.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |b| {
                        (b > 0).then(|| b - want.min(b))
                    }) else {
                        return;
                    };
                    let count = want.min(prev);
                    let agg = if rng.u8(0..100) < 25 {
                        format!("hot-{}", rng.usize(0..HOT))
                    } else {
                        format!("agg-{}", rng.usize(0..COLD))
                    };
                    let sleep =
                        (rng.u8(0..100) < 3).then(|| Duration::from_millis(rng.u64(20..120)));
                    loop {
                        match append(&pool, "events", "Gate", &agg, count, sleep).await {
                            Ok(()) => break,
                            Err(e) if is_conflict(&e) => {
                                stats.conflicts.fetch_add(1, Ordering::Relaxed);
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

fn spawn_consumer(
    sub: Subscription,
    consumer: &str,
    shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<RunStats> {
    let mut handler = SinkHandler::new(sub.name(), consumer);
    tokio::spawn(async move {
        sub.run(&mut handler, shutdown)
            .await
            .expect("consumer failed")
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn gate_16_writers_10k_events_exactly_once() {
    let db = TestDb::new("gate", 40).await;
    let pool = db.pool.clone();
    setup(&pool, "events", CaptureOptions::default()).await;

    let config = SubscriptionConfig {
        batch_size: 200,
        ..SubscriptionConfig::default()
    };
    let (stop_tx, stop_rx) = watch::channel(false);
    // Two competing consumers on "gate" (fenced by FOR UPDATE) and an
    // independent subscription "solo".
    let gate = Subscription::new(pool.clone(), "gate", config)
        .await
        .unwrap();
    let solo = Subscription::new(pool.clone(), "solo", config)
        .await
        .unwrap();
    let consumers = vec![
        (
            "gate",
            "a",
            spawn_consumer(gate.clone(), "a", stop_rx.clone()),
        ),
        (
            "gate",
            "b",
            spawn_consumer(gate.clone(), "b", stop_rx.clone()),
        ),
        (
            "solo",
            "s",
            spawn_consumer(solo.clone(), "s", stop_rx.clone()),
        ),
    ];

    let stats = Arc::new(WriteStats::default());
    let start = Instant::now();
    for w in spawn_writers(&pool, &stats) {
        w.await.unwrap();
    }
    let write_elapsed = start.elapsed();
    let in_sink_at_write_end = sink_count(&pool, "gate").await;

    let catch_up_gate = wait_for_sink(&pool, "gate", TOTAL, Duration::from_secs(120)).await;
    let catch_up_solo = wait_for_sink(&pool, "solo", TOTAL, Duration::from_secs(120)).await;
    // Give stray consumers a chance to deliver duplicates if fencing were broken.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    stop_tx.send(true).unwrap();
    let mut run_stats = Vec::new();
    for (sub, consumer, handle) in consumers {
        run_stats.push((sub, consumer, handle.await.unwrap()));
    }

    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    let logged: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    let hot_max: Vec<(String, i64)> = sqlx::query_as(
        "SELECT aggregate_id, max(sequence) FROM events WHERE aggregate_id LIKE 'hot-%' GROUP BY 1 ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let gate_report = delivery_report(&pool, "events", "gate").await;
    let solo_report = delivery_report(&pool, "events", "solo").await;

    println!("=== GATE ===");
    println!(
        "writes: {events} events in {} tx ({} multi-event, {} sleepy) by {WRITERS} writers in {write_elapsed:?} = {:.0} events/s; {} PK-conflict retries",
        stats.transactions.load(Ordering::Relaxed),
        stats.multi_event_tx.load(Ordering::Relaxed),
        stats.sleepy_tx.load(Ordering::Relaxed),
        events as f64 / write_elapsed.as_secs_f64(),
        stats.conflicts.load(Ordering::Relaxed),
    );
    println!("hot aggregates (id, last sequence): {hot_max:?}");
    println!(
        "gate: {in_sink_at_write_end} delivered when writers finished; caught up {catch_up_gate:?} later (solo {catch_up_solo:?})"
    );
    println!("gate report: {gate_report:#?}");
    println!("solo report: {solo_report:#?}");
    for (sub, consumer, s) in &run_stats {
        println!("consumer {sub}/{consumer}: {s:?}");
    }

    assert_eq!(events, TOTAL);
    assert_eq!(logged, TOTAL);
    gate_report.assert_exactly_once_in_order(TOTAL);
    solo_report.assert_exactly_once_in_order(TOTAL);
    // Both competing consumers did real work, so exactly-once was not just
    // one consumer starving the other.
    assert_eq!(gate_report.per_consumer.len(), 2, "{gate_report:#?}");
    assert!(
        stats.conflicts.load(Ordering::Relaxed) > 0,
        "hot aggregates never conflicted"
    );
    let cp = gate.checkpoint().await.unwrap();
    let max_cursor: (String, i64) = sqlx::query_as(
        "SELECT l.tx::text, l.position FROM flow_log l ORDER BY l.tx DESC, l.position DESC LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((cp.tx.to_string(), cp.position), max_cursor);

    db.drop_db().await;
}

/// Negative control: the same competing-consumer setup WITHOUT the
/// `FOR UPDATE` fence duplicates events into the sink.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfenced_competing_consumers_duplicate() {
    let db = TestDb::new("unfenced", 12).await;
    let pool = db.pool.clone();
    setup(&pool, "events", CaptureOptions::default()).await;
    for i in 0..2_000 {
        append(&pool, "events", "Gate", &format!("agg-{}", i % 50), 1, None)
            .await
            .unwrap();
    }
    let config = SubscriptionConfig {
        batch_size: 50,
        fencing: Fencing::Unfenced,
        ..SubscriptionConfig::default()
    };
    let sub = Subscription::new(pool.clone(), "unfenced", config)
        .await
        .unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut handles = Vec::new();
    for c in ["a", "b"] {
        let sub = sub.clone();
        let stop = stop_rx.clone();
        let mut handler = SinkHandler::new("unfenced", c);
        handler.delay = Some(Duration::from_millis(2));
        handles.push(tokio::spawn(
            async move { sub.run(&mut handler, stop).await },
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let distinct: i64 = sqlx::query_scalar(
            "SELECT count(DISTINCT (aggregate_type, aggregate_id, sequence)) FROM sink",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if distinct >= 2_000 || Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop_tx.send(true).unwrap();
    for h in handles {
        // Without fencing the ordering guard may also trip (a lagging consumer
        // re-delivers); either outcome demonstrates the hazard.
        let _ = h.await.unwrap();
    }
    let report = delivery_report(&pool, "events", "unfenced").await;
    println!("unfenced report: {report:#?}");
    assert!(
        report.delivered > report.distinct,
        "expected duplicates without FOR UPDATE: {report:#?}"
    );
    db.drop_db().await;
}
