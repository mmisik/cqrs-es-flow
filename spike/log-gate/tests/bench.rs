//! Throughput measurements (not assertions). Run explicitly:
//! `cargo test --release --test bench -- --ignored --nocapture --test-threads=1`
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]

mod common;

use std::time::{Duration, Instant};

use common::{
    SinkHandler, TestDb, append, create_events_table, create_sink, delivery_report, wait_for_sink,
};
use log_gate::{
    BatchOutcome, CaptureOptions, Subscription, SubscriptionConfig, install_capture, install_schema,
};
use tokio::sync::watch;

const WRITERS: usize = 16;
const PER_WRITER: usize = 1_250; // 20,000 single-event transactions

#[derive(Debug, Clone, Copy)]
enum Mode {
    NoTrigger,
    TriggerNoNotify,
    TriggerNotify,
    TriggerNotifyStrict,
    TriggerNotifyWithConsumers,
    /// No NOTIFY; consumers poll every 50 ms with the lock-free peek.
    TriggerNoNotifyPolling50ms,
}

async fn write_load(pool: &sqlx::PgPool) -> Duration {
    let start = Instant::now();
    let handles: Vec<_> = (0..WRITERS)
        .map(|w| {
            let pool = pool.clone();
            tokio::spawn(async move {
                for i in 0..PER_WRITER {
                    // 10 events per aggregate, no contention between writers.
                    append(
                        &pool,
                        "events",
                        "Bench",
                        &format!("w{w}-{}", i / 10),
                        1,
                        None,
                    )
                    .await
                    .unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.await.unwrap();
    }
    start.elapsed()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark"]
async fn bench_write_overhead() {
    let total = (WRITERS * PER_WRITER) as f64;
    for mode in [
        Mode::NoTrigger,
        Mode::TriggerNoNotify,
        Mode::TriggerNotify,
        Mode::TriggerNotifyStrict,
        Mode::TriggerNotifyWithConsumers,
        Mode::TriggerNoNotifyPolling50ms,
    ] {
        let db = TestDb::new("bench", 30).await;
        let pool = db.pool.clone();
        create_events_table(&pool, "events").await;
        create_sink(&pool).await;
        install_schema(&pool).await.unwrap();
        let options = match mode {
            Mode::NoTrigger => None,
            Mode::TriggerNoNotify | Mode::TriggerNoNotifyPolling50ms => Some(CaptureOptions {
                notify: false,
                ..CaptureOptions::default()
            }),
            Mode::TriggerNotifyStrict => Some(CaptureOptions {
                strict_order: true,
                ..CaptureOptions::default()
            }),
            Mode::TriggerNotify | Mode::TriggerNotifyWithConsumers => {
                Some(CaptureOptions::default())
            }
        };
        if let Some(o) = options {
            install_capture(&pool, "events", o).await.unwrap();
        }
        let (stop_tx, stop_rx) = watch::channel(false);
        let mut consumers = Vec::new();
        if matches!(
            mode,
            Mode::TriggerNotifyWithConsumers | Mode::TriggerNoNotifyPolling50ms
        ) {
            let config = SubscriptionConfig {
                poll_interval: if matches!(mode, Mode::TriggerNoNotifyPolling50ms) {
                    Duration::from_millis(50)
                } else {
                    SubscriptionConfig::default().poll_interval
                },
                ..SubscriptionConfig::default()
            };
            for (name, c) in [("x", "a"), ("x", "b"), ("y", "c")] {
                let sub = Subscription::new(pool.clone(), name, config).await.unwrap();
                let stop = stop_rx.clone();
                consumers.push(tokio::spawn(async move {
                    sub.run(&mut SinkHandler::new(name, c), stop).await.unwrap()
                }));
            }
        }
        let elapsed = write_load(&pool).await;
        let mut extra = String::new();
        if !consumers.is_empty() {
            let lag_x = wait_for_sink(&pool, "x", total as i64, Duration::from_secs(120)).await;
            let lag_y = wait_for_sink(&pool, "y", total as i64, Duration::from_secs(120)).await;
            stop_tx.send(true).unwrap();
            for c in consumers {
                let s = c.await.unwrap();
                extra.push_str(&format!(" [{s:?}]"));
            }
            let rx = delivery_report(&pool, "events", "x").await;
            let ry = delivery_report(&pool, "events", "y").await;
            rx.assert_exactly_once_in_order(total as i64);
            ry.assert_exactly_once_in_order(total as i64);
            extra = format!(
                "; consumers caught up {lag_x:.0?} / {lag_y:.0?} after writers; \
                 latency ms p50/p99/max x {:.0}/{:.0}/{:.0} y {:.0}/{:.0}/{:.0}{extra}",
                rx.latency_ms_p50,
                rx.latency_ms_p99,
                rx.latency_ms_max,
                ry.latency_ms_p50,
                ry.latency_ms_p99,
                ry.latency_ms_max
            );
        }
        println!(
            "{mode:?}: {total} single-event tx by {WRITERS} writers in {elapsed:.2?} = {:.0} tx/s{extra}",
            total / elapsed.as_secs_f64()
        );
        drop(stop_tx);
        db.drop_db().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark"]
async fn bench_reader_drain() {
    let db = TestDb::new("benchread", 8).await;
    let pool = db.pool.clone();
    create_events_table(&pool, "events").await;
    create_sink(&pool).await;
    install_schema(&pool).await.unwrap();
    install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    // 100k events, 100 per transaction, 1000 aggregates.
    for t in 0..1_000 {
        sqlx::query(
            "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
             SELECT 'Bench', 'a-' || $1, g, 'E', '1.0', '{\"Appended\": {\"n\": 1}}', '{}'
               FROM generate_series(1, 100) g",
        )
        .bind(t)
        .execute(&pool)
        .await
        .unwrap();
    }
    for batch_size in [100_i64, 500, 2_000] {
        let name = format!("drain-{batch_size}");
        let sub = Subscription::new(
            pool.clone(),
            name.clone(),
            SubscriptionConfig {
                batch_size,
                ..SubscriptionConfig::default()
            },
        )
        .await
        .unwrap();
        let mut h = SinkHandler::new(&name, "c");
        let start = Instant::now();
        let mut n = 0;
        while n < 100_000 {
            match sub.run_once(&mut h).await.unwrap() {
                BatchOutcome::Delivered { events, .. } => n += events,
                _ => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
        let e = start.elapsed();
        println!(
            "drain 100k, batch {batch_size}, sink insert per batch: {e:.2?} = {:.0} events/s",
            100_000.0 / e.as_secs_f64()
        );
    }
    db.drop_db().await;
}
