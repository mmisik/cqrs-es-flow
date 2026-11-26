//! The capture trigger under stock postgres-es 0.5 / cqrs-es 0.5 writes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::{
    SinkHandler, TestDb, create_events_table, create_sink, delivery_report, wait_for_sink,
};
use cqrs_es::event_sink::EventSink;
use cqrs_es::persist::PersistedEventStore;
use cqrs_es::{Aggregate, AggregateError, CqrsFramework, DomainEvent};
use log_gate::{CaptureOptions, Subscription, SubscriptionConfig, install_capture, install_schema};
use postgres_es::{PostgresEventRepository, postgres_cqrs, postgres_snapshot_cqrs};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::watch;

#[derive(Debug, Default, Serialize, Deserialize)]
struct Counter {
    total: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum CounterEvent {
    Added { total: u64 },
}

impl DomainEvent for CounterEvent {
    fn event_type(&self) -> String {
        "Added".into()
    }
    fn event_version(&self) -> String {
        "1.0".into()
    }
}

enum CounterCommand {
    /// Emits `times` events in one command (one transaction).
    Add { times: u64 },
}

#[derive(Debug, thiserror::Error)]
#[error("counter error")]
struct CounterError;

impl Aggregate for Counter {
    const TYPE: &'static str = "Counter";
    type Command = CounterCommand;
    type Event = CounterEvent;
    type Error = CounterError;
    type Services = ();

    async fn handle(
        &mut self,
        command: Self::Command,
        _services: &Self::Services,
        sink: &EventSink<Self>,
    ) -> Result<(), Self::Error> {
        let CounterCommand::Add { times } = command;
        for _ in 0..times {
            let total = self.total + 1;
            sink.write(CounterEvent::Added { total }, self).await;
        }
        Ok(())
    }

    fn apply(&mut self, event: Self::Event) {
        let CounterEvent::Added { total } = event;
        self.total = total;
    }
}

/// Executes with optimistic-concurrency retry; `false` if it gave up after
/// `max_attempts` conflicts.
async fn execute_with_retry<E>(
    cqrs: &CqrsFramework<Counter, E>,
    id: &str,
    times: u64,
    conflicts: &AtomicU64,
    max_attempts: u32,
) -> bool
where
    E: cqrs_es::EventStore<Counter>,
{
    for _ in 0..max_attempts {
        match cqrs.execute(id, CounterCommand::Add { times }).await {
            Ok(()) => return true,
            Err(AggregateError::AggregateConflict) => {
                conflicts.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
            Err(e) => panic!("{id}: {e}"),
        }
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stock_postgres_es_commands_are_captured_in_order() {
    let db = TestDb::new("pges", 30).await;
    let pool = db.pool.clone();
    create_events_table(&pool, "events").await;
    install_schema(&pool).await.unwrap();
    install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    create_sink(&pool).await;

    let (stop_tx, stop_rx) = watch::channel(false);
    let sub = Subscription::new(pool.clone(), "pe", SubscriptionConfig::default())
        .await
        .unwrap();
    let consumers: Vec<_> = ["a", "b"]
        .into_iter()
        .map(|c| {
            let sub = sub.clone();
            let stop = stop_rx.clone();
            let mut h = SinkHandler::new("pe", c);
            tokio::spawn(async move { sub.run(&mut h, stop).await.unwrap() })
        })
        .collect();

    let cqrs = Arc::new(postgres_cqrs::<Counter>(pool.clone(), vec![], ()));
    let conflicts = Arc::new(AtomicU64::new(0));
    let acked = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let writers: Vec<_> = (0..8u64)
        .map(|w| {
            let cqrs = cqrs.clone();
            let conflicts = conflicts.clone();
            let acked = acked.clone();
            tokio::spawn(async move {
                let mut rng = fastrand::Rng::with_seed(w);
                for _ in 0..60 {
                    let times = rng.u64(1..=3);
                    let id = format!("c-{}", rng.usize(0..6));
                    assert!(execute_with_retry(&cqrs, &id, times, &conflicts, u32::MAX).await);
                    acked.fetch_add(times, Ordering::Relaxed);
                }
            })
        })
        .collect();
    for w in writers {
        w.await.unwrap();
    }
    let elapsed = start.elapsed();
    let acked = i64::try_from(acked.load(Ordering::Relaxed)).unwrap();
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        total, acked,
        "event store: every acknowledged event stored once"
    );
    wait_for_sink(&pool, "pe", total, Duration::from_secs(60)).await;
    stop_tx.send(true).unwrap();
    for c in consumers {
        c.await.unwrap();
    }

    let report = delivery_report(&pool, "events", "pe").await;
    println!(
        "postgres-es: {total} events via 480 commands in {elapsed:?}, {} conflicts retried; {report:#?}",
        conflicts.load(Ordering::Relaxed)
    );
    report.assert_exactly_once_in_order(total);

    let mismatches: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events e
           JOIN flow_log l USING (aggregate_type, aggregate_id, sequence)
          WHERE l.payload <> e.payload::jsonb OR l.metadata <> e.metadata::jsonb
             OR l.event_type <> e.event_type OR l.event_version <> e.event_version",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(mismatches, 0);
    assert_eq!(wrong_totals(&pool).await, 0);
    db.drop_db().await;
}

/// `PostgresEventRepository::with_tables` + an installer given the same name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn custom_events_table_via_with_tables() {
    let db = TestDb::new("pgtables", 10).await;
    let pool = db.pool.clone();
    create_events_table(&pool, "domain_events").await;
    install_schema(&pool).await.unwrap();
    // Mixed case on purpose: postgres-es splices the name unquoted, so
    // Postgres folds it; the installer folds identically.
    install_capture(&pool, "Domain_Events", CaptureOptions::default())
        .await
        .unwrap();
    create_sink(&pool).await;

    let repo = PostgresEventRepository::new(pool.clone()).with_tables("Domain_Events", "snapshots");
    let cqrs = CqrsFramework::new(PersistedEventStore::new_event_store(repo), vec![], ());
    let conflicts = AtomicU64::new(0);
    for i in 0..20 {
        assert!(execute_with_retry(&cqrs, &format!("x-{}", i % 3), 2, &conflicts, u32::MAX).await);
    }
    let sub = Subscription::new(pool.clone(), "t", SubscriptionConfig::default())
        .await
        .unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let handle = tokio::spawn({
        let sub = sub.clone();
        async move {
            sub.run(&mut SinkHandler::new("t", "c"), stop_rx)
                .await
                .unwrap()
        }
    });
    wait_for_sink(&pool, "t", 40, Duration::from_secs(30)).await;
    stop_tx.send(true).unwrap();
    handle.await.unwrap();
    delivery_report(&pool, "domain_events", "t")
        .await
        .assert_exactly_once_in_order(40);
    db.drop_db().await;
}

/// postgres-es 0.5's SNAPSHOT store under concurrent commands. Not a log
/// test as such: it records the upstream anomalies (see FINDINGS.md) and
/// checks that, whatever postgres-es does, the log mirrors the events table
/// exactly once and in order. Retries are capped because the snapshot store
/// can livelock (permanent AggregateConflict) once its snapshots table holds
/// two rows for one aggregate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_store_anomalies_do_not_affect_the_log() {
    let db = TestDb::new("pgsnap", 20).await;
    let pool = db.pool.clone();
    create_events_table(&pool, "events").await;
    install_schema(&pool).await.unwrap();
    install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    create_sink(&pool).await;

    let snap = Arc::new(postgres_snapshot_cqrs::<Counter>(
        pool.clone(),
        vec![],
        3,
        (),
    ));
    let conflicts = Arc::new(AtomicU64::new(0));
    let acked = Arc::new(AtomicU64::new(0));
    let gave_up = Arc::new(AtomicU64::new(0));
    let writers: Vec<_> = (0..8u64)
        .map(|w| {
            let snap = snap.clone();
            let conflicts = conflicts.clone();
            let acked = acked.clone();
            let gave_up = gave_up.clone();
            tokio::spawn(async move {
                let mut rng = fastrand::Rng::with_seed(100 + w);
                for _ in 0..40 {
                    let times = rng.u64(1..=3);
                    let id = format!("s-{}", rng.usize(0..4));
                    if execute_with_retry(&snap, &id, times, &conflicts, 200).await {
                        acked.fetch_add(times, Ordering::Relaxed);
                    } else {
                        gave_up.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
        })
        .collect();
    for w in writers {
        w.await.unwrap();
    }
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    let dup_snapshots: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT 1 FROM snapshots GROUP BY aggregate_type, aggregate_id HAVING count(*) > 1) d",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let wrong_totals = wrong_totals(&pool).await;
    println!(
        "snapshot store: {} events acknowledged, {stored} stored, {} commands abandoned after 200 conflicts, \
         {} conflicts, {dup_snapshots} aggregates with >1 snapshot row, {wrong_totals} aggregates whose state diverged",
        acked.load(Ordering::Relaxed),
        gave_up.load(Ordering::Relaxed),
        conflicts.load(Ordering::Relaxed),
    );
    let sub = Subscription::new(pool.clone(), "snap", SubscriptionConfig::default())
        .await
        .unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let handle = tokio::spawn({
        let sub = sub.clone();
        async move {
            sub.run(&mut SinkHandler::new("snap", "c"), stop_rx)
                .await
                .unwrap()
        }
    });
    wait_for_sink(&pool, "snap", stored, Duration::from_secs(30)).await;
    stop_tx.send(true).unwrap();
    handle.await.unwrap();
    delivery_report(&pool, "events", "snap")
        .await
        .assert_exactly_once_in_order(stored);
    db.drop_db().await;
}

/// Aggregates whose last event's `total` differs from its event count.
async fn wrong_totals(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM (
             SELECT aggregate_id, max(sequence) AS n,
                    max((payload -> 'Added' ->> 'total')::bigint) AS total
               FROM flow_log GROUP BY aggregate_id) t
          WHERE n <> total",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}
