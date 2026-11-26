//! Real postgres-es 0.5 commands through `postgres_cqrs` with the capture trigger installed,
//! consumed by the real worker.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateError};
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::Worker;
use postgres_es::postgres_cqrs;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn stock_postgres_es_commands_are_logged_and_delivered_in_order(pool: PgPool) {
    setup(&pool).await;
    let token = CancellationToken::new();
    let rt = Worker::builder(store(&pool))
        .event_handler(SinkEventHandler::<Sink>::new("c"))
        .config(cqrs_es_flow::WorkerConfig::default().with_poll_interval(Duration::from_millis(50)))
        .build()
        .unwrap();
    let running = {
        let rt = rt.clone();
        let token = token.clone();
        tokio::spawn(async move { rt.run(token).await })
    };

    // Event-store mode (no snapshots): see the README about postgres-es 0.5's snapshot store.
    let cqrs = Arc::new(postgres_cqrs::<Counter>(pool.clone(), vec![], ()));
    let mut writers = Vec::new();
    for w in 0..8u64 {
        let cqrs = Arc::clone(&cqrs);
        writers.push(tokio::spawn(async move {
            let mut rng = fastrand::Rng::with_seed(w);
            for _ in 0..25 {
                let id = format!("c-{}", rng.usize(0..5));
                let times = rng.u64(1..=3);
                loop {
                    let mut meta = HashMap::new();
                    meta.insert("writer".to_owned(), w.to_string());
                    match cqrs.execute_with_metadata(&id, Add { times }, meta).await {
                        Ok(()) => break,
                        Err(AggregateError::AggregateConflict) => tokio::task::yield_now().await,
                        Err(e) => panic!("{id}: {e}"),
                    }
                }
            }
        }));
    }
    for w in writers {
        w.await.unwrap();
    }

    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(total >= 200, "{total}");
    eventually("delivery", Duration::from_secs(60), || async {
        sink_count(&pool, "sink").await >= total
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    token.cancel();
    running.await.unwrap().unwrap();

    let logged: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(logged, total);
    DeliveryReport::load(&pool, "sink")
        .await
        .assert_exactly_once_in_order(total);
    let info =
        sqlx::query_scalar::<_, bool>("SELECT parked FROM flow_checkpoints WHERE name = 'sink'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!info, "stock postgres-es never trips the ordering guard");

    let mismatched: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events e JOIN flow_log l USING (aggregate_type, aggregate_id, sequence)
          WHERE e.payload::jsonb IS DISTINCT FROM l.payload
             OR e.metadata::jsonb IS DISTINCT FROM l.metadata
             OR e.event_type <> l.event_type",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(mismatched, 0);
    let with_meta: i64 =
        sqlx::query_scalar("SELECT count(*) FROM flow_log WHERE metadata ? 'writer'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(with_meta, total);
}
