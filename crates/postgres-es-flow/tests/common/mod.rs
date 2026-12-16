//! Shared fixtures: the postgres-es events table, a raw "postgres-es style" writer, a sink
//! handler writing through `PgTx`, and the real `PgFlowStore` they run on.
#![allow(
    dead_code,
    unreachable_pub,
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used
)]

pub mod snapshot_fixture;

use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use cqrs_es_flow::log::{Filter, LogEvent};
use cqrs_es_flow::{EventHandler, EventHandlerError, FlowError, FlowTx};
use postgres_es_flow::{CaptureOptions, PgFlowStore, PgTx, install_capture};
use sqlx::PgPool;

/// postgres-es 0.5.0 `db/init.sql`, events table.
pub const EVENTS_DDL: &str = "CREATE TABLE events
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

pub async fn create_events_table(pool: &PgPool) {
    sqlx::query(EVENTS_DDL).execute(pool).await.unwrap();
}

/// Events table, sink table, capture trigger (defaults: no notify, backfill).
pub async fn setup(pool: &PgPool) {
    setup_with(pool, CaptureOptions::default()).await;
}

pub async fn setup_with(pool: &PgPool, options: CaptureOptions) {
    create_events_table(pool).await;
    sqlx::query(
        "CREATE TABLE sink
         (
             id             bigserial PRIMARY KEY,
             subscription   text   NOT NULL,
             consumer       text   NOT NULL,
             aggregate_type text   NOT NULL,
             aggregate_id   text   NOT NULL,
             sequence       bigint NOT NULL,
             position       bigint NOT NULL,
             tx             text   NOT NULL
         )",
    )
    .execute(pool)
    .await
    .unwrap();
    install_capture(pool, "events", options).await.unwrap();
}

/// One raw postgres-es style append: read `max(sequence)` (no xid yet), insert `count` events,
/// optionally sleep before commit.
pub async fn append(
    pool: &PgPool,
    aggregate_type: &str,
    aggregate_id: &str,
    count: i64,
    sleep_before_commit: Option<Duration>,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    let current: i64 = sqlx::query_scalar(
        "SELECT coalesce(max(sequence), 0) FROM events WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .fetch_one(&mut *tx)
    .await?;
    for i in 1..=count {
        insert_event(&mut tx, aggregate_type, aggregate_id, current + i).await?;
    }
    if let Some(d) = sleep_before_commit {
        tokio::time::sleep(d).await;
    }
    tx.commit().await
}

pub async fn insert_event(
    conn: &mut sqlx::PgConnection,
    aggregate_type: &str,
    aggregate_id: &str,
    sequence: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ($1, $2, $3, 'Appended', '1.0', $4, '{}')",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .bind(sequence)
    .bind(serde_json::json!({ "Appended": { "n": sequence } }))
    .execute(conn)
    .await
    .map(|_| ())
}

/// `true` for SQLSTATE 23505 (optimistic-concurrency loss).
pub fn is_conflict(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|d| d.code())
        .is_some_and(|c| c == "23505")
}

pub async fn sink_count(pool: &PgPool, subscription: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM sink WHERE subscription = $1")
        .bind(subscription)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Polls `f` (every 20 ms) until it returns true; panics after `timeout`.
pub async fn eventually<F, Fut>(what: &str, timeout: Duration, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = Instant::now();
    loop {
        if f().await {
            return;
        }
        assert!(start.elapsed() < timeout, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---- the sink handler ------------------------------------------------------------------------

pub trait Name: Send + Sync + 'static {
    const NAME: &'static str;
}

macro_rules! names {
    ($($ty:ident = $name:literal),* $(,)?) => {
        $(pub struct $ty; impl Name for $ty { const NAME: &'static str = $name; })*
    };
}
names!(Gate = "gate", Solo = "solo", Sink = "sink", Other = "other");

/// Writes every event it receives into `sink` through the checkpoint transaction. Can be told
/// to fail the next `failures` times it sees an event of `fail_aggregate`.
pub struct SinkEventHandler<N> {
    pub consumer: String,
    pub failures: Arc<AtomicUsize>,
    pub fail_aggregate: Option<String>,
    pub seen: Arc<AtomicUsize>,
    _name: PhantomData<fn() -> N>,
}

impl<N> SinkEventHandler<N> {
    pub fn new(consumer: &str) -> Self {
        Self {
            consumer: consumer.to_owned(),
            failures: Arc::new(AtomicUsize::new(0)),
            fail_aggregate: None,
            seen: Arc::new(AtomicUsize::new(0)),
            _name: PhantomData,
        }
    }

    pub fn failing_on(mut self, aggregate_id: &str, times: usize) -> Self {
        self.fail_aggregate = Some(aggregate_id.to_owned());
        self.failures = Arc::new(AtomicUsize::new(times));
        self
    }

    fn take_failure(&self) -> bool {
        let mut remaining = self.failures.load(Ordering::SeqCst);
        while remaining > 0 {
            match self.failures.compare_exchange_weak(
                remaining,
                remaining - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(current) => remaining = current,
            }
        }
        false
    }
}

impl<N: Name> EventHandler for SinkEventHandler<N> {
    const NAME: &'static str = N::NAME;

    fn filter(&self) -> Filter {
        Filter::all()
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        self.seen.fetch_add(1, Ordering::Relaxed);
        if self.fail_aggregate.as_deref() == Some(event.aggregate_id.as_str())
            && self.take_failure()
        {
            return Err(EventHandlerError::other(std::io::Error::other("boom")));
        }
        let pg = tx
            .backend::<PgTx>()
            .ok_or_else(|| EventHandlerError::Flow(FlowError::Invalid("not on postgres".into())))?;
        sqlx::query(
            "INSERT INTO sink (subscription, consumer, aggregate_type, aggregate_id, sequence, position, tx)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(N::NAME)
        .bind(&self.consumer)
        .bind(&event.aggregate_type)
        .bind(&event.aggregate_id)
        .bind(i64::try_from(event.sequence).unwrap())
        .bind(event.position.position)
        .bind(event.position.tx.to_string())
        .execute(pg.sqlx())
        .await
        .map_err(EventHandlerError::other)?;
        Ok(())
    }
}

// ---- exactly-once report ---------------------------------------------------------------------

#[derive(Debug)]
pub struct DeliveryReport {
    pub delivered: i64,
    pub distinct: i64,
    pub missing: i64,
    pub unexpected: i64,
    pub order_violations: i64,
    pub per_consumer: Vec<(String, i64)>,
}

impl DeliveryReport {
    pub async fn load(pool: &PgPool, subscription: &str) -> Self {
        let (delivered, distinct): (i64, i64) = sqlx::query_as(
            "SELECT count(*), count(DISTINCT (aggregate_type, aggregate_id, sequence)) FROM sink WHERE subscription = $1",
        )
        .bind(subscription)
        .fetch_one(pool)
        .await
        .unwrap();
        let missing: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT aggregate_type, aggregate_id, sequence FROM events
                 EXCEPT
                 SELECT aggregate_type, aggregate_id, sequence FROM sink WHERE subscription = $1) m",
        )
        .bind(subscription)
        .fetch_one(pool)
        .await
        .unwrap();
        let unexpected: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT aggregate_type, aggregate_id, sequence FROM sink WHERE subscription = $1
                 EXCEPT
                 SELECT aggregate_type, aggregate_id, sequence FROM events) m",
        )
        .bind(subscription)
        .fetch_one(pool)
        .await
        .unwrap();
        // Delivery order (sink id) per aggregate must be exactly 1, 2, 3, ...
        let order_violations: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT sequence, row_number() OVER (PARTITION BY aggregate_type, aggregate_id ORDER BY id) AS rn
                   FROM sink WHERE subscription = $1) s
              WHERE sequence <> rn",
        )
        .bind(subscription)
        .fetch_one(pool)
        .await
        .unwrap();
        let per_consumer: Vec<(String, i64)> = sqlx::query_as(
            "SELECT consumer, count(*) FROM sink WHERE subscription = $1 GROUP BY consumer ORDER BY consumer",
        )
        .bind(subscription)
        .fetch_all(pool)
        .await
        .unwrap();
        Self {
            delivered,
            distinct,
            missing,
            unexpected,
            order_violations,
            per_consumer,
        }
    }

    pub fn assert_exactly_once_in_order(&self, expected: i64) {
        assert_eq!(self.delivered, expected, "delivered count: {self:#?}");
        assert_eq!(self.distinct, expected, "duplicates: {self:#?}");
        assert_eq!(self.missing, 0, "missing: {self:#?}");
        assert_eq!(self.unexpected, 0, "unexpected: {self:#?}");
        assert_eq!(self.order_violations, 0, "per-aggregate order: {self:#?}");
    }
}

// ---- the store used by these tests -------------------------------------------------------------

/// The real `PgFlowStore`: subscriptions, the due queue and the wait matcher all run.
pub fn store(pool: &PgPool) -> PgFlowStore {
    PgFlowStore::new(pool.clone())
}
