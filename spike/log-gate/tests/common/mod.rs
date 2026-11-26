//! Shared test harness: per-test databases, events table, sink handler and
//! exactly-once / ordering assertions.
#![allow(dead_code, unreachable_pub, clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, Instant};

use log_gate::subscription::BoxError;
use log_gate::{CaptureOptions, Handler, LogEvent, install_capture, install_schema};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Executor, PgConnection, PgPool};

/// Admin database (owned by the spike).
pub const ADMIN_URL: &str = "postgres://flow:flow@localhost:5432/flow_spike";

fn url_for(db: &str) -> String {
    std::env::var("FLOW_SPIKE_BASE_URL")
        .unwrap_or_else(|_| "postgres://flow:flow@localhost:5432".to_owned())
        + "/"
        + db
}

/// A throwaway database `flow_spike_<tag>_<rand>`.
pub struct TestDb {
    pub pool: PgPool,
    pub name: String,
}

impl TestDb {
    pub async fn new(tag: &str, max_connections: u32) -> Self {
        let name = format!(
            "flow_spike_{tag}_{}",
            &uuid::Uuid::new_v4().simple().to_string()[..8]
        );
        let admin = PgPool::connect(ADMIN_URL).await.expect("admin connect");
        admin
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .expect("create database");
        admin.close().await;
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(60))
            .connect(&url_for(&name))
            .await
            .expect("connect test db");
        Self { pool, name }
    }

    pub fn url(&self) -> String {
        url_for(&self.name)
    }

    pub async fn drop_db(self) {
        self.pool.close().await;
        let admin = PgPool::connect(ADMIN_URL).await.expect("admin connect");
        admin
            .execute(format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", self.name).as_str())
            .await
            .expect("drop database");
        admin.close().await;
    }
}

/// postgres-es 0.5 `db/init.sql` events table, under `name`.
pub async fn create_events_table(pool: &PgPool, name: &str) {
    pool.execute(
        format!(
            "CREATE TABLE {name}
             (
                 aggregate_type text                         NOT NULL,
                 aggregate_id   text                         NOT NULL,
                 sequence       bigint CHECK (sequence >= 0) NOT NULL,
                 event_type     text                         NOT NULL,
                 event_version  text                         NOT NULL,
                 payload        json                         NOT NULL,
                 metadata       json                         NOT NULL,
                 PRIMARY KEY (aggregate_type, aggregate_id, sequence)
             );
             CREATE TABLE IF NOT EXISTS snapshots
             (
                 aggregate_type   text                                 NOT NULL,
                 aggregate_id     text                                 NOT NULL,
                 last_sequence    bigint CHECK (last_sequence >= 0)    NOT NULL,
                 current_snapshot bigint CHECK (current_snapshot >= 0) NOT NULL,
                 payload          json                                 NOT NULL,
                 PRIMARY KEY (aggregate_type, aggregate_id, last_sequence)
             );"
        )
        .as_str(),
    )
    .await
    .expect("create events table");
}

/// The sink: one row per delivered event.
pub async fn create_sink(pool: &PgPool) {
    pool.execute(
        "CREATE TABLE sink
         (
             id             bigserial   PRIMARY KEY,
             subscription   text        NOT NULL,
             consumer       text        NOT NULL,
             aggregate_type text        NOT NULL,
             aggregate_id   text        NOT NULL,
             sequence       bigint      NOT NULL,
             position       bigint      NOT NULL,
             tx             text        NOT NULL,
             occurred_at    timestamptz NOT NULL,
             delivered_at   timestamptz NOT NULL DEFAULT clock_timestamp()
         )",
    )
    .await
    .expect("create sink");
}

/// Events table + flow schema + capture trigger + sink.
pub async fn setup(pool: &PgPool, events_table: &str, options: CaptureOptions) {
    create_events_table(pool, events_table).await;
    install_schema(pool).await.expect("install schema");
    install_capture(pool, events_table, options)
        .await
        .expect("install capture");
    create_sink(pool).await;
}

/// Writes every delivered event into `sink` inside the subscription's
/// transaction.
pub struct SinkHandler {
    pub subscription: String,
    pub consumer: String,
    /// Optional artificial work per batch (widens race windows).
    pub delay: Option<Duration>,
}

impl SinkHandler {
    pub fn new(subscription: &str, consumer: &str) -> Self {
        Self {
            subscription: subscription.to_owned(),
            consumer: consumer.to_owned(),
            delay: None,
        }
    }
}

impl Handler for SinkHandler {
    async fn handle(
        &mut self,
        conn: &mut PgConnection,
        batch: &[LogEvent],
    ) -> Result<(), BoxError> {
        let types: Vec<&str> = batch.iter().map(|e| e.aggregate_type.as_str()).collect();
        let ids: Vec<&str> = batch.iter().map(|e| e.aggregate_id.as_str()).collect();
        let seqs: Vec<i64> = batch.iter().map(|e| e.sequence).collect();
        let positions: Vec<i64> = batch.iter().map(|e| e.position).collect();
        let txs: Vec<String> = batch.iter().map(|e| e.tx.to_string()).collect();
        let occurred: Vec<chrono::DateTime<chrono::Utc>> =
            batch.iter().map(|e| e.occurred_at).collect();
        sqlx::query(
            "INSERT INTO sink (subscription, consumer, aggregate_type, aggregate_id, sequence, position, tx, occurred_at)
             SELECT $1, $2, t.* FROM UNNEST($3::text[], $4::text[], $5::int8[], $6::int8[], $7::text[], $8::timestamptz[]) AS t",
        )
        .bind(&self.subscription)
        .bind(&self.consumer)
        .bind(&types)
        .bind(&ids)
        .bind(&seqs)
        .bind(&positions)
        .bind(&txs)
        .bind(&occurred)
        .execute(&mut *conn)
        .await?;
        if let Some(d) = self.delay {
            tokio::time::sleep(d).await;
        }
        Ok(())
    }
}

/// One raw "postgres-es style" append: read max(sequence) (no xid yet), insert
/// `count` events in one transaction, optionally sleep before commit.
/// Returns Err on PK conflict (optimistic concurrency) or any other error.
pub async fn append(
    pool: &PgPool,
    table: &str,
    aggregate_type: &str,
    aggregate_id: &str,
    count: i64,
    sleep_before_commit: Option<Duration>,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    let current: i64 = sqlx::query_scalar(&format!(
        "SELECT coalesce(max(sequence), 0) FROM {table} WHERE aggregate_type = $1 AND aggregate_id = $2"
    ))
    .bind(aggregate_type)
    .bind(aggregate_id)
    .fetch_one(&mut *tx)
    .await?;
    for i in 1..=count {
        sqlx::query(&format!(
            "INSERT INTO {table} (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
             VALUES ($1, $2, $3, 'Appended', '1.0', $4, '{{}}')"
        ))
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(current + i)
        .bind(serde_json::json!({ "Appended": { "n": current + i } }))
        .execute(&mut *tx)
        .await?;
    }
    if let Some(d) = sleep_before_commit {
        tokio::time::sleep(d).await;
    }
    tx.commit().await
}

/// `true` for SQLSTATE 23505 (unique violation): optimistic-concurrency loss.
pub fn is_conflict(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|d| d.code())
        .is_some_and(|c| c == "23505")
}

/// `true` for SQLSTATE 40001 (serialization failure).
pub fn is_serialization_failure(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|d| d.code())
        .is_some_and(|c| c == "40001")
}

/// Count of rows delivered for a subscription.
pub async fn sink_count(pool: &PgPool, subscription: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM sink WHERE subscription = $1")
        .bind(subscription)
        .fetch_one(pool)
        .await
        .expect("sink count")
}

/// Waits until `subscription` delivered `expected` rows. Returns the wait.
pub async fn wait_for_sink(
    pool: &PgPool,
    subscription: &str,
    expected: i64,
    timeout: Duration,
) -> Duration {
    let start = Instant::now();
    loop {
        let n = sink_count(pool, subscription).await;
        if n >= expected {
            return start.elapsed();
        }
        assert!(
            start.elapsed() < timeout,
            "{subscription}: only {n}/{expected} delivered after {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Exactly-once / ordering report for one subscription against the events
/// table.
#[derive(Debug)]
pub struct DeliveryReport {
    pub delivered: i64,
    pub distinct: i64,
    pub missing: i64,
    pub unexpected: i64,
    pub order_violations: i64,
    pub per_consumer: Vec<(String, i64)>,
    pub latency_ms_p50: f64,
    pub latency_ms_p99: f64,
    pub latency_ms_max: f64,
}

pub async fn delivery_report(
    pool: &PgPool,
    events_table: &str,
    subscription: &str,
) -> DeliveryReport {
    let (delivered, distinct): (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(DISTINCT (aggregate_type, aggregate_id, sequence)) FROM sink WHERE subscription = $1",
    )
    .bind(subscription)
    .fetch_one(pool)
    .await
    .unwrap();
    let missing: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM (
             SELECT aggregate_type, aggregate_id, sequence FROM {events_table}
             EXCEPT
             SELECT aggregate_type, aggregate_id, sequence FROM sink WHERE subscription = $1) m"
    ))
    .bind(subscription)
    .fetch_one(pool)
    .await
    .unwrap();
    let unexpected: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM (
             SELECT aggregate_type, aggregate_id, sequence FROM sink WHERE subscription = $1
             EXCEPT
             SELECT aggregate_type, aggregate_id, sequence FROM {events_table}) m"
    ))
    .bind(subscription)
    .fetch_one(pool)
    .await
    .unwrap();
    // Delivery order (sink id) per aggregate must be exactly 1, 2, 3, ...:
    // strictly increasing, no gaps, no duplicates.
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
    let (p50, p99, max): (Option<f64>, Option<f64>, Option<f64>) = sqlx::query_as(
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ms),
                percentile_cont(0.99) WITHIN GROUP (ORDER BY ms),
                max(ms)
           FROM (SELECT extract(epoch FROM delivered_at - occurred_at)::float8 * 1000 AS ms
                   FROM sink WHERE subscription = $1) s",
    )
    .bind(subscription)
    .fetch_one(pool)
    .await
    .unwrap();
    DeliveryReport {
        delivered,
        distinct,
        missing,
        unexpected,
        order_violations,
        per_consumer,
        latency_ms_p50: p50.unwrap_or(0.0),
        latency_ms_p99: p99.unwrap_or(0.0),
        latency_ms_max: max.unwrap_or(0.0),
    }
}

impl DeliveryReport {
    pub fn assert_exactly_once_in_order(&self, expected: i64) {
        assert_eq!(self.delivered, expected, "delivered count: {self:#?}");
        assert_eq!(self.distinct, expected, "duplicates: {self:#?}");
        assert_eq!(self.missing, 0, "missing: {self:#?}");
        assert_eq!(self.unexpected, 0, "unexpected: {self:#?}");
        assert_eq!(self.order_violations, 0, "per-aggregate order: {self:#?}");
    }
}
