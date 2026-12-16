//! Runnable example for Task 5.8: opt-in PostgreSQL aggregate snapshots.
//!
//! Run with:
//! ```text
//! DATABASE_URL=postgres://flow:flow@localhost:5432/flow \
//!   cargo run -p postgres-es-flow --all-features --example snapshots
//! ```
//!
//! Covers:
//! - Feature flag (`postgres-es-flow` with `snapshot` feature) and imports
//! - Consumer-owned snapshot DDL (`SNAPSHOTS_DDL`) and `verify_snapshot_table`
//! - Opting an aggregate in with `#[derive(Snapshot)]`
//! - Explicit typed store constructors (`pg_snapshot_store`, `pg_snapshot_cqrs`)
//! - Privacy-safe bounded telemetry hooks (`on_load`, `on_commit` with no IDs/payloads)
//! - Safe invalidation and forced replacement (`discard_snapshot_in_transaction`,
//!   `force_replace_snapshot_in_transaction`)
//! - Fallback to event-only mode (`postgres_cqrs`) on the exact same `events` table

#![allow(clippy::print_stdout)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, CqrsFramework, DomainEvent};
use cqrs_es_flow_snapshot::{Snapshot, SnapshotCommitReport, SnapshotLoadReport};
use postgres_es::postgres_cqrs;
use postgres_es_flow::snapshot::{
    DEFAULT_SNAPSHOTS_TABLE, SNAPSHOTS_DDL, discard_snapshot_in_transaction,
    force_replace_snapshot_in_transaction, pg_snapshot_store, verify_snapshot_table,
};
use postgres_es_flow::{CaptureOptions, install_capture, migrate};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;

const LOCAL_URL: &str = "postgres://flow:flow@localhost:5432/flow";

const EVENTS_DDL: &str = "CREATE TABLE IF NOT EXISTS events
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

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 5, version = 1)]
struct LedgerAccount {
    balance_cents: i64,
    entries: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum LedgerEvent {
    Credited { cents: i64 },
}

impl DomainEvent for LedgerEvent {
    fn event_type(&self) -> String {
        "Credited".to_owned()
    }

    fn event_version(&self) -> String {
        "1.0".to_owned()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("ledger error")]
struct LedgerError;

impl Aggregate for LedgerAccount {
    const TYPE: &'static str = "LedgerAccount";
    type Command = i64;
    type Event = LedgerEvent;
    type Error = LedgerError;
    type Services = ();

    async fn handle(
        &mut self,
        cents: i64,
        _: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), LedgerError> {
        sink.write(LedgerEvent::Credited { cents }, self).await;
        Ok(())
    }

    fn apply(&mut self, event: LedgerEvent) {
        let LedgerEvent::Credited { cents } = event;
        self.balance_cents += cents;
        self.entries += 1;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| LOCAL_URL.to_owned());
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await?;

    // 1. Provision events, flow tables, capture trigger, and consumer-owned snapshot table.
    sqlx::query(EVENTS_DDL).execute(&pool).await?;
    migrate(&pool).await?;
    install_capture(&pool, "events", CaptureOptions::default()).await?;
    sqlx::query(SNAPSHOTS_DDL).execute(&pool).await?;
    verify_snapshot_table(&pool, DEFAULT_SNAPSHOTS_TABLE).await?;

    let id = format!("acct-{}", uuid::Uuid::new_v4());

    // 2. Construct explicit typed snapshot store with bounded, privacy-safe telemetry hooks.
    let total_replayed = Arc::new(AtomicU64::new(0));
    let total_snapshot_payload_bytes = Arc::new(AtomicU64::new(0));
    let total_snapshot_encoded_bytes = Arc::new(AtomicU64::new(0));
    let store = pg_snapshot_store::<LedgerAccount>(pool.clone())
        .on_load({
            let total_replayed = Arc::clone(&total_replayed);
            move |r: SnapshotLoadReport| {
                total_replayed.fetch_add(r.replayed_events as u64, Ordering::Relaxed);
                println!(
                    "load: type={} outcome={:?} snap_seq={} replayed={} payload_bytes={} encoded_bytes={} us={}",
                    r.aggregate_type,
                    r.outcome,
                    r.snapshot_sequence,
                    r.replayed_events,
                    r.snapshot_bytes,
                    r.encoded_snapshot_bytes,
                    r.duration.as_micros()
                );
            }
        })
        .on_commit({
            let total_snapshot_payload_bytes = Arc::clone(&total_snapshot_payload_bytes);
            let total_snapshot_encoded_bytes = Arc::clone(&total_snapshot_encoded_bytes);
            move |r: SnapshotCommitReport| {
                total_snapshot_payload_bytes
                    .fetch_add(r.snapshot_bytes as u64, Ordering::Relaxed);
                total_snapshot_encoded_bytes
                    .fetch_add(r.encoded_snapshot_bytes as u64, Ordering::Relaxed);
                println!(
                    "commit: type={} outcome={:?} events={} written={} payload_bytes={} encoded_bytes={} us={}",
                    r.aggregate_type,
                    r.outcome,
                    r.events_committed,
                    r.snapshot_written,
                    r.snapshot_bytes,
                    r.encoded_snapshot_bytes,
                    r.duration.as_micros()
                );
            }
        });

    let cqrs = CqrsFramework::new(store, vec![], ());
    for step in 1..=6 {
        cqrs.execute(&id, step * 100).await?;
    }

    // 3. Transaction-aware maintenance: force-replace below next threshold, or discard first
    //    (acquiring the per-stream advisory lock before deleting events / calling erase_aggregate).
    let mut tx = pool.begin().await?;
    let forced_seq = force_replace_snapshot_in_transaction::<LedgerAccount>(&mut tx, &id).await?;
    println!("force-replaced snapshot at sequence {forced_seq:?}");
    tx.commit().await?;

    let mut tx = pool.begin().await?;
    let discarded = discard_snapshot_in_transaction(&mut tx, LedgerAccount::TYPE, &id).await?;
    println!("discarded snapshot (stream locked): {discarded}");
    tx.commit().await?;

    // 4. Fallback to event-only mode on the same `events` table: no snapshot table needed.
    let event_only = postgres_cqrs::<LedgerAccount>(pool.clone(), vec![], ());
    event_only.execute(&id, 50).await?;

    println!(
        "done: total_replayed={}, total_payload_bytes={}, total_encoded_bytes={}",
        total_replayed.load(Ordering::Relaxed),
        total_snapshot_payload_bytes.load(Ordering::Relaxed),
        total_snapshot_encoded_bytes.load(Ordering::Relaxed),
    );
    Ok(())
}
