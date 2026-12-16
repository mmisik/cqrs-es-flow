//! Tasks 5.5, 5.6, and 5.7 — Transactional PostgreSQL snapshot store, fault rollback,
//! concurrency races, invalidation/erasure, Flow worker integration, and telemetry hooks.
#![cfg(feature = "snapshot")]
#![allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout
)]

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::snapshot_fixture::{CounterCommand, CounterDeltaEvent, full_replay_oracle};
use common::*;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateContext, AggregateError, CqrsFramework, EventStore, View};
use cqrs_es_flow::Sources;
use cqrs_es_flow::consistency::Consistency;
use cqrs_es_flow::query::{ProjectedView, QueryHandle, QueryHandler, ReadQuery};
use cqrs_es_flow::worker::WorkerConfig;
use cqrs_es_flow::{Executed, Handle, Worker, is_duplicate_command};
use cqrs_es_flow_snapshot::{
    Snapshot, SnapshotCommitOutcome, SnapshotCommitReport, SnapshotEventStore, SnapshotLoadOutcome,
    SnapshotLoadReport,
};
use postgres_es_flow::snapshot::{
    DEFAULT_SNAPSHOTS_TABLE, PgSnapshotRepository, SNAPSHOTS_DDL, SnapshotFaultPoint,
    discard_snapshot, discard_snapshot_in_transaction, force_replace_snapshot,
    force_replace_snapshot_in_transaction, install_snapshot_events_guard,
    lock_snapshot_stream_in_transaction, pg_snapshot_cqrs, pg_snapshot_store,
};
use postgres_es_flow::{PgViewHandler, erase_aggregate};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

async fn setup_snapshots(pool: &PgPool) {
    setup(pool).await;
    sqlx::query(SNAPSHOTS_DDL).execute(pool).await.unwrap();
}

// ---- Snapshotted counter aggregates (interval 1, interval 100, version 2) -------------------

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 1, version = 1)]
struct SnapCounter1 {
    total: u64,
    applied_events: u64,
    last_delta: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 100, version = 1)]
struct SnapCounter100 {
    total: u64,
    applied_events: u64,
    last_delta: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 5, version = 1)]
struct SnapCounter5 {
    total: u64,
    applied_events: u64,
    last_delta: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 5, version = 2)]
struct SnapCounter5V2 {
    total: u64,
    applied_events: u64,
    last_delta: u64,
}

macro_rules! impl_snap_counter {
    ($ty:ty) => {
        impl Aggregate for $ty {
            const TYPE: &'static str = "DeterministicCounter";
            type Command = CounterCommand;
            type Event = CounterDeltaEvent;
            type Error = common::snapshot_fixture::CounterError;
            type Services = ();

            async fn handle(
                &mut self,
                command: Self::Command,
                _: &(),
                sink: &EventSink<Self>,
            ) -> Result<(), Self::Error> {
                match command {
                    CounterCommand::IncrementMany { deltas } => {
                        for delta in deltas {
                            sink.write(CounterDeltaEvent::Incremented { delta }, self)
                                .await;
                        }
                        Ok(())
                    }
                    CounterCommand::Reject => Err(common::snapshot_fixture::CounterError),
                    CounterCommand::NoOp => Ok(()),
                }
            }

            fn apply(&mut self, event: Self::Event) {
                let CounterDeltaEvent::Incremented { delta } = event;
                self.total += delta;
                self.applied_events += 1;
                self.last_delta = delta;
            }
        }
    };
}

impl_snap_counter!(SnapCounter1);
impl_snap_counter!(SnapCounter100);
impl_snap_counter!(SnapCounter5);
impl_snap_counter!(SnapCounter5V2);

// ---- Task 5.5: Authoritative append, fault rollback, and concurrent races ------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn injected_faults_roll_back_events_flow_log_and_snapshot_together(pool: PgPool) {
    setup_snapshots(&pool).await;

    // Seed 1 committed event + snapshot so we test both initial and replacement rollback.
    let baseline_cqrs = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    baseline_cqrs
        .execute(
            "fault-1",
            CounterCommand::IncrementMany { deltas: vec![10] },
        )
        .await
        .unwrap();

    for point in [
        SnapshotFaultPoint::AfterEventInsert,
        SnapshotFaultPoint::AfterSnapshotReplace,
    ] {
        let arm = Arc::new(AtomicBool::new(true));
        let repo = PgSnapshotRepository::new(pool.clone()).__with_fault_hook(Arc::new({
            let arm = Arc::clone(&arm);
            move |p| {
                if p == point && arm.load(Ordering::SeqCst) {
                    Err(format!("injected fault at {p:?}"))
                } else {
                    Ok(())
                }
            }
        }));
        let cqrs = CqrsFramework::new(SnapshotEventStore::<_, SnapCounter1>::new(repo), vec![], ());
        let err = cqrs
            .execute(
                "fault-1",
                CounterCommand::IncrementMany { deltas: vec![5, 6] },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, AggregateError::UnexpectedError(_)), "{err}");

        let event_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM events WHERE aggregate_type = $1 AND aggregate_id = $2",
        )
        .bind(SnapCounter1::TYPE)
        .bind("fault-1")
        .fetch_one(&pool)
        .await
        .unwrap();
        let log_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM flow_log WHERE aggregate_type = $1 AND aggregate_id = $2",
        )
        .bind(SnapCounter1::TYPE)
        .bind("fault-1")
        .fetch_one(&pool)
        .await
        .unwrap();
        let snap_seq: i64 = sqlx::query_scalar(
            "SELECT last_sequence FROM aggregate_snapshots WHERE aggregate_type = $1 AND aggregate_id = $2",
        )
        .bind(SnapCounter1::TYPE)
        .bind("fault-1")
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(event_count, 1, "events rolled back for {point:?}");
        assert_eq!(log_count, 1, "flow_log rolled back for {point:?}");
        assert_eq!(snap_seq, 1, "snapshot rolled back for {point:?}");
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn concurrent_writers_race_cleanly_at_first_creation_and_later_thresholds(pool: PgPool) {
    setup_snapshots(&pool).await;

    // 1. Direct shared-expected-head race at first creation: exactly one wins, loser commits nothing.
    let store_a = pg_snapshot_store::<SnapCounter1>(pool.clone());
    let store_b = pg_snapshot_store::<SnapCounter1>(pool.clone());
    let mut ctx_a = store_a.load_aggregate("race-first").await.unwrap();
    let mut ctx_b = store_b.load_aggregate("race-first").await.unwrap();
    let sink_a = EventSink::<SnapCounter1>::default();
    let sink_b = EventSink::<SnapCounter1>::default();
    ctx_a
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![3, 4] },
            &(),
            &sink_a,
        )
        .await
        .unwrap();
    ctx_b
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![5, 6] },
            &(),
            &sink_b,
        )
        .await
        .unwrap();
    let (res_a, res_b) = tokio::join!(
        store_a.commit(sink_a.collect().await, ctx_a, Default::default()),
        store_b.commit(sink_b.collect().await, ctx_b, Default::default()),
    );
    match (&res_a, &res_b) {
        (Ok(envs), Err(AggregateError::AggregateConflict))
        | (Err(AggregateError::AggregateConflict), Ok(envs)) => {
            assert_eq!(envs.len(), 2);
        }
        other => panic!("expected exactly one winner and one conflict: {other:?}"),
    }
    let event_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_id = 'race-first'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let snap_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'race-first'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(event_count, 2, "conflict did not commit any events");
    assert_eq!(snap_count, 1, "exactly one snapshot row remains");

    // 2. Multi-worker contention across threshold boundaries (interval 5) with bounded retries.
    let cqrs = Arc::new(pg_snapshot_cqrs::<SnapCounter5>(pool.clone(), vec![], ()));
    let mut workers = Vec::new();
    for w in 0..6u64 {
        let cqrs = Arc::clone(&cqrs);
        workers.push(tokio::spawn(async move {
            let mut committed = 0u64;
            for step in 0..8u64 {
                let mut attempts = 0usize;
                loop {
                    attempts += 1;
                    let deltas = vec![w + 1, step + 1, 1];
                    match cqrs
                        .execute("race-multi", CounterCommand::IncrementMany { deltas })
                        .await
                    {
                        Ok(()) => {
                            committed += 1;
                            break;
                        }
                        Err(AggregateError::AggregateConflict) if attempts < 64 => {
                            tokio::task::yield_now().await;
                        }
                        Err(e) => panic!("worker {w} failed at attempt {attempts}: {e}"),
                    }
                }
            }
            committed
        }));
    }
    let mut total_cmds = 0u64;
    for w in workers {
        total_cmds += w.await.unwrap();
    }
    assert_eq!(total_cmds, 48);

    let (oracle_state, oracle_seq) = full_replay_oracle::<SnapCounter5>(&pool, "race-multi").await;
    assert_eq!(oracle_seq, 48 * 3);
    let mut loaded = pg_snapshot_store::<SnapCounter5>(pool.clone())
        .load_aggregate("race-multi")
        .await
        .unwrap();
    assert_eq!(*loaded.aggregate(), oracle_state);
    assert_eq!(loaded.loaded_head(), oracle_seq);

    let snap_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'race-multi'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(snap_rows, 1);
}

// ---- Task 5.6: Invalidation, repair, force-replace, and old-reader fencing -----------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn damage_version_bump_and_ahead_of_head_recover_and_repair_on_next_append(pool: PgPool) {
    setup_snapshots(&pool).await;
    let cqrs_v1 = pg_snapshot_cqrs::<SnapCounter5>(pool.clone(), vec![], ());
    let cqrs_v2 = pg_snapshot_cqrs::<SnapCounter5V2>(pool.clone(), vec![], ());

    // Seed 5 events -> snapshot at seq 5, schema_version 1.
    cqrs_v1
        .execute(
            "repair-1",
            CounterCommand::IncrementMany {
                deltas: vec![1, 2, 3, 4, 5],
            },
        )
        .await
        .unwrap();

    // 1. Delete snapshot row -> read-only load / NoOp must NOT repopulate cache.
    assert!(
        discard_snapshot(&pool, SnapCounter5::TYPE, "repair-1")
            .await
            .unwrap()
    );
    cqrs_v1
        .execute("repair-1", CounterCommand::NoOp)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'repair-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 0, "reads alone must never repopulate cache");

    // Next append repairs storage (H=6 >= every 5).
    cqrs_v1
        .execute(
            "repair-1",
            CounterCommand::IncrementMany { deltas: vec![6] },
        )
        .await
        .unwrap();
    let (seq, ver): (i64, i64) = sqlx::query_as(
        "SELECT last_sequence, schema_version FROM aggregate_snapshots WHERE aggregate_id = 'repair-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((seq, ver), (6, 1));

    // 2. Damage JSON state -> full replay matches oracle, next eligible append repairs.
    sqlx::query(
        "UPDATE aggregate_snapshots SET state = '{\"damaged\": true}'::jsonb WHERE aggregate_id = 'repair-1'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut loaded = pg_snapshot_store::<SnapCounter5>(pool.clone())
        .load_aggregate("repair-1")
        .await
        .unwrap();
    let (oracle, _) = full_replay_oracle::<SnapCounter5>(&pool, "repair-1").await;
    assert_eq!(*loaded.aggregate(), oracle);
    assert_eq!(loaded.snapshot_sequence(), 0);
    // Eligible append repairs (H=7, S=0, 7-0 >= 5).
    cqrs_v1
        .execute(
            "repair-1",
            CounterCommand::IncrementMany { deltas: vec![7] },
        )
        .await
        .unwrap();
    let loaded = pg_snapshot_store::<SnapCounter5>(pool.clone())
        .load_aggregate("repair-1")
        .await
        .unwrap();
    assert_eq!(loaded.snapshot_sequence(), 7);

    // 3. Schema version bump (v1 -> v2): read-only load misses without writing, next append updates to v2.
    cqrs_v2
        .execute("repair-1", CounterCommand::NoOp)
        .await
        .unwrap();
    let ver: i64 = sqlx::query_scalar(
        "SELECT schema_version FROM aggregate_snapshots WHERE aggregate_id = 'repair-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ver, 1);
    cqrs_v2
        .execute(
            "repair-1",
            CounterCommand::IncrementMany { deltas: vec![8] },
        )
        .await
        .unwrap();
    let (seq, ver): (i64, i64) = sqlx::query_as(
        "SELECT last_sequence, schema_version FROM aggregate_snapshots WHERE aggregate_id = 'repair-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((seq, ver), (8, 2));

    // 4. Ahead-of-head injection (last_sequence = 999 while head = 8):
    // must NOT block recovery and next eligible append repairs to seq 9.
    sqlx::query(
        "UPDATE aggregate_snapshots SET last_sequence = 999 WHERE aggregate_id = 'repair-1'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut loaded = pg_snapshot_store::<SnapCounter5V2>(pool.clone())
        .load_aggregate("repair-1")
        .await
        .unwrap();
    let (oracle, _) = full_replay_oracle::<SnapCounter5V2>(&pool, "repair-1").await;
    assert_eq!(*loaded.aggregate(), oracle);
    assert_eq!(loaded.snapshot_sequence(), 0);

    cqrs_v2
        .execute(
            "repair-1",
            CounterCommand::IncrementMany { deltas: vec![9] },
        )
        .await
        .unwrap();
    let seq: i64 = sqlx::query_scalar(
        "SELECT last_sequence FROM aggregate_snapshots WHERE aggregate_id = 'repair-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(seq, 9);
    let (oracle, _) = full_replay_oracle::<SnapCounter5V2>(&pool, "repair-1").await;
    let mut loaded = pg_snapshot_store::<SnapCounter5V2>(pool.clone())
        .load_aggregate("repair-1")
        .await
        .unwrap();
    assert_eq!(*loaded.aggregate(), oracle);
    assert_eq!(loaded.snapshot_sequence(), 9);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn force_replace_below_threshold_fences_old_reader_and_discarded_state_stays_absent(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;

    // Seed 3 events (below interval 100) -> no snapshot yet.
    let cqrs_100 = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    cqrs_100
        .execute(
            "fence-1",
            CounterCommand::IncrementMany {
                deltas: vec![1, 2, 3],
            },
        )
        .await
        .unwrap();
    let snap_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'fence-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(snap_count, 0);

    // Force replacement below threshold -> creates snapshot at seq 3.
    let tx_seq = {
        let mut tx = pool.begin().await.unwrap();
        let seq = force_replace_snapshot_in_transaction::<SnapCounter100>(&mut tx, "fence-1")
            .await
            .unwrap();
        tx.commit().await.unwrap();
        seq
    };
    assert_eq!(tx_seq, Some(3));

    // Verify next load hits seq 3 with 0 replayed events.
    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store_100 = pg_snapshot_store::<SnapCounter100>(pool.clone()).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });
    let old_ctx_100 = store_100.load_aggregate("fence-1").await.unwrap();
    assert_eq!(loads.lock().unwrap().pop().unwrap().replayed_events, 0);

    // Case A: Old reader loaded snapshot 3 BEFORE `discard_snapshot` ran -> must fail with
    // AggregateConflict so discarded state cannot be restored (even for interval 1!).
    let store_1 = pg_snapshot_store::<SnapCounter1>(pool.clone());
    let mut old_ctx_1 = store_1.load_aggregate("fence-1").await.unwrap();
    assert!(
        discard_snapshot(&pool, SnapCounter1::TYPE, "fence-1")
            .await
            .unwrap()
    );
    let sink_old_1 = EventSink::<SnapCounter1>::default();
    old_ctx_1
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![10] },
            &(),
            &sink_old_1,
        )
        .await
        .unwrap();
    let err = store_1
        .commit(sink_old_1.collect().await, old_ctx_1, Default::default())
        .await
        .unwrap_err();
    assert!(matches!(err, AggregateError::AggregateConflict), "{err}");

    // Also test old_ctx_100 (below threshold): also fenced out after discard!
    let mut old_ctx_100 = old_ctx_100;
    let sink_old_100 = EventSink::<SnapCounter100>::default();
    old_ctx_100
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![10] },
            &(),
            &sink_old_100,
        )
        .await
        .unwrap();
    let err = store_100
        .commit(
            sink_old_100.collect().await,
            old_ctx_100,
            Default::default(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AggregateError::AggregateConflict), "{err}");

    // Discarded state stays absent and events unchanged.
    let snap_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'fence-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(snap_count, 0);

    // Case B: Force replacement at same sequence 3 after a reader loaded snapshot 3 -> old reader
    // is still fenced out via row_token (xmin) even though last_sequence & schema_version match!
    assert_eq!(
        force_replace_snapshot::<SnapCounter1>(&pool, "fence-1")
            .await
            .unwrap(),
        Some(3)
    );
    let mut stale_ctx = store_1.load_aggregate("fence-1").await.unwrap();
    assert_eq!(
        force_replace_snapshot::<SnapCounter1>(&pool, "fence-1")
            .await
            .unwrap(),
        Some(3)
    );
    let sink_stale = EventSink::<SnapCounter1>::default();
    stale_ctx
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![99] },
            &(),
            &sink_stale,
        )
        .await
        .unwrap();
    let err = store_1
        .commit(sink_stale.collect().await, stale_ctx, Default::default())
        .await
        .unwrap_err();
    assert!(matches!(err, AggregateError::AggregateConflict), "{err}");

    // Fresh retry succeeds cleanly.
    let cqrs_1 = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    cqrs_1
        .execute("fence-1", CounterCommand::IncrementMany { deltas: vec![4] })
        .await
        .unwrap();
    let (oracle, oracle_seq) = full_replay_oracle::<SnapCounter1>(&pool, "fence-1").await;
    assert_eq!(oracle_seq, 4);
    assert_eq!(oracle.total, 10);

    // Verify maintenance operations emitted zero domain events and created zero checkpoints.
    let flow_log_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM flow_log WHERE aggregate_id = 'fence-1'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let checkpoint_count: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_checkpoints")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(flow_log_count, 4);
    assert_eq!(checkpoint_count, 0);

    // Erasure composition: acquire snapshot lock / discard snapshot FIRST, then delete events
    // and call erase_aggregate in the same transaction.
    let mut tx = pool.begin().await.unwrap();
    assert!(
        discard_snapshot_in_transaction(&mut tx, SnapCounter1::TYPE, "fence-1")
            .await
            .unwrap()
    );
    sqlx::query("DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = $2")
        .bind(SnapCounter1::TYPE)
        .bind("fence-1")
        .execute(&mut *tx)
        .await
        .unwrap();
    erase_aggregate(&mut *tx, SnapCounter1::TYPE, "fence-1")
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // Force-replace on empty stream returns None and leaves no snapshot row.
    assert_eq!(
        force_replace_snapshot::<SnapCounter1>(&pool, "fence-1")
            .await
            .unwrap(),
        None
    );
}

// ---- Task 5.7: Worker integration, views, receipts, command IDs, 1,000-command checks ------

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CounterView {
    total: u64,
    events: u64,
}

impl View<SnapCounter1> for CounterView {
    fn update(&mut self, event: &cqrs_es::EventEnvelope<SnapCounter1>) {
        let CounterDeltaEvent::Incremented { delta } = event.payload;
        self.total += delta;
        self.events += 1;
    }
}

impl ProjectedView<SnapCounter1> for CounterView {
    const SUBSCRIPTION: &'static str = "counter_view";
}

struct GetCounterView(String);

impl ReadQuery for GetCounterView {
    type Output = Option<CounterView>;
    type Error = sqlx::Error;
}

struct ReadCounterView(PgPool);

impl QueryHandler<GetCounterView> for ReadCounterView {
    async fn handle(&self, query: GetCounterView) -> Result<Option<CounterView>, sqlx::Error> {
        let row: Option<serde_json::Value> =
            sqlx::query_scalar("SELECT payload FROM counter_view WHERE view_id = $1")
                .bind(&query.0)
                .fetch_optional(&self.0)
                .await?;
        Ok(row.map(|v| serde_json::from_value(v).unwrap()))
    }

    fn sources(&self) -> Sources {
        Sources::new().view::<SnapCounter1, CounterView>()
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn worker_command_ids_consistency_views_restart_and_paused_projection(pool: PgPool) {
    setup_snapshots(&pool).await;
    sqlx::query(
        "CREATE TABLE counter_view (
            view_id text PRIMARY KEY,
            version bigint NOT NULL,
            payload jsonb NOT NULL
        )",
    )
    .execute(&pool)
    .await
    .unwrap();

    let cqrs = Arc::new(pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ()));
    let handle = Handle::new(Arc::clone(&cqrs));
    let flow_store: Arc<dyn cqrs_es_flow::store::FlowStore> = Arc::new(store(&pool));
    let query: QueryHandle<GetCounterView> = QueryHandle::new(ReadCounterView(pool.clone()))
        .with_consistency(Consistency::new(flow_store).with_timeout(Duration::from_secs(10)));

    let token = CancellationToken::new();
    let worker = Worker::builder(store(&pool))
        .config(WorkerConfig::default().with_poll_interval(Duration::from_millis(20)))
        .event_handler(SinkEventHandler::<Sink>::new("w1"))
        .typed_event_handler::<SnapCounter1, _>(
            PgViewHandler::<SnapCounter1, CounterView>::new("counter_view").unwrap(),
        )
        .build()
        .unwrap();
    let task = {
        let worker = worker.clone();
        let token = token.clone();
        tokio::spawn(async move { worker.run(token).await })
    };

    // 1. Command ID deduplication + consistency receipt.
    let cmd_id = Uuid::from_u128(42);
    let sent1 = handle
        .send_to_with_id(
            "int-1",
            CounterCommand::IncrementMany { deltas: vec![5, 7] },
            cmd_id,
        )
        .await
        .unwrap();
    assert_eq!(sent1.executed, Executed::Applied);

    let sent_dup = handle
        .send_to_with_id(
            "int-1",
            CounterCommand::IncrementMany { deltas: vec![5, 7] },
            cmd_id,
        )
        .await
        .unwrap();
    assert_eq!(sent_dup.executed, Executed::Duplicate);

    // Raw CqrsFramework duplicate also detected by `is_duplicate_command`.
    let dup_err = cqrs
        .execute_with_metadata(
            "int-1",
            CounterCommand::IncrementMany { deltas: vec![5] },
            [("flow.command_id".to_owned(), cmd_id.to_string())].into(),
        )
        .await
        .unwrap_err();
    assert!(is_duplicate_command(&dup_err), "{dup_err}");

    let view = query
        .ask_after(GetCounterView("int-1".to_owned()), &sent1)
        .await
        .unwrap()
        .expect("projected view present");
    assert_eq!(view.total, 12);
    assert_eq!(view.events, 2);

    // 2. Maintenance operations produce NO extra delivery.
    force_replace_snapshot::<SnapCounter1>(&pool, "int-1")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;

    token.cancel();
    task.await.unwrap().unwrap();

    // 3. Pausing projections (worker stopped / checkpoint parked) has no effect on command state.
    let sent2 = handle
        .send_to("int-1", CounterCommand::IncrementMany { deltas: vec![8] })
        .await
        .unwrap();
    assert_eq!(sent2.executed, Executed::Applied);
    let (oracle, oracle_seq) = full_replay_oracle::<SnapCounter1>(&pool, "int-1").await;
    assert_eq!(oracle_seq, 3);
    assert_eq!(oracle.total, 20);

    // 4. Checkpoint restart rebuilds projection cleanly from flow_log.
    sqlx::query("DELETE FROM counter_view")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM flow_view_rows")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM flow_checkpoints WHERE name = 'counter_view'")
        .execute(&pool)
        .await
        .unwrap();

    let token2 = CancellationToken::new();
    let task2 = {
        let worker = worker.clone();
        let token = token2.clone();
        tokio::spawn(async move { worker.run(token).await })
    };
    let rebuilt = query
        .ask_after(GetCounterView("int-1".to_owned()), &sent2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rebuilt.total, 20);
    assert_eq!(rebuilt.events, 3);
    token2.cancel();
    task2.await.unwrap().unwrap();

    DeliveryReport::load(&pool, "sink")
        .await
        .assert_exactly_once_in_order(3);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn thousand_single_event_commands_intervals_1_and_100_and_telemetry_bounds(pool: PgPool) {
    setup_snapshots(&pool).await;

    // Interval 1: 1,000 single-event commands -> 1,000 snapshot writes, 0 events replayed per normal load.
    let loads_1: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let commits_1: Arc<Mutex<Vec<SnapshotCommitReport>>> = Arc::default();
    let store_1 = pg_snapshot_store::<SnapCounter1>(pool.clone())
        .on_load({
            let loads = Arc::clone(&loads_1);
            move |r| loads.lock().unwrap().push(r)
        })
        .on_commit({
            let commits = Arc::clone(&commits_1);
            move |r| commits.lock().unwrap().push(r)
        });
    let cqrs_1 = CqrsFramework::new(store_1, vec![], ());
    for i in 1..=1000u64 {
        cqrs_1
            .execute("k-1", CounterCommand::IncrementMany { deltas: vec![i] })
            .await
            .unwrap();
    }
    {
        let loads_1 = loads_1.lock().unwrap();
        let commits_1 = commits_1.lock().unwrap();
        assert_eq!(loads_1.len(), 1000);
        assert_eq!(commits_1.len(), 1000);
        assert_eq!(
            commits_1
                .iter()
                .filter(|c| c.outcome == SnapshotCommitOutcome::SnapshotReplaced)
                .count(),
            1000
        );
        assert_eq!(loads_1[0].outcome, SnapshotLoadOutcome::MissAbsent);
        assert!(
            loads_1[1..]
                .iter()
                .all(|l| l.outcome == SnapshotLoadOutcome::Hit && l.replayed_events == 0)
        );
        assert!(
            loads_1
                .iter()
                .all(|l| l.aggregate_type == SnapCounter1::TYPE)
        );
        assert!(commits_1.iter().all(|c| c.snapshot_bytes > 0));
        assert!(
            commits_1
                .iter()
                .all(|c| c.encoded_snapshot_bytes > c.snapshot_bytes)
        );
        // Verify read telemetry payload and encoded byte counts match write telemetry consistently.
        assert_eq!(
            loads_1.last().unwrap().snapshot_bytes,
            commits_1[commits_1.len() - 2].snapshot_bytes
        );
        assert_eq!(
            loads_1.last().unwrap().encoded_snapshot_bytes,
            commits_1[commits_1.len() - 2].encoded_snapshot_bytes
        );
    }

    // Interval 100: 1,000 single-event commands -> 10 snapshot writes, at most 99 events replayed per load.
    let loads_100: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let commits_100: Arc<Mutex<Vec<SnapshotCommitReport>>> = Arc::default();
    let store_100 = pg_snapshot_store::<SnapCounter100>(pool.clone())
        .on_load({
            let loads = Arc::clone(&loads_100);
            move |r| loads.lock().unwrap().push(r)
        })
        .on_commit({
            let commits = Arc::clone(&commits_100);
            move |r| commits.lock().unwrap().push(r)
        });
    let cqrs_100 = CqrsFramework::new(store_100, vec![], ());
    for i in 1..=1000u64 {
        cqrs_100
            .execute("k-100", CounterCommand::IncrementMany { deltas: vec![i] })
            .await
            .unwrap();
    }
    {
        let loads_100 = loads_100.lock().unwrap();
        let commits_100 = commits_100.lock().unwrap();
        let snaps_written = commits_100.iter().filter(|c| c.snapshot_written).count();
        assert_eq!(snaps_written, 10);
        assert!(loads_100.iter().all(|l| l.replayed_events <= 99));
    }

    let (oracle_1, seq_1) = full_replay_oracle::<SnapCounter1>(&pool, "k-1").await;
    let (oracle_100, seq_100) = full_replay_oracle::<SnapCounter100>(&pool, "k-100").await;
    assert_eq!(seq_1, 1000);
    assert_eq!(seq_100, 1000);
    assert_eq!(oracle_1.total, 500_500);
    assert_eq!(oracle_100.total, 500_500);
}

// ---- Review regression tests (P1-1..4 and P2-6) -------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn p1_1_and_p1_3_erasure_lock_order_prevents_concurrent_write_or_rebuild_from_surviving(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;
    let cqrs = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    cqrs.execute(
        "erase-race",
        CounterCommand::IncrementMany { deltas: vec![7] },
    )
    .await
    .unwrap();

    // Hold the stream lock inside an erasure tx BEFORE deleting events/flow rows, while racing
    // both a concurrent command append (who already loaded seq=1) and `SnapshotEventStore::force_replace_snapshot`.
    let store = Arc::new(pg_snapshot_store::<SnapCounter1>(pool.clone()));
    let mut stale_ctx = store.load_aggregate("erase-race").await.unwrap();
    let sink = EventSink::<SnapCounter1>::default();
    stale_ctx
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![9] },
            &(),
            &sink,
        )
        .await
        .unwrap();

    let mut tx = pool.begin().await.unwrap();
    assert!(
        discard_snapshot_in_transaction(&mut tx, SnapCounter1::TYPE, "erase-race")
            .await
            .unwrap()
    );

    let append_task = {
        let store = Arc::clone(&store);
        let events = sink.collect().await;
        tokio::spawn(async move { store.commit(events, stale_ctx, Default::default()).await })
    };
    let rebuild_task = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { store.force_replace_snapshot("erase-race").await })
    };

    // Give both spawned tasks time to hit the stream advisory lock, then delete events + erase.
    tokio::time::sleep(Duration::from_millis(80)).await;
    sqlx::query("DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = $2")
        .bind(SnapCounter1::TYPE)
        .bind("erase-race")
        .execute(&mut *tx)
        .await
        .unwrap();
    erase_aggregate(&mut *tx, SnapCounter1::TYPE, "erase-race")
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let append_err = append_task.await.unwrap().unwrap_err();
    assert!(
        matches!(append_err, AggregateError::AggregateConflict),
        "stale append must abort on conflict: {append_err}"
    );
    let rebuild_res = rebuild_task.await.unwrap().unwrap();
    assert_eq!(rebuild_res, None, "erased stream must not rebuild snapshot");

    let ev_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_id = 'erase-race'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let snap_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'erase-race'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ev_count, 0);
    assert_eq!(snap_count, 0);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn p1_2_ahead_of_head_damaged_snapshot_is_discarded_before_stream_catches_up(pool: PgPool) {
    setup_snapshots(&pool).await;
    let cqrs = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    cqrs.execute(
        "ahead-100",
        CounterCommand::IncrementMany { deltas: vec![1] },
    )
    .await
    .unwrap();

    // Inject damaged snapshot claiming sequence 2 with total 999 while every = 100.
    sqlx::query(
        "INSERT INTO aggregate_snapshots (aggregate_type, aggregate_id, last_sequence, schema_version, state)
         VALUES ($1, 'ahead-100', 2, 1, '{\"total\": 999, \"applied_events\": 999, \"last_delta\": 999}'::jsonb)",
    )
    .bind(SnapCounter100::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    // Append seq 2 (below threshold 100): invalid row must be discarded, not allowed to catch up.
    cqrs.execute(
        "ahead-100",
        CounterCommand::IncrementMany { deltas: vec![1] },
    )
    .await
    .unwrap();

    let snap_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'ahead-100'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(snap_count, 0);

    let mut loaded = pg_snapshot_store::<SnapCounter100>(pool.clone())
        .load_aggregate("ahead-100")
        .await
        .unwrap();
    assert_eq!(loaded.aggregate().total, 2);
    assert_eq!(loaded.aggregate().applied_events, 2);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn p1_4_reader_without_snapshot_cannot_commit_after_in_place_redaction(pool: PgPool) {
    setup_snapshots(&pool).await;
    let cqrs_100 = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    // Seed 99 events? Keep it fast: 1 event with delta 11 (every = 100, so NO snapshot exists),
    // and test both SnapshotEventStore<_, SnapCounter100> (sub-threshold) and SnapCounter1 (creates snapshot).
    cqrs_100
        .execute(
            "redact-pg",
            CounterCommand::IncrementMany { deltas: vec![11] },
        )
        .await
        .unwrap();

    let snap_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'redact-pg'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(snap_count, 0);

    // Reader loads without any snapshot (sees total=11).
    let store_1 = pg_snapshot_store::<SnapCounter1>(pool.clone());
    let mut old_ctx = store_1.load_aggregate("redact-pg").await.unwrap();
    assert_eq!(old_ctx.snapshot_sequence(), 0);
    assert_eq!(old_ctx.aggregate().total, 11);

    // Maintenance transaction locks stream and redacts event 1 in place from delta=11 to delta=4
    // without changing stream head (still 1) and without writing a snapshot.
    let mut tx = pool.begin().await.unwrap();
    lock_snapshot_stream_in_transaction(&mut tx, SnapCounter1::TYPE, "redact-pg")
        .await
        .unwrap();
    sqlx::query(
        "UPDATE events SET payload = '{\"Incremented\":{\"delta\":4}}'::json
          WHERE aggregate_type = $1 AND aggregate_id = 'redact-pg' AND sequence = 1",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Old reader finishes handling and tries to commit (which would create a snapshot with 11 + 1 = 12).
    let sink = EventSink::<SnapCounter1>::default();
    old_ctx
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![1] },
            &(),
            &sink,
        )
        .await
        .unwrap();
    let err = store_1
        .commit(sink.collect().await, old_ctx, Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(err, AggregateError::AggregateConflict),
        "stale reader without snapshot must fail on conflict: {err}"
    );
    let snap_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'redact-pg'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        snap_count, 0,
        "pre-redaction state must not create a snapshot"
    );

    // Retry loads redacted history (4) and creates snapshot with total 5.
    let cqrs_1 = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    cqrs_1
        .execute(
            "redact-pg",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();
    let mut reloaded = store_1.load_aggregate("redact-pg").await.unwrap();
    assert_eq!(reloaded.aggregate().total, 5);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn p2_6_jsonb_unrepresentable_number_1e400_falls_back_to_full_replay_and_repairs(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;
    let cqrs = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    cqrs.execute(
        "num-1e400",
        CounterCommand::IncrementMany { deltas: vec![3, 4] },
    )
    .await
    .unwrap();

    // PostgreSQL accepts `1e400` in jsonb, though serde_json::Value cannot decode it.
    sqlx::query(
        "UPDATE aggregate_snapshots SET state = '{\"total\": 1e400, \"applied_events\": 2, \"last_delta\": 4}'::jsonb
          WHERE aggregate_type = $1 AND aggregate_id = 'num-1e400'",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store = pg_snapshot_store::<SnapCounter1>(pool.clone()).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });
    let mut loaded = store.load_aggregate("num-1e400").await.unwrap();
    assert_eq!(loaded.snapshot_sequence(), 0);
    assert_eq!(loaded.aggregate().total, 7);
    assert_eq!(
        loads.lock().unwrap().pop().unwrap().outcome,
        SnapshotLoadOutcome::MissCorruptState
    );

    // Next append repairs the row cleanly.
    let cqrs = CqrsFramework::new(store, vec![], ());
    cqrs.execute(
        "num-1e400",
        CounterCommand::IncrementMany { deltas: vec![5] },
    )
    .await
    .unwrap();
    let mut repaired = pg_snapshot_store::<SnapCounter1>(pool.clone())
        .load_aggregate("num-1e400")
        .await
        .unwrap();
    assert_eq!(repaired.snapshot_sequence(), 3);
    assert_eq!(repaired.aggregate().total, 12);
}

// ---- Re-review regression tests -------------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview_p1_repeatable_read_is_rejected_and_cannot_restore_erased_data(pool: PgPool) {
    setup_snapshots(&pool).await;
    let cqrs = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    cqrs.execute(
        "rr-erase",
        CounterCommand::IncrementMany { deltas: vec![42] },
    )
    .await
    .unwrap();

    // Explicit REPEATABLE READ and SERIALIZABLE transactions must be rejected on all locked helpers.
    for iso_sql in [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
    ] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(iso_sql).execute(&mut *tx).await.unwrap();
        let err_force = force_replace_snapshot_in_transaction::<SnapCounter1>(&mut tx, "rr-erase")
            .await
            .unwrap_err();
        assert!(
            matches!(err_force, AggregateError::UnexpectedError(_)),
            "{iso_sql} force_replace should fail cleanly: {err_force}"
        );
        tx.rollback().await.unwrap();

        let mut tx = pool.begin().await.unwrap();
        sqlx::query(iso_sql).execute(&mut *tx).await.unwrap();
        let err_discard = discard_snapshot_in_transaction(&mut tx, SnapCounter1::TYPE, "rr-erase")
            .await
            .unwrap_err();
        assert!(
            matches!(err_discard, cqrs_es_flow::FlowError::Invalid(_)),
            "{iso_sql} discard should fail with Invalid: {err_discard}"
        );
        tx.rollback().await.unwrap();

        let mut tx = pool.begin().await.unwrap();
        sqlx::query(iso_sql).execute(&mut *tx).await.unwrap();
        let err_lock = lock_snapshot_stream_in_transaction(&mut tx, SnapCounter1::TYPE, "rr-erase")
            .await
            .unwrap_err();
        assert!(
            matches!(err_lock, cqrs_es_flow::FlowError::Invalid(_)),
            "{iso_sql} lock should fail with Invalid: {err_lock}"
        );
        tx.rollback().await.unwrap();
    }

    // Even if a REPEATABLE READ tx has already frozen a pre-erasure MVCC snapshot while an
    // erasure transaction holds the stream lock, force_replace rejects it rather than waiting
    // and restoring erased state after erasure commits.
    let mut erase_tx = pool.begin().await.unwrap();
    assert!(
        discard_snapshot_in_transaction(&mut erase_tx, SnapCounter1::TYPE, "rr-erase")
            .await
            .unwrap()
    );

    let mut rr_tx = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *rr_tx)
        .await
        .unwrap();
    let pre_erasure_visible: i64 =
        sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_id = 'rr-erase'")
            .fetch_one(&mut *rr_tx)
            .await
            .unwrap();
    assert_eq!(pre_erasure_visible, 1);

    sqlx::query("DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = 'rr-erase'")
        .bind(SnapCounter1::TYPE)
        .execute(&mut *erase_tx)
        .await
        .unwrap();
    erase_aggregate(&mut *erase_tx, SnapCounter1::TYPE, "rr-erase")
        .await
        .unwrap();
    erase_tx.commit().await.unwrap();

    let rr_err = force_replace_snapshot_in_transaction::<SnapCounter1>(&mut rr_tx, "rr-erase")
        .await
        .unwrap_err();
    assert!(
        matches!(rr_err, AggregateError::UnexpectedError(_)),
        "REPEATABLE READ rebuild must fail rather than restore erased data: {rr_err}"
    );
    rr_tx.rollback().await.unwrap();

    let snap_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'rr-erase'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(snap_count, 0);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview_p1_redaction_of_covered_event_fences_stale_reader_when_discarded_or_rebuilt(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;

    // Case A: in-place redaction with `discard_snapshot_in_transaction`.
    let cqrs = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    cqrs.execute(
        "redact-discard",
        CounterCommand::IncrementMany { deltas: vec![7] },
    )
    .await
    .unwrap();

    let store = pg_snapshot_store::<SnapCounter1>(pool.clone());
    let mut stale_a = store.load_aggregate("redact-discard").await.unwrap();
    assert_eq!(stale_a.snapshot_sequence(), 1);
    assert_eq!(stale_a.aggregate().total, 7);

    let mut tx_a = pool.begin().await.unwrap();
    assert!(
        discard_snapshot_in_transaction(&mut tx_a, SnapCounter1::TYPE, "redact-discard")
            .await
            .unwrap()
    );
    sqlx::query(
        "UPDATE events SET payload = '{\"Incremented\":{\"delta\":0}}'::json
          WHERE aggregate_type = $1 AND aggregate_id = 'redact-discard' AND sequence = 1",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&mut *tx_a)
    .await
    .unwrap();
    tx_a.commit().await.unwrap();

    let sink_a = EventSink::<SnapCounter1>::default();
    stale_a
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![1] },
            &(),
            &sink_a,
        )
        .await
        .unwrap();
    let err_a = store
        .commit(sink_a.collect().await, stale_a, Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(err_a, AggregateError::AggregateConflict),
        "stale snapshot reader must conflict after discard + redaction: {err_a}"
    );

    cqrs.execute(
        "redact-discard",
        CounterCommand::IncrementMany { deltas: vec![1] },
    )
    .await
    .unwrap();
    let mut fresh_a = store.load_aggregate("redact-discard").await.unwrap();
    assert_eq!(fresh_a.aggregate().total, 1);

    // Case B: in-place redaction followed by `force_replace_snapshot_in_transaction` in one tx.
    cqrs.execute(
        "redact-replace",
        CounterCommand::IncrementMany { deltas: vec![7] },
    )
    .await
    .unwrap();
    let mut stale_b = store.load_aggregate("redact-replace").await.unwrap();
    assert_eq!(stale_b.snapshot_sequence(), 1);
    assert_eq!(stale_b.aggregate().total, 7);

    let mut tx_b = pool.begin().await.unwrap();
    lock_snapshot_stream_in_transaction(&mut tx_b, SnapCounter1::TYPE, "redact-replace")
        .await
        .unwrap();
    sqlx::query(
        "UPDATE events SET payload = '{\"Incremented\":{\"delta\":0}}'::json
          WHERE aggregate_type = $1 AND aggregate_id = 'redact-replace' AND sequence = 1",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&mut *tx_b)
    .await
    .unwrap();
    let rebuilt_seq =
        force_replace_snapshot_in_transaction::<SnapCounter1>(&mut tx_b, "redact-replace")
            .await
            .unwrap();
    assert_eq!(rebuilt_seq, Some(1));
    tx_b.commit().await.unwrap();

    let sink_b = EventSink::<SnapCounter1>::default();
    stale_b
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![1] },
            &(),
            &sink_b,
        )
        .await
        .unwrap();
    let err_b = store
        .commit(sink_b.collect().await, stale_b, Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(err_b, AggregateError::AggregateConflict),
        "stale snapshot reader must conflict after redaction + force_replace: {err_b}"
    );

    cqrs.execute(
        "redact-replace",
        CounterCommand::IncrementMany { deltas: vec![1] },
    )
    .await
    .unwrap();
    let mut fresh_b = store.load_aggregate("redact-replace").await.unwrap();
    assert_eq!(fresh_b.aggregate().total, 1);
    let (oracle_b, oracle_seq) = full_replay_oracle::<SnapCounter1>(&pool, "redact-replace").await;
    assert_eq!(oracle_seq, 2);
    assert_eq!(fresh_b.aggregate().total, oracle_b.total);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview_p2_sequence_zero_rejected_by_ddl_and_ignored_from_legacy_table(pool: PgPool) {
    setup_snapshots(&pool).await;

    // 1. Consumer-owned DDL rejects last_sequence = 0 via CHECK constraint.
    let insert_zero = sqlx::query(
        "INSERT INTO aggregate_snapshots (aggregate_type, aggregate_id, last_sequence, schema_version, state)
         VALUES ($1, 'ddl-zero', 0, 1, '{}'::jsonb)",
    )
    .bind(SnapCounter100::TYPE)
    .execute(&pool)
    .await
    .unwrap_err();
    let db_err = insert_zero.as_database_error().unwrap();
    assert_eq!(db_err.code().as_deref(), Some("23514"));

    // 2. If a pre-existing/custom snapshot table contains last_sequence = 0, loader treats it as
    //    a cache miss (`MissCorruptState`) without applying it and discards it on next append.
    sqlx::query(
        "CREATE TABLE legacy_aggregate_snapshots (
             aggregate_type text NOT NULL,
             aggregate_id   text NOT NULL,
             last_sequence  bigint CHECK (last_sequence >= 0) NOT NULL,
             schema_version bigint CHECK (schema_version >= 1) NOT NULL,
             state          jsonb NOT NULL,
             PRIMARY KEY (aggregate_type, aggregate_id)
         )",
    )
    .execute(&pool)
    .await
    .unwrap();

    let legacy_repo = PgSnapshotRepository::new(pool.clone())
        .with_tables("events", "legacy_aggregate_snapshots")
        .unwrap();
    let legacy_store = SnapshotEventStore::<_, SnapCounter100>::new(legacy_repo);
    let legacy_cqrs = CqrsFramework::new(legacy_store, vec![], ());
    legacy_cqrs
        .execute(
            "legacy-zero",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO legacy_aggregate_snapshots
             (aggregate_type, aggregate_id, last_sequence, schema_version, state)
         VALUES ($1, 'legacy-zero', 0, 1, '{\"total\": 999, \"applied_events\": 999, \"last_delta\": 999}'::jsonb)",
    )
    .bind(SnapCounter100::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let inspect_repo = PgSnapshotRepository::new(pool.clone())
        .with_tables("events", "legacy_aggregate_snapshots")
        .unwrap();
    let inspect_store = SnapshotEventStore::<_, SnapCounter100>::new(inspect_repo).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });
    let mut loaded = inspect_store.load_aggregate("legacy-zero").await.unwrap();
    assert_eq!(loaded.snapshot_sequence(), 0);
    assert_eq!(loaded.aggregate().total, 1);
    assert_eq!(loaded.aggregate().applied_events, 1);
    assert_eq!(
        loads.lock().unwrap().pop().unwrap().outcome,
        SnapshotLoadOutcome::MissCorruptState
    );

    // Sub-threshold append commits cleanly and discards the bogus sequence-zero row.
    CqrsFramework::new(inspect_store, vec![], ())
        .execute(
            "legacy-zero",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();

    let remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM legacy_aggregate_snapshots WHERE aggregate_id = 'legacy-zero'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(remaining, 0);

    let verify_repo = PgSnapshotRepository::new(pool.clone())
        .with_tables("events", "legacy_aggregate_snapshots")
        .unwrap();
    let mut reloaded = SnapshotEventStore::<_, SnapCounter100>::new(verify_repo)
        .load_aggregate("legacy-zero")
        .await
        .unwrap();
    assert_eq!(reloaded.aggregate().total, 2);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview2_p2_sequence_zero_event_in_events_table_fails_snapshot_load(pool: PgPool) {
    setup_snapshots(&pool).await;

    // Case 1: Only sequence = 0 exists in `events`.
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ($1, 'ev-zero-only', 0, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":7}}'::json, '{}'::json)",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    // Case 2: Both sequence = 0 and sequence = 1 exist without a snapshot.
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ($1, 'ev-zero-and-one', 0, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":7}}'::json, '{}'::json),
                ($1, 'ev-zero-and-one', 1, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":2}}'::json, '{}'::json)",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    // Case 3: Both sequence = 0 and sequence = 1 exist with a snapshot at sequence = 1.
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ($1, 'ev-zero-with-snap', 0, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":7}}'::json, '{}'::json),
                ($1, 'ev-zero-with-snap', 1, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":2}}'::json, '{}'::json)",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO aggregate_snapshots (aggregate_type, aggregate_id, last_sequence, schema_version, state)
         VALUES ($1, 'ev-zero-with-snap', 1, 1, '{\"total\": 2, \"applied_events\": 1, \"last_delta\": 2}'::jsonb)",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    let store = pg_snapshot_store::<SnapCounter1>(pool.clone());
    for id in ["ev-zero-only", "ev-zero-and-one", "ev-zero-with-snap"] {
        let ev_err = store.load_events(id).await.unwrap_err();
        assert!(
            matches!(ev_err, AggregateError::UnexpectedError(_)),
            "{id} load_events should fail: {ev_err}"
        );
        let agg_err = store.load_aggregate(id).await.unwrap_err();
        assert!(
            matches!(agg_err, AggregateError::UnexpectedError(_)),
            "{id} load_aggregate should fail rather than return an empty/partial aggregate: {agg_err}"
        );
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview2_p2_negative_snapshot_sequence_and_version_in_custom_table_repair_cleanly(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;

    // Custom table accepted by `verify_snapshot_table` without `CHECK (>= 1)` constraints.
    sqlx::query(
        "CREATE TABLE custom_unconstrained_snapshots (
             aggregate_type text NOT NULL,
             aggregate_id   text NOT NULL,
             last_sequence  bigint NOT NULL,
             schema_version bigint NOT NULL,
             state          jsonb NOT NULL,
             PRIMARY KEY (aggregate_type, aggregate_id)
         )",
    )
    .execute(&pool)
    .await
    .unwrap();
    postgres_es_flow::snapshot::verify_snapshot_table(&pool, "custom_unconstrained_snapshots")
        .await
        .unwrap();

    let custom_repo = PgSnapshotRepository::new(pool.clone())
        .with_tables("events", "custom_unconstrained_snapshots")
        .unwrap();

    // Seed two streams, then inject negative last_sequence / schema_version snapshot rows.
    let cqrs_100 = CqrsFramework::new(
        SnapshotEventStore::<_, SnapCounter100>::new(custom_repo.clone()),
        vec![],
        (),
    );
    cqrs_100
        .execute("neg-sub", CounterCommand::IncrementMany { deltas: vec![5] })
        .await
        .unwrap();

    let cqrs_1 = CqrsFramework::new(
        SnapshotEventStore::<_, SnapCounter1>::new(custom_repo.clone()),
        vec![],
        (),
    );
    cqrs_1
        .execute(
            "neg-every1",
            CounterCommand::IncrementMany { deltas: vec![5] },
        )
        .await
        .unwrap();

    // Inject both negative last_sequence and negative schema_version on `neg-sub` (sub-threshold),
    // and negative last_sequence with matching schema_version on `neg-every1` (threshold repair).
    sqlx::query(
        "INSERT INTO custom_unconstrained_snapshots
             (aggregate_type, aggregate_id, last_sequence, schema_version, state)
         VALUES ($1, 'neg-sub', -5, -2, '{\"total\": 999, \"applied_events\": 999, \"last_delta\": 999}'::jsonb)
         ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE
         SET last_sequence = EXCLUDED.last_sequence,
             schema_version = EXCLUDED.schema_version,
             state = EXCLUDED.state",
    )
    .bind(SnapCounter100::TYPE)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE custom_unconstrained_snapshots
            SET last_sequence = -3,
                state = '{\"total\": 888, \"applied_events\": 888, \"last_delta\": 888}'::jsonb
          WHERE aggregate_type = $1 AND aggregate_id = 'neg-every1'",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    // 1. Sub-threshold append on `neg-sub` must recover total=5 -> 6 and discard the negative row.
    let mut loaded_sub = SnapshotEventStore::<_, SnapCounter100>::new(custom_repo.clone())
        .load_aggregate("neg-sub")
        .await
        .unwrap();
    assert_eq!(loaded_sub.snapshot_sequence(), 0);
    assert_eq!(loaded_sub.aggregate().total, 5);
    cqrs_100
        .execute("neg-sub", CounterCommand::IncrementMany { deltas: vec![1] })
        .await
        .unwrap();
    let remaining_sub: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM custom_unconstrained_snapshots WHERE aggregate_id = 'neg-sub'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(remaining_sub, 0);

    // 2. Threshold append on `neg-every1` must recover total=5 -> 7 and replace the negative row.
    let mut loaded_1 = SnapshotEventStore::<_, SnapCounter1>::new(custom_repo.clone())
        .load_aggregate("neg-every1")
        .await
        .unwrap();
    assert_eq!(loaded_1.snapshot_sequence(), 0);
    assert_eq!(loaded_1.aggregate().total, 5);
    cqrs_1
        .execute(
            "neg-every1",
            CounterCommand::IncrementMany { deltas: vec![2] },
        )
        .await
        .unwrap();

    let (seq, ver): (i64, i64) = sqlx::query_as(
        "SELECT last_sequence, schema_version
           FROM custom_unconstrained_snapshots
          WHERE aggregate_type = $1 AND aggregate_id = 'neg-every1'",
    )
    .bind(SnapCounter1::TYPE)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((seq, ver), (2, 1));
    let mut reloaded_1 = SnapshotEventStore::<_, SnapCounter1>::new(custom_repo)
        .load_aggregate("neg-every1")
        .await
        .unwrap();
    assert_eq!(reloaded_1.snapshot_sequence(), 2);
    assert_eq!(reloaded_1.aggregate().total, 7);
}

// ---- Re-review 3 regression tests ----------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview3_p1_erasure_and_event_only_id_reuse_does_not_resurrect_snapshot(pool: PgPool) {
    setup_snapshots(&pool).await;

    // 1. Create aggregate through snapshot store with state 777.
    let snap_cqrs = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    snap_cqrs
        .execute(
            "reuse-id",
            CounterCommand::IncrementMany { deltas: vec![777] },
        )
        .await
        .unwrap();

    // 2. Erase following the documented snapshot-enabled sequence: discard_snapshot_in_transaction
    //    first, then DELETE FROM events and erase_aggregate.
    let mut tx = pool.begin().await.unwrap();
    assert!(
        discard_snapshot_in_transaction(&mut tx, SnapCounter1::TYPE, "reuse-id")
            .await
            .unwrap()
    );
    sqlx::query("DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = 'reuse-id'")
        .bind(SnapCounter1::TYPE)
        .execute(&mut *tx)
        .await
        .unwrap();
    erase_aggregate(&mut *tx, SnapCounter1::TYPE, "reuse-id")
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // 3. Recreate the exact same ID through the event-only store with state 1.
    let event_only = postgres_es::postgres_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    event_only
        .execute(
            "reuse-id",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();

    // 4. Load through the snapshot store: must observe 1 (matching full replay), never 777.
    let (oracle, oracle_seq) = full_replay_oracle::<SnapCounter1>(&pool, "reuse-id").await;
    assert_eq!(oracle_seq, 1);
    assert_eq!(oracle.total, 1);

    let mut loaded = pg_snapshot_store::<SnapCounter1>(pool.clone())
        .load_aggregate("reuse-id")
        .await
        .unwrap();
    assert_eq!(loaded.snapshot_sequence(), 0);
    assert_eq!(loaded.aggregate().total, 1);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview3_p2_missing_event_covered_by_snapshot_fails_load_and_commit(pool: PgPool) {
    setup_snapshots(&pool).await;

    let cqrs = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    for delta in [1, 2, 3] {
        cqrs.execute(
            "gap-behind-snap",
            CounterCommand::IncrementMany {
                deltas: vec![delta],
            },
        )
        .await
        .unwrap();
    }

    // 1. Without the events guard trigger, separated exhaustive verification APIs (`load_events`,
    //    `SnapshotEventStore::verify_stream_integrity`, `PgSnapshotRepository::verify_stream_integrity`,
    //    and `force_replace_snapshot`) catch the hidden gap even though normal `load_aggregate`
    //    runs O(1 + tail) bounds checks.
    sqlx::query(
        "DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = 'gap-behind-snap' AND sequence = 2",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    let store = pg_snapshot_store::<SnapCounter1>(pool.clone());
    let repo = PgSnapshotRepository::new(pool.clone());
    let ev_err = store.load_events("gap-behind-snap").await.unwrap_err();
    assert!(
        matches!(ev_err, AggregateError::UnexpectedError(_)),
        "load_events should fail: {ev_err}"
    );
    let store_verify_err = store
        .verify_stream_integrity("gap-behind-snap")
        .await
        .unwrap_err();
    assert!(
        matches!(store_verify_err, AggregateError::UnexpectedError(_)),
        "verify_stream_integrity must detect hidden gap: {store_verify_err}"
    );
    let repo_verify_err = repo
        .verify_stream_integrity(SnapCounter1::TYPE, "gap-behind-snap")
        .await
        .unwrap_err();
    assert!(
        repo_verify_err.to_string().contains("non-contiguous")
            || repo_verify_err.to_string().contains("corrupt"),
        "unexpected repo verify error: {repo_verify_err}"
    );
    let force_err = force_replace_snapshot::<SnapCounter1>(&pool, "gap-behind-snap")
        .await
        .unwrap_err();
    assert!(
        matches!(force_err, AggregateError::UnexpectedError(_)),
        "force_replace_snapshot must detect hidden gap: {force_err}"
    );

    // 2. With opt-in transactional events guard installed, out-of-band DELETE invalidates the
    //    cached snapshot row automatically so normal `load_aggregate` and stale pre-loaded commits
    //    are immediately blocked without O(N) scans during normal commands.
    install_snapshot_events_guard(&pool, "events", DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();
    for delta in [1, 2, 3] {
        cqrs.execute(
            "gap-guarded",
            CounterCommand::IncrementMany {
                deltas: vec![delta],
            },
        )
        .await
        .unwrap();
    }
    let mut pre_loaded = store.load_aggregate("gap-guarded").await.unwrap();
    assert_eq!(pre_loaded.snapshot_sequence(), 3);
    assert_eq!(pre_loaded.aggregate().total, 6);

    sqlx::query(
        "DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = 'gap-guarded' AND sequence = 2",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    let guarded_load_err = store.load_aggregate("gap-guarded").await.unwrap_err();
    assert!(
        matches!(guarded_load_err, AggregateError::UnexpectedError(_)),
        "guarded load_aggregate must fail on deleted historical event: {guarded_load_err}"
    );

    let sink = EventSink::<SnapCounter1>::default();
    pre_loaded
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![4] },
            &(),
            &sink,
        )
        .await
        .unwrap();
    let guarded_commit_err = store
        .commit(sink.collect().await, pre_loaded, Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(
            guarded_commit_err,
            AggregateError::AggregateConflict | AggregateError::UnexpectedError(_)
        ),
        "guarded pre_loaded commit must be rejected rather than appending: {guarded_commit_err}"
    );
    // And a fresh retry cannot proceed either.
    let retry_err = cqrs
        .execute(
            "gap-guarded",
            CounterCommand::IncrementMany { deltas: vec![4] },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(retry_err, AggregateError::UnexpectedError(_)),
        "retry after guarded conflict must fail on corrupt history: {retry_err}"
    );
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 1, version = 1)]
struct NulTextAggregate {
    messages: Vec<String>,
    keyed: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum NulTextEvent {
    Recorded { key: String, text: String },
}

impl cqrs_es::DomainEvent for NulTextEvent {
    fn event_type(&self) -> String {
        "Recorded".to_owned()
    }
    fn event_version(&self) -> String {
        "1.0".to_owned()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("nul text error")]
struct NulTextError;

impl Aggregate for NulTextAggregate {
    type Command = (String, String);
    type Event = NulTextEvent;
    type Error = NulTextError;
    type Services = ();

    const TYPE: &'static str = "NulTextAggregate";

    async fn handle(
        &mut self,
        (key, text): Self::Command,
        _: &Self::Services,
        sink: &EventSink<Self>,
    ) -> Result<(), Self::Error> {
        sink.write(NulTextEvent::Recorded { key, text }, self).await;
        Ok(())
    }

    fn apply(&mut self, event: Self::Event) {
        let NulTextEvent::Recorded { key, text } = event;
        self.keyed.insert(key, text.clone());
        self.messages.push(text);
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview3_p2_json_nul_character_roundtrips_losslessly_across_events_and_snapshots(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;

    // 1. Historical event with `\u0000` in payload stored in `events.payload` (`json` column,
    //    which PostgreSQL allows and event-only replay handles cleanly).
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ($1, 'nul-1', 1, 'Recorded', '1.0', $2::json, '{}'::json)",
    )
    .bind(NulTextAggregate::TYPE)
    .bind(r#"{"Recorded":{"key":"k\u00001","text":"hello\u0000world"}}"#)
    .execute(&pool)
    .await
    .unwrap();

    // 2. Event-only store replays the historical `\u0000` event without error.
    let event_only = postgres_es::postgres_cqrs::<NulTextAggregate>(pool.clone(), vec![], ());
    event_only
        .execute("nul-1", ("plain".to_owned(), "after-nul".to_owned()))
        .await
        .unwrap();

    // 3. Append a new `\u0000` command through the snapshot store (triggers snapshot write + NUL wrapper).
    let snap_cqrs = pg_snapshot_cqrs::<NulTextAggregate>(pool.clone(), vec![], ());
    snap_cqrs
        .execute(
            "nul-1",
            ("k\u{0000}2".to_owned(), "second\u{0000}entry".to_owned()),
        )
        .await
        .unwrap();

    // 4. Reload from snapshot store (Hit) and confirm exact equality with full replay & `\0` intact.
    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store = pg_snapshot_store::<NulTextAggregate>(pool.clone()).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });
    let mut loaded = store.load_aggregate("nul-1").await.unwrap();
    assert_eq!(loaded.snapshot_sequence(), 3);
    assert_eq!(
        loads.lock().unwrap().pop().unwrap().outcome,
        SnapshotLoadOutcome::Hit
    );
    assert_eq!(
        loaded.aggregate().messages,
        vec![
            "hello\u{0000}world".to_owned(),
            "after-nul".to_owned(),
            "second\u{0000}entry".to_owned()
        ]
    );
    assert_eq!(
        loaded
            .aggregate()
            .keyed
            .get("k\u{0000}1")
            .map(String::as_str),
        Some("hello\u{0000}world")
    );
    assert_eq!(
        loaded
            .aggregate()
            .keyed
            .get("k\u{0000}2")
            .map(String::as_str),
        Some("second\u{0000}entry")
    );

    // 5. force_replace_snapshot also handles NUL-containing JSON losslessly.
    let forced = force_replace_snapshot::<NulTextAggregate>(&pool, "nul-1")
        .await
        .unwrap();
    assert_eq!(forced, Some(3));
    let mut after_force = store.load_aggregate("nul-1").await.unwrap();
    assert_eq!(after_force.aggregate(), loaded.aggregate());
}

// ---- Re-review 4 regression tests ----------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview4_p1_below_threshold_erasure_under_rust_lock_blocks_concurrent_force_replace(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;

    // 1. Create an aggregate below its snapshot threshold (every = 100 -> no snapshot row yet).
    let snap_cqrs = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    snap_cqrs
        .execute(
            "erase-below-thresh",
            CounterCommand::IncrementMany { deltas: vec![777] },
        )
        .await
        .unwrap();
    let row_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'erase-below-thresh'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row_count, 0);

    // 2. Begin erasure via the required Rust READ COMMITTED helper `discard_snapshot_in_transaction`,
    //    which acquires the advisory stream lock even when no snapshot row exists.
    let mut tx = pool.begin().await.unwrap();
    assert!(
        !discard_snapshot_in_transaction(&mut tx, SnapCounter100::TYPE, "erase-below-thresh")
            .await
            .unwrap()
    );

    // 3. Concurrently invoke `force_replace_snapshot` while the erasure transaction still holds
    //    the lock; it must wait until erasure commits and return Ok(None) rather than materializing 777.
    let pool_clone = pool.clone();
    let rebuild_handle = tokio::spawn(async move {
        force_replace_snapshot::<SnapCounter100>(&pool_clone, "erase-below-thresh").await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!rebuild_handle.is_finished());

    sqlx::query(
        "DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = 'erase-below-thresh'",
    )
    .bind(SnapCounter100::TYPE)
    .execute(&mut *tx)
    .await
    .unwrap();
    erase_aggregate(&mut *tx, SnapCounter100::TYPE, "erase-below-thresh")
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let rebuild_res = rebuild_handle.await.unwrap().unwrap();
    assert_eq!(rebuild_res, None);

    // 4. Recreate the same ID through the event-only store with state 1; snapshot load sees 1.
    let event_only = postgres_es::postgres_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    event_only
        .execute(
            "erase-below-thresh",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();

    let mut loaded = pg_snapshot_store::<SnapCounter100>(pool)
        .load_aggregate("erase-below-thresh")
        .await
        .unwrap();
    assert_eq!(loaded.snapshot_sequence(), 0);
    assert_eq!(loaded.aggregate().total, 1);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview4_p2_reserved_key_and_envelope_shaped_aggregate_states_never_collide(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;
    let snap_cqrs = pg_snapshot_cqrs::<NulTextAggregate>(pool.clone(), vec![], ());
    let store = pg_snapshot_store::<NulTextAggregate>(pool.clone());

    // 1. State containing the old heuristic key pointing at serialized JSON with `\u0000`, plus an
    //    adversarial envelope-shaped JSON string WITHOUT NUL in the aggregate state itself.
    let adversarial_legacy = r#"{"__cqrs_es_flow_nul_escaped_json_v1__":"{\"x\":\"\\u0000\"}"}"#;
    let adversarial_v2 =
        r#"{"$cqrs_es_flow_snapshot":2,"encoding":"json_text","state":"{\"hack\":true}"}"#;

    snap_cqrs
        .execute(
            "collision-nonul",
            (
                "__cqrs_es_flow_nul_escaped_json_v1__".to_owned(),
                adversarial_legacy.to_owned(),
            ),
        )
        .await
        .unwrap();
    snap_cqrs
        .execute(
            "collision-nonul",
            ("v2_lookalike".to_owned(), adversarial_v2.to_owned()),
        )
        .await
        .unwrap();

    let mut loaded = store.load_aggregate("collision-nonul").await.unwrap();
    assert_eq!(loaded.snapshot_sequence(), 2);
    assert_eq!(
        loaded.aggregate().messages,
        vec![adversarial_legacy.to_owned(), adversarial_v2.to_owned()]
    );

    // Verify stored row carries explicit outer encoding metadata (`encoding: "jsonb"`).
    let stored_state: serde_json::Value = sqlx::query_scalar(
        "SELECT state FROM aggregate_snapshots WHERE aggregate_type = $1 AND aggregate_id = 'collision-nonul'",
    )
    .bind(NulTextAggregate::TYPE)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored_state["$cqrs_es_flow_snapshot"], 2);
    assert_eq!(stored_state["encoding"], "jsonb");

    // 2. Also test an object whose JSON literally matches the single-key legacy wrapper when serialized
    //    directly via serde_json::Value in `SnapshotEventStore` (BTreeMap<String, String> with exact key).
    #[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
    #[snapshot(every = 1, version = 1)]
    struct RawMapAggregate {
        #[serde(flatten)]
        fields: std::collections::BTreeMap<String, serde_json::Value>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct SetField {
        k: String,
        v: serde_json::Value,
    }
    impl cqrs_es::DomainEvent for SetField {
        fn event_type(&self) -> String {
            "SetField".to_owned()
        }
        fn event_version(&self) -> String {
            "1.0".to_owned()
        }
    }
    #[derive(Debug, thiserror::Error)]
    #[error("raw map error")]
    struct RawMapErr;
    impl Aggregate for RawMapAggregate {
        type Command = (String, serde_json::Value);
        type Event = SetField;
        type Error = RawMapErr;
        type Services = ();
        const TYPE: &'static str = "RawMapAggregate";
        async fn handle(
            &mut self,
            (k, v): Self::Command,
            _: &(),
            sink: &EventSink<Self>,
        ) -> Result<(), RawMapErr> {
            sink.write(SetField { k, v }, self).await;
            Ok(())
        }
        fn apply(&mut self, ev: SetField) {
            self.fields.insert(ev.k, ev.v);
        }
    }

    let raw_cqrs = pg_snapshot_cqrs::<RawMapAggregate>(pool.clone(), vec![], ());
    let raw_store = pg_snapshot_store::<RawMapAggregate>(pool.clone());

    // Exact 1-key legacy wrapper collision (no NUL in aggregate state itself!)
    raw_cqrs
        .execute(
            "exact-legacy-key",
            (
                "__cqrs_es_flow_nul_escaped_json_v1__".to_owned(),
                serde_json::json!(r#"{"x":"\u0000"}"#),
            ),
        )
        .await
        .unwrap();
    let mut loaded_legacy_key = raw_store.load_aggregate("exact-legacy-key").await.unwrap();
    assert_eq!(
        loaded_legacy_key
            .aggregate()
            .fields
            .get("__cqrs_es_flow_nul_escaped_json_v1__"),
        Some(&serde_json::json!(r#"{"x":"\u0000"}"#))
    );
    let expected_legacy = raw_store.load_events("exact-legacy-key").await.unwrap();
    let mut replay_legacy = RawMapAggregate::default();
    for env in expected_legacy {
        replay_legacy.apply(env.payload);
    }
    assert_eq!(loaded_legacy_key.aggregate(), &replay_legacy);

    // Exact v2 envelope key collision (3 matching keys as user aggregate state!)
    raw_cqrs
        .execute(
            "exact-v2-keys",
            ("$cqrs_es_flow_snapshot".to_owned(), serde_json::json!(2)),
        )
        .await
        .unwrap();
    raw_cqrs
        .execute(
            "exact-v2-keys",
            ("encoding".to_owned(), serde_json::json!("json_text")),
        )
        .await
        .unwrap();
    raw_cqrs
        .execute(
            "exact-v2-keys",
            ("state".to_owned(), serde_json::json!(r#"{"hack":1}"#)),
        )
        .await
        .unwrap();
    let mut loaded_v2_keys = raw_store.load_aggregate("exact-v2-keys").await.unwrap();
    assert_eq!(
        loaded_v2_keys.aggregate().fields.get("state"),
        Some(&serde_json::json!(r#"{"hack":1}"#))
    );
    let expected_v2 = raw_store.load_events("exact-v2-keys").await.unwrap();
    let mut replay_v2 = RawMapAggregate::default();
    for env in expected_v2 {
        replay_v2.apply(env.payload);
    }
    assert_eq!(loaded_v2_keys.aggregate(), &replay_v2);
}

// ---- Re-review 5 regression tests ----------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview5_p1_guarded_uncommitted_delete_serializes_with_concurrent_force_replace(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;
    install_snapshot_events_guard(&pool, "events", DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();

    // 1. Create a 3-event aggregate below its snapshot threshold (every = 100 -> 0 snapshot rows).
    let cqrs = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    for delta in [1, 2, 3] {
        cqrs.execute(
            "guard-race",
            CounterCommand::IncrementMany {
                deltas: vec![delta],
            },
        )
        .await
        .unwrap();
    }
    let initial_snaps: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'guard-race'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(initial_snaps, 0);

    // 2. Delete event 2 inside an uncommitted READ COMMITTED transaction.
    let mut del_tx = pool.begin().await.unwrap();
    sqlx::query(
        "DELETE FROM events
          WHERE aggregate_type = $1 AND aggregate_id = 'guard-race' AND sequence = 2",
    )
    .bind(SnapCounter100::TYPE)
    .execute(&mut *del_tx)
    .await
    .unwrap();

    // 3. Concurrently force a snapshot rebuild; it must wait on the guard's per-stream advisory
    //    lock until `del_tx` commits, then observe the gap and fail instead of writing 3-event state.
    let pool_clone = pool.clone();
    let rebuild_handle = tokio::spawn(async move {
        force_replace_snapshot::<SnapCounter100>(&pool_clone, "guard-race").await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !rebuild_handle.is_finished(),
        "force_replace_snapshot must block behind uncommitted guarded DELETE"
    );

    // 4. Commit the deletion.
    del_tx.commit().await.unwrap();

    let rebuild_err = rebuild_handle.await.unwrap().unwrap_err();
    assert!(
        matches!(rebuild_err, AggregateError::UnexpectedError(_)),
        "rebuilder must reject corrupt history after deletion commits: {rebuild_err}"
    );
    let post_snaps: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id = 'guard-race'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(post_snaps, 0);

    let store = pg_snapshot_store::<SnapCounter100>(pool.clone());
    let load_err = store.load_aggregate("guard-race").await.unwrap_err();
    assert!(
        matches!(load_err, AggregateError::UnexpectedError(_)),
        "load_aggregate must fail on corrupt stream: {load_err}"
    );
    let cmd_err = cqrs
        .execute(
            "guard-race",
            CounterCommand::IncrementMany { deltas: vec![4] },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(cmd_err, AggregateError::UnexpectedError(_)),
        "command execution must fail on corrupt stream: {cmd_err}"
    );

    // 5. Also verify non-ASCII / Unicode keys hash identically between Rust and PL/pgSQL guard.
    let unicode_id = "guard-ümlaut-🎉";
    for delta in [10, 20, 30] {
        cqrs.execute(
            unicode_id,
            CounterCommand::IncrementMany {
                deltas: vec![delta],
            },
        )
        .await
        .unwrap();
    }
    let mut del_uni_tx = pool.begin().await.unwrap();
    sqlx::query(
        "DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = 2",
    )
    .bind(SnapCounter100::TYPE)
    .bind(unicode_id)
    .execute(&mut *del_uni_tx)
    .await
    .unwrap();
    let pool_clone2 = pool.clone();
    let rebuild_uni = tokio::spawn(async move {
        force_replace_snapshot::<SnapCounter100>(&pool_clone2, unicode_id).await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!rebuild_uni.is_finished());
    del_uni_tx.commit().await.unwrap();
    let rebuild_uni_err = rebuild_uni.await.unwrap().unwrap_err();
    assert!(matches!(
        rebuild_uni_err,
        AggregateError::UnexpectedError(_)
    ));

    // 6. Guarded DELETE/UPDATE rejects REPEATABLE READ transactions to prevent frozen-snapshot races.
    let mut rr_tx = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *rr_tx)
        .await
        .unwrap();
    let rr_err =
        sqlx::query("DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = 'guard-race'")
            .bind(SnapCounter100::TYPE)
            .execute(&mut *rr_tx)
            .await
            .unwrap_err();
    assert!(
        rr_err.to_string().contains("READ COMMITTED"),
        "expected isolation refusal, got: {rr_err}"
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview5_p2_unsupported_snapshot_envelope_version_triggers_cache_miss_not_corruption(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;

    #[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
    #[snapshot(every = 1, version = 1)]
    struct ArbitraryJsonAggregate {
        #[serde(flatten)]
        fields: std::collections::BTreeMap<String, serde_json::Value>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct PutEntry {
        k: String,
        v: serde_json::Value,
    }
    impl cqrs_es::DomainEvent for PutEntry {
        fn event_type(&self) -> String {
            "PutEntry".to_owned()
        }
        fn event_version(&self) -> String {
            "1.0".to_owned()
        }
    }
    #[derive(Debug, thiserror::Error)]
    #[error("put entry error")]
    struct PutEntryErr;
    impl Aggregate for ArbitraryJsonAggregate {
        type Command = (String, serde_json::Value);
        type Event = PutEntry;
        type Error = PutEntryErr;
        type Services = ();
        const TYPE: &'static str = "ArbitraryJsonAggregate";
        async fn handle(
            &mut self,
            (k, v): Self::Command,
            _: &(),
            sink: &EventSink<Self>,
        ) -> Result<(), PutEntryErr> {
            sink.write(PutEntry { k, v }, self).await;
            Ok(())
        }
        fn apply(&mut self, ev: PutEntry) {
            self.fields.insert(ev.k, ev.v);
        }
    }

    let cqrs = pg_snapshot_cqrs::<ArbitraryJsonAggregate>(pool.clone(), vec![], ());
    cqrs.execute(
        "env-v3",
        ("authentic".to_owned(), serde_json::json!("value-1")),
    )
    .await
    .unwrap();

    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store = pg_snapshot_store::<ArbitraryJsonAggregate>(pool.clone()).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });

    // Replace stored snapshot envelope with unsupported version 3 (and also non-v2/corrupt envelopes).
    for bogus_envelope in [
        serde_json::json!({
            "$cqrs_es_flow_snapshot": 3,
            "encoding": "jsonb",
            "state": {"authentic": "forged"}
        }),
        serde_json::json!({
            "$cqrs_es_flow_snapshot": 99
        }),
        serde_json::json!({
            "$cqrs_es_flow_snapshot": 2,
            "encoding": "future_codec",
            "state": {}
        }),
    ] {
        sqlx::query(
            "INSERT INTO aggregate_snapshots (aggregate_type, aggregate_id, last_sequence, schema_version, state)
             VALUES ($1, 'env-v3', 1, 1, $2)
             ON CONFLICT (aggregate_type, aggregate_id)
             DO UPDATE SET last_sequence = EXCLUDED.last_sequence,
                           schema_version = EXCLUDED.schema_version,
                           state = EXCLUDED.state",
        )
        .bind(ArbitraryJsonAggregate::TYPE)
        .bind(&bogus_envelope)
        .execute(&pool)
        .await
        .unwrap();

        let mut loaded = store.load_aggregate("env-v3").await.unwrap();
        assert_eq!(loaded.snapshot_sequence(), 0, "{bogus_envelope}");
        assert_eq!(
            loads.lock().unwrap().pop().unwrap().outcome,
            SnapshotLoadOutcome::MissCorruptState,
            "{bogus_envelope}"
        );
        assert_eq!(
            loaded.aggregate().fields.get("authentic"),
            Some(&serde_json::json!("value-1"))
        );
        assert!(
            !loaded
                .aggregate()
                .fields
                .contains_key("$cqrs_es_flow_snapshot"),
            "envelope leaked into aggregate state: {:?}",
            loaded.aggregate().fields
        );
    }

    // Next eligible append repairs storage back to v2 envelope and reloads cleanly via Hit.
    cqrs.execute(
        "env-v3",
        ("second".to_owned(), serde_json::json!("value-2")),
    )
    .await
    .unwrap();
    let mut repaired = store.load_aggregate("env-v3").await.unwrap();
    assert_eq!(repaired.snapshot_sequence(), 2);
    assert_eq!(
        loads.lock().unwrap().pop().unwrap().outcome,
        SnapshotLoadOutcome::Hit
    );
    assert_eq!(
        repaired.aggregate().fields.get("authentic"),
        Some(&serde_json::json!("value-1"))
    );
    assert_eq!(
        repaired.aggregate().fields.get("second"),
        Some(&serde_json::json!("value-2"))
    );
}

// ---- Re-review 6 regression tests ----------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview6_p1_guarded_truncate_rejects_repeatable_read_and_fences_rebuild_and_id_reuse(
    pool: PgPool,
) {
    setup_snapshots(&pool).await;
    install_snapshot_events_guard(&pool, "events", DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();

    // 1. Create an aggregate below its snapshot threshold with state 777.
    let snap_cqrs = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    snap_cqrs
        .execute(
            "trunc-race",
            CounterCommand::IncrementMany { deltas: vec![777] },
        )
        .await
        .unwrap();

    // 2. Begin a REPEATABLE READ transaction and freeze its MVCC snapshot.
    let mut rr_tx = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *rr_tx)
        .await
        .unwrap();
    let _: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&mut *rr_tx)
        .await
        .unwrap();

    // 3. Concurrently rebuild and persist the snapshot row (total = 777).
    let rebuilt = force_replace_snapshot::<SnapCounter100>(&pool, "trunc-race")
        .await
        .unwrap();
    assert_eq!(rebuilt, Some(1));

    // 4. Attempting TRUNCATE events inside REPEATABLE READ must be rejected by the TRUNCATE
    //    guard so the frozen snapshot cannot leave the 777 snapshot row behind.
    let trunc_err = sqlx::query("TRUNCATE events")
        .execute(&mut *rr_tx)
        .await
        .unwrap_err();
    assert!(
        trunc_err.to_string().contains("READ COMMITTED"),
        "expected isolation error on TRUNCATE, got: {trunc_err}"
    );
    rr_tx.rollback().await.unwrap();

    // Verify TRUNCATE in READ COMMITTED succeeds and clears both `events` and `aggregate_snapshots`.
    sqlx::query("TRUNCATE events").execute(&pool).await.unwrap();
    let snap_left: i64 = sqlx::query_scalar("SELECT count(*) FROM aggregate_snapshots")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(snap_left, 0);

    // 5. Recreate the same aggregate ID via event-only store with state 1: snapshot load sees 1.
    let event_only = postgres_es::postgres_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    event_only
        .execute(
            "trunc-race",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();

    let mut loaded = pg_snapshot_store::<SnapCounter100>(pool)
        .load_aggregate("trunc-race")
        .await
        .unwrap();
    assert_eq!(loaded.snapshot_sequence(), 0);
    assert_eq!(loaded.aggregate().total, 1);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview6_p2_jsonb_float_normalization_and_signed_zero_roundtrip_losslessly(pool: PgPool) {
    setup_snapshots(&pool).await;

    #[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize, Snapshot)]
    #[snapshot(every = 1, version = 1)]
    struct FloatStateAggregate {
        values: Vec<serde_json::Value>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct PushValue {
        val: serde_json::Value,
    }
    impl cqrs_es::DomainEvent for PushValue {
        fn event_type(&self) -> String {
            "PushValue".to_owned()
        }
        fn event_version(&self) -> String {
            "1.0".to_owned()
        }
    }
    #[derive(Debug, thiserror::Error)]
    #[error("float err")]
    struct FloatErr;
    impl Aggregate for FloatStateAggregate {
        type Command = serde_json::Value;
        type Event = PushValue;
        type Error = FloatErr;
        type Services = ();
        const TYPE: &'static str = "FloatStateAggregate";
        async fn handle(
            &mut self,
            val: serde_json::Value,
            _: &(),
            sink: &EventSink<Self>,
        ) -> Result<(), FloatErr> {
            sink.write(PushValue { val }, self).await;
            Ok(())
        }
        fn apply(&mut self, ev: PushValue) {
            self.values.push(ev.val);
        }
    }

    // Seed events with `1e+18` and `-0.0`, which PostgreSQL `jsonb` normalizes to
    // `1000000000000000000` (u64) and `0.0` if stored directly as unwrapped jsonb.
    let sci_val: serde_json::Value = serde_json::from_str("1e+18").unwrap();
    let neg_zero_val: serde_json::Value = serde_json::from_str("-0.0").unwrap();
    let max_u64_val: serde_json::Value = serde_json::json!(u64::MAX);
    let min_i64_val: serde_json::Value = serde_json::json!(i64::MIN);

    let snap_cqrs = pg_snapshot_cqrs::<FloatStateAggregate>(pool.clone(), vec![], ());
    for val in [&sci_val, &neg_zero_val, &max_u64_val, &min_i64_val] {
        snap_cqrs.execute("float-1", val.clone()).await.unwrap();
    }

    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store = pg_snapshot_store::<FloatStateAggregate>(pool.clone()).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });
    let mut loaded = store.load_aggregate("float-1").await.unwrap();
    assert_eq!(loaded.snapshot_sequence(), 4);
    assert_eq!(
        loads.lock().unwrap().pop().unwrap().outcome,
        SnapshotLoadOutcome::Hit
    );

    let events = store.load_events("float-1").await.unwrap();
    let mut replayed = FloatStateAggregate::default();
    for env in events {
        replayed.apply(env.payload);
    }

    // Exact serde_json::Value parity (distinguishes float 1e18 from u64, and -0.0 from 0.0).
    assert_eq!(loaded.aggregate(), &replayed);
    assert!(loaded.aggregate().values[0].is_f64());
    assert!(
        loaded.aggregate().values[1]
            .as_f64()
            .unwrap()
            .is_sign_negative()
    );
    assert_eq!(loaded.aggregate().values[2].as_u64(), Some(u64::MAX));
    assert_eq!(loaded.aggregate().values[3].as_i64(), Some(i64::MIN));

    // Confirm integer-only state still uses compact `jsonb` encoding.
    let int_cqrs = pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ());
    int_cqrs
        .execute(
            "int-only",
            CounterCommand::IncrementMany { deltas: vec![5] },
        )
        .await
        .unwrap();
    let encoding: String = sqlx::query_scalar(
        "SELECT state->>'encoding' FROM aggregate_snapshots WHERE aggregate_type = $1 AND aggregate_id = 'int-only'",
    )
    .bind(SnapCounter1::TYPE)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(encoding, "jsonb");
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview6_p2_missing_snapshot_boundary_event_when_head_exceeds_s_is_detected_in_default_mode(
    pool: PgPool,
) {
    // Default differential mode (no `install_snapshot_events_guard`).
    setup_snapshots(&pool).await;

    let cqrs = pg_snapshot_cqrs::<SnapCounter5>(pool.clone(), vec![], ());
    // 5 events -> snapshot at S = 5; 6th event -> S = 5, head = 6.
    for delta in [1, 2, 3, 4, 5, 6] {
        cqrs.execute(
            "boundary-s",
            CounterCommand::IncrementMany {
                deltas: vec![delta],
            },
        )
        .await
        .unwrap();
    }

    let store = pg_snapshot_store::<SnapCounter5>(pool.clone());
    let mut pre_loaded = store.load_aggregate("boundary-s").await.unwrap();
    assert_eq!(pre_loaded.snapshot_sequence(), 5);
    assert_eq!(pre_loaded.loaded_head(), 6);

    // Delete boundary event at S = 5 (while MIN=1, MAX=6, and tail event 6 remain intact).
    sqlx::query(
        "DELETE FROM events
          WHERE aggregate_type = $1 AND aggregate_id = 'boundary-s' AND sequence = 5",
    )
    .bind(SnapCounter5::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    // Default-mode load_aggregate must detect missing boundary event S = 5.
    let load_err = store.load_aggregate("boundary-s").await.unwrap_err();
    assert!(
        matches!(load_err, AggregateError::UnexpectedError(_)),
        "expected CorruptStreamError on missing boundary event S=5, got: {load_err}"
    );

    // Pre-loaded commit with expected_tail_from=5, expected_head=6 must also refuse to append.
    let sink = EventSink::<SnapCounter5>::default();
    pre_loaded
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![7] },
            &(),
            &sink,
        )
        .await
        .unwrap();
    let commit_err = store
        .commit(sink.collect().await, pre_loaded, Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(commit_err, AggregateError::UnexpectedError(_)),
        "commit must reject stream missing snapshot boundary event S=5, got: {commit_err}"
    );
}

// ---- Re-review 7 regression tests ----------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview7_p1_ahead_of_head_snapshot_stays_invalid_across_event_only_writes(pool: PgPool) {
    setup_snapshots(&pool).await;
    install_snapshot_events_guard(&pool, "events", DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();

    // Case A: Snapshot load observes an ahead-of-head row before an event-only writer appends
    // sequence 2. Both persistent invalidation on load and the INSERT guard protect recovery.
    let snap_cqrs = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    let store = pg_snapshot_store::<SnapCounter100>(pool.clone());
    let event_only = postgres_es::postgres_cqrs::<SnapCounter100>(pool.clone(), vec![], ());

    snap_cqrs
        .execute(
            "eo-catchup-a",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO aggregate_snapshots (aggregate_type, aggregate_id, last_sequence, schema_version, state)
         VALUES ($1, 'eo-catchup-a', 2, 1, '{\"total\": 999, \"applied_events\": 2, \"last_delta\": 999}'::jsonb)",
    )
    .bind(SnapCounter100::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    // Step 3: Snapshot load ignores ahead-of-head row and returns state 1.
    let mut loaded_a = store.load_aggregate("eo-catchup-a").await.unwrap();
    assert_eq!(loaded_a.snapshot_sequence(), 0);
    assert_eq!(loaded_a.aggregate().total, 1);

    // Step 4: Event-only writer appends sequence 2.
    event_only
        .execute(
            "eo-catchup-a",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();

    // Step 5: Snapshot load must return 2 (matching full replay), never 999.
    let mut reloaded_a = store.load_aggregate("eo-catchup-a").await.unwrap();
    assert_eq!(reloaded_a.snapshot_sequence(), 0);
    assert_eq!(reloaded_a.aggregate().total, 2);
    let (oracle_a, _) = full_replay_oracle::<SnapCounter100>(&pool, "eo-catchup-a").await;
    assert_eq!(reloaded_a.aggregate(), &oracle_a);

    // Case B: Event-only writer appends sequence 2 BEFORE any snapshot load runs after injection.
    snap_cqrs
        .execute(
            "eo-catchup-b",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO aggregate_snapshots (aggregate_type, aggregate_id, last_sequence, schema_version, state)
         VALUES ($1, 'eo-catchup-b', 2, 1, '{\"total\": 999, \"applied_events\": 2, \"last_delta\": 999}'::jsonb)",
    )
    .bind(SnapCounter100::TYPE)
    .execute(&pool)
    .await
    .unwrap();
    event_only
        .execute(
            "eo-catchup-b",
            CounterCommand::IncrementMany { deltas: vec![1] },
        )
        .await
        .unwrap();
    let mut reloaded_b = store.load_aggregate("eo-catchup-b").await.unwrap();
    assert_eq!(reloaded_b.snapshot_sequence(), 0);
    assert_eq!(reloaded_b.aggregate().total, 2);
    let (oracle_b, _) = full_replay_oracle::<SnapCounter100>(&pool, "eo-catchup-b").await;
    assert_eq!(reloaded_b.aggregate(), &oracle_b);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview7_p2_calculated_float_one_eleventh_preserves_exact_precision(pool: PgPool) {
    setup_snapshots(&pool).await;

    #[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize, Snapshot)]
    #[snapshot(every = 1, version = 1)]
    struct FloatCalcAggregate {
        total: f64,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct DivideAndAdd {
        numerator: f64,
        denominator: f64,
    }
    impl cqrs_es::DomainEvent for DivideAndAdd {
        fn event_type(&self) -> String {
            "DivideAndAdd".to_owned()
        }
        fn event_version(&self) -> String {
            "1.0".to_owned()
        }
    }
    #[derive(Debug, thiserror::Error)]
    #[error("calc err")]
    struct CalcErr;
    impl Aggregate for FloatCalcAggregate {
        type Command = (f64, f64);
        type Event = DivideAndAdd;
        type Error = CalcErr;
        type Services = ();
        const TYPE: &'static str = "FloatCalcAggregate";
        async fn handle(
            &mut self,
            (numerator, denominator): (f64, f64),
            _: &(),
            sink: &EventSink<Self>,
        ) -> Result<(), CalcErr> {
            sink.write(
                DivideAndAdd {
                    numerator,
                    denominator,
                },
                self,
            )
            .await;
            Ok(())
        }
        fn apply(&mut self, ev: DivideAndAdd) {
            self.total += ev.numerator / ev.denominator;
        }
    }

    let cqrs = pg_snapshot_cqrs::<FloatCalcAggregate>(pool.clone(), vec![], ());
    cqrs.execute("calc-11", (1.0, 11.0)).await.unwrap();
    cqrs.execute("calc-11", (1.0, 11.0)).await.unwrap();

    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store = pg_snapshot_store::<FloatCalcAggregate>(pool.clone()).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });
    let mut loaded = store.load_aggregate("calc-11").await.unwrap();
    assert_eq!(loaded.snapshot_sequence(), 2);
    assert_eq!(
        loads.lock().unwrap().pop().unwrap().outcome,
        SnapshotLoadOutcome::Hit
    );

    let events = store.load_events("calc-11").await.unwrap();
    let mut full_replay = FloatCalcAggregate::default();
    for env in events {
        full_replay.apply(env.payload);
    }

    assert_eq!(loaded.aggregate().total, full_replay.total);
    assert_eq!(
        loaded.aggregate().total.to_bits(),
        full_replay.total.to_bits()
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rereview7_p3_failed_load_emits_error_telemetry(pool: PgPool) {
    setup_snapshots(&pool).await;

    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ($1, 'corrupt-tel', 0, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":1}}'::json, '{}'::json)",
    )
    .bind(SnapCounter1::TYPE)
    .execute(&pool)
    .await
    .unwrap();

    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store = pg_snapshot_store::<SnapCounter1>(pool).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });
    let err = store.load_aggregate("corrupt-tel").await.unwrap_err();
    assert!(matches!(err, AggregateError::UnexpectedError(_)), "{err}");

    let report = loads.lock().unwrap().pop().expect("load error report");
    assert_eq!(report.aggregate_type, SnapCounter1::TYPE);
    assert_eq!(report.outcome, SnapshotLoadOutcome::Error);
    assert_eq!(report.snapshot_sequence, 0);
    assert_eq!(report.loaded_sequence, 0);
    assert_eq!(report.replayed_events, 0);
}

// Guarded writes and recovery across concurrent changes to the snapshot row.

async fn guarded_counter(pool: &PgPool, id: &str) {
    setup_snapshots(pool).await;
    install_snapshot_events_guard(pool, "events", DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();
    pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ())
        .execute(id, CounterCommand::IncrementMany { deltas: vec![1] })
        .await
        .unwrap();
}

async fn inject_ahead_counter(pool: &PgPool, id: &str, version: i64) {
    sqlx::query(
        r#"INSERT INTO aggregate_snapshots (aggregate_type, aggregate_id, last_sequence, schema_version, state)
           VALUES ($1, $2, 2, $3, '{"total":999,"applied_events":2,"last_delta":998}')"#,
    )
    .bind(SnapCounter100::TYPE)
    .bind(id)
    .bind(version)
    .execute(pool)
    .await
    .unwrap();
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn guard_recovers_ahead_rows_even_with_incompatible_versions(pool: PgPool) {
    guarded_counter(&pool, "replace").await;
    let below = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    below
        .execute("discard", CounterCommand::IncrementMany { deltas: vec![1] })
        .await
        .unwrap();
    for id in ["replace", "discard"] {
        inject_ahead_counter(&pool, id, 2).await;
        let command = CounterCommand::IncrementMany { deltas: vec![1] };
        if id == "replace" {
            pg_snapshot_cqrs::<SnapCounter1>(pool.clone(), vec![], ())
                .execute(id, command)
                .await
                .unwrap();
        } else {
            below.execute(id, command).await.unwrap();
        }
        let mut loaded = pg_snapshot_store::<SnapCounter100>(pool.clone())
            .load_aggregate(id)
            .await
            .unwrap();
        assert_eq!(
            loaded.snapshot_sequence(),
            if id == "replace" { 2 } else { 0 }
        );
        assert_eq!(loaded.aggregate().total, 2);
        assert_eq!(
            *loaded.aggregate(),
            full_replay_oracle::<SnapCounter100>(&pool, id).await.0
        );
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn guard_rejects_frozen_event_only_inserts(pool: PgPool) {
    guarded_counter(&pool, "frozen").await;
    for isolation in ["REPEATABLE READ", "SERIALIZABLE"] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(&format!("SET TRANSACTION ISOLATION LEVEL {isolation}"))
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT pg_current_snapshot()")
            .execute(&mut *tx)
            .await
            .unwrap();
        inject_ahead_counter(&pool, "frozen", 1).await;
        let err = sqlx::query(
            r#"INSERT INTO events VALUES ($1,'frozen',2,'Incremented','1.0','{"Incremented":{"delta":1}}','{}')"#,
        )
        .bind(SnapCounter100::TYPE)
        .execute(&mut *tx).await.unwrap_err();
        assert!(err.to_string().contains("READ COMMITTED"), "{err}");
        tx.rollback().await.unwrap();
        assert!(
            discard_snapshot(&pool, SnapCounter100::TYPE, "frozen")
                .await
                .unwrap()
        );
    }
    assert_eq!(
        full_replay_oracle::<SnapCounter100>(&pool, "frozen")
            .await
            .1,
        1
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn guard_preserves_snapshot_on_skipped_insert(pool: PgPool) {
    guarded_counter(&pool, "skip").await;
    force_replace_snapshot::<SnapCounter100>(&pool, "skip")
        .await
        .unwrap();
    // Reinstallation upgrades existing triggers and is safe to repeat.
    install_snapshot_events_guard(&pool, "events", DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();
    let result = sqlx::query("INSERT INTO events SELECT * FROM events ON CONFLICT DO NOTHING")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(result.rows_affected(), 0);
    let loaded = pg_snapshot_store::<SnapCounter100>(pool)
        .load_aggregate("skip")
        .await
        .unwrap();
    assert_eq!(loaded.snapshot_sequence(), 1);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn guard_preserves_repair_between_snapshot_read_and_full_replay(pool: PgPool) {
    guarded_counter(&pool, "repair").await;
    sqlx::query(r#"INSERT INTO aggregate_snapshots VALUES ($1, 'repair', 1, 1, '{"wrong":1}')"#)
        .bind(SnapCounter100::TYPE)
        .execute(&pool)
        .await
        .unwrap();

    // Run the repair after the candidate fails deserialization but before the full
    // stream read starts. The repair uses an independent connection, with no sleeps.
    let writer = pool.clone();
    let reads = std::sync::atomic::AtomicUsize::new(0);
    let reader = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .before_acquire(move |_, _| {
            let writer = writer.clone();
            let index = reads.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if index == 1 {
                    assert_eq!(
                        force_replace_snapshot::<SnapCounter100>(&writer, "repair")
                            .await
                            .unwrap(),
                        Some(1)
                    );
                }
                Ok(true)
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = pg_snapshot_store::<SnapCounter100>(reader.clone());
    let mut loaded = store.load_aggregate("repair").await.unwrap();
    assert_eq!(loaded.aggregate().total, 1);
    let other = pg_snapshot_store::<SnapCounter100>(pool.clone());
    assert_eq!(
        other
            .load_aggregate("repair")
            .await
            .unwrap()
            .snapshot_sequence(),
        1
    );

    // Cleanup must also leave the replacement alone on a sub-threshold commit.
    let sink = EventSink::<SnapCounter100>::default();
    loaded
        .aggregate()
        .handle(
            CounterCommand::IncrementMany { deltas: vec![2] },
            &(),
            &sink,
        )
        .await
        .unwrap();
    store
        .commit(sink.collect().await, loaded, Default::default())
        .await
        .unwrap();
    let mut refreshed = other.load_aggregate("repair").await.unwrap();
    assert_eq!(refreshed.snapshot_sequence(), 1);
    assert_eq!(refreshed.aggregate().total, 3);
    reader.close().await;
}

async fn wait_for_stream_waiters(conn: &mut sqlx::PgConnection, expected: i64) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks waiter JOIN pg_locks holder
                   USING (locktype, database, classid, objid, objsubid)
                 WHERE holder.pid = pg_backend_pid() AND holder.locktype = 'advisory'
                   AND holder.granted AND NOT waiter.granted",
            )
            .fetch_one(&mut *conn)
            .await
            .unwrap();
            if waiting >= expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("writers should queue on the same stream lock");
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn guard_orders_mixed_writer_locks_before_event_insertion(pool: PgPool) {
    guarded_counter(&pool, "mixed").await;
    let mut barrier = pool.begin().await.unwrap();
    lock_snapshot_stream_in_transaction(&mut barrier, SnapCounter100::TYPE, "mixed")
        .await
        .unwrap();
    let snapshot = pg_snapshot_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    let plain = postgres_es::postgres_cqrs::<SnapCounter100>(pool.clone(), vec![], ());
    // Both writers load head 1. Queue the snapshot writer first so a plain writer
    // holding the unique key for sequence 2 would deadlock when the barrier opens.
    let first = tokio::spawn(async move {
        snapshot
            .execute("mixed", CounterCommand::IncrementMany { deltas: vec![2] })
            .await
    });
    wait_for_stream_waiters(&mut barrier, 1).await;
    let second = tokio::spawn(async move {
        plain
            .execute("mixed", CounterCommand::IncrementMany { deltas: vec![3] })
            .await
    });
    wait_for_stream_waiters(&mut barrier, 2).await;
    barrier.commit().await.unwrap();
    let results = (first.await.unwrap(), second.await.unwrap());
    assert!(
        matches!(
            results,
            (Ok(()), Err(AggregateError::AggregateConflict))
                | (Err(AggregateError::AggregateConflict), Ok(()))
        ),
        "expected a single optimistic conflict, got {results:?}"
    );
    assert_eq!(
        full_replay_oracle::<SnapCounter100>(&pool, "mixed").await.1,
        2
    );
    let captures: i64 =
        sqlx::query_scalar("SELECT count(*) FROM flow_log WHERE aggregate_id = 'mixed'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(captures, 2);
}
