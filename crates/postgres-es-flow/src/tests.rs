//! Postgres-specific store tests. They drive `PgFlowStore` through the `FlowStore` SPI and the
//! crate's `writes` functions inside their own transactions, so they need neither subscriptions
//! nor the capture trigger.
//!
//! The scenarios every backend must satisfy (spawning, claiming, leases, waits, the event
//! boundary, deadlines, operators, history) live in the shared conformance suite
//! (`cqrs_es_flow::conformance`, wired up in `tests/conformance.rs`). What stays here is
//! specific to this schema and to Postgres: the xmin horizon, stale wait rows, concurrent
//! claimers, query plans and the database clock.
//!
//! Run with `DATABASE_URL=postgres://… cargo test -p postgres-es-flow`; every test gets its own
//! database (`sqlx::test`).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es_flow::deadline::RawDeadlineKey;
use cqrs_es_flow::store::{Claim, DueItem, FlowStore, NextRun, StepRecord, WorkflowStatus};
use cqrs_es_flow::tx::{ScheduleDeadline, SpawnWorkflow};
use cqrs_es_flow::workflow::{AwaitSpec, Wake};
use cqrs_es_flow::{Clock, ManualClock};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::{PgFlowStore, PgFlowStoreOptions, writes};

const LEASE: Duration = Duration::from_secs(60);

fn store(pool: &PgPool) -> PgFlowStore {
    PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_use_worker_clock(true),
    )
}

fn t0() -> DateTime<Utc> {
    ManualClock::default().now()
}

fn secs(n: i64) -> chrono::Duration {
    chrono::Duration::seconds(n)
}

fn req(id: Uuid, run_at: DateTime<Utc>) -> SpawnWorkflow {
    SpawnWorkflow::new("probe", id, "Probe", json!({ "label": "x" }), run_at)
        .with_correlation_id(Some("corr".into()))
}

async fn spawn(pool: &PgPool, id: Uuid, run_at: DateTime<Utc>) -> bool {
    let mut tx = pool.begin().await.unwrap();
    let new = writes::spawn_workflow(&mut tx, req(id, run_at), t0())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    new
}

fn key(owner: &str) -> RawDeadlineKey {
    RawDeadlineKey {
        kind: "offer_expiry".into(),
        owner_type: "Order".into(),
        owner_id: owner.into(),
        slot: String::new(),
    }
}

async fn schedule(pool: &PgPool, owner: &str, due_at: DateTime<Utc>, note: &str) -> (Uuid, u64) {
    let mut tx = pool.begin().await.unwrap();
    let d = writes::schedule_deadline(
        &mut tx,
        ScheduleDeadline::new(key(owner), due_at, json!({ "note": note })),
        t0(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    (d.id, d.generation)
}

async fn claim_workflow(store: &PgFlowStore, now: DateTime<Utc>) -> (Claim, Wake, WorkflowStatus) {
    let mut items = store
        .claim_due(now, 10, LEASE, &cqrs_es_flow::store::DueRoutes::any())
        .await
        .unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
    match items.remove(0) {
        DueItem::Workflow {
            claim,
            wake,
            record,
            ..
        } => (claim, wake, record.meta.status),
        other => panic!("expected a saga: {other:?}"),
    }
}

fn wait_on(agg: &str, id: &str, types: &[&str]) -> AwaitSpec {
    AwaitSpec::new(agg, id).events(types.iter().copied())
}

/// Inserts a log row straight into `flow_log` (what the capture trigger does).
async fn log_event(pool: &PgPool, agg: &str, id: &str, seq: i64, event_type: &str) {
    sqlx::query(
        "INSERT INTO flow_log (aggregate_type, aggregate_id, sequence, event_type, event_version,
                               payload, metadata)
         VALUES ($1, $2, $3, $4, '1.0', '{}', '{}')",
    )
    .bind(agg)
    .bind(id)
    .bind(seq)
    .bind(event_type)
    .execute(pool)
    .await
    .unwrap();
}

/// Sets the wait matcher's checkpoint to the current log head.
async fn matcher_catches_up(pool: &PgPool) {
    sqlx::query(
        "INSERT INTO flow_checkpoints (name, tx, position)
         SELECT 'flow.waits', l.tx, l.position FROM flow_log l ORDER BY l.tx DESC, l.position DESC LIMIT 1
         ON CONFLICT (name) DO UPDATE SET tx = EXCLUDED.tx, position = EXCLUDED.position",
    )
    .execute(pool)
    .await
    .unwrap();
}

fn advanced(step: &str, next: NextRun) -> StepRecord {
    StepRecord::advanced(step, json!({ "label": step }), false, next)
}

async fn armed(
    pool: &PgPool,
    store: &PgFlowStore,
    on: AwaitSpec,
    until: Option<DateTime<Utc>>,
) -> Uuid {
    let id = Uuid::new_v4();
    spawn(pool, id, t0()).await;
    let (c, _, _) = claim_workflow(store, t0()).await;
    store
        .finish_step(c, advanced("Wait", NextRun::wait(on, until)), t0())
        .await
        .unwrap();
    id
}

/// The log event of `(agg, id, seq)`, as the matcher subscription would read it.
async fn logged_event(pool: &PgPool, agg: &str, id: &str, seq: i64) -> cqrs_es_flow::log::LogEvent {
    let row = sqlx::query(
        "SELECT aggregate_type, aggregate_id, sequence, event_type, event_version, payload,
                metadata, occurred_at, position, tx::text AS tx
           FROM flow_log WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3",
    )
    .bind(agg)
    .bind(id)
    .bind(seq)
    .fetch_one(pool)
    .await
    .unwrap();
    cqrs_es_flow::log::LogEvent::new(
        cqrs_es_flow::log::LogPosition::new(
            row.get::<String, _>("tx").parse().unwrap(),
            row.get("position"),
        ),
        row.get::<String, _>("aggregate_type"),
        row.get::<String, _>("aggregate_id"),
        u64::try_from(row.get::<i64, _>("sequence")).unwrap(),
        row.get::<String, _>("event_type"),
        row.get("payload"),
        row.get("occurred_at"),
    )
    .with_event_version(row.get::<String, _>("event_version"))
    .with_metadata(row.get("metadata"))
}

/// The live matcher handling one event.
async fn live_match(pool: &PgPool, event: &cqrs_es_flow::log::LogEvent, now: DateTime<Utc>) -> u64 {
    let mut tx = pool.begin().await.unwrap();
    let n = writes::wake_waits(&mut tx, event, now).await.unwrap();
    tx.commit().await.unwrap();
    n
}

fn wait_pay_1() -> NextRun {
    NextRun::wait(
        wait_on("Payment", "pay-1", &["Captured"]),
        Some(t0() + secs(3600)),
    )
}

/// Deterministic version of the "committed before the claim but above the xmin horizon" hazard:
/// another connection holds an open transaction with an xid while the old event commits, so the
/// event is not below the horizon when the step is claimed. It committed before the claim, so it
/// is visible in the claim snapshot and must not count as "after" the boundary.
#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn an_event_committed_before_the_claim_but_above_the_horizon_is_before_the_boundary(
    pool: PgPool,
) {
    let store = store(&pool);
    let mut holder = pool.acquire().await.unwrap();
    sqlx::query("BEGIN").execute(&mut *holder).await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *holder)
        .await
        .unwrap();

    log_event(&pool, "Payment", "pay-1", 1, "Captured").await;
    let hidden: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM flow_log l WHERE l.tx >= pg_snapshot_xmin(pg_current_snapshot()))",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        hidden,
        "the old event is above the horizon while the holder is open"
    );

    let id = Uuid::new_v4();
    spawn(&pool, id, t0()).await;
    let (c, _, _) = claim_workflow(&store, t0()).await;
    matcher_catches_up(&pool).await;
    store
        .finish_step(c, advanced("Wait", wait_pay_1()), t0() + secs(1))
        .await
        .unwrap();
    assert_eq!(
        store.instance(id).await.unwrap().unwrap().meta.status,
        WorkflowStatus::Waiting,
        "the catch-up scan ignores the event committed before the claim"
    );
    let old = logged_event(&pool, "Payment", "pay-1", 1).await;
    assert_eq!(live_match(&pool, &old, t0() + secs(2)).await, 0);

    // An event committed after the claim does wake it, while the holder is still open.
    log_event(&pool, "Payment", "pay-1", 2, "Captured").await;
    let new = logged_event(&pool, "Payment", "pay-1", 2).await;
    assert_eq!(live_match(&pool, &new, t0() + secs(3)).await, 1);
    sqlx::query("ROLLBACK").execute(&mut *holder).await.unwrap();
}

#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn a_wake_is_fenced_by_the_arming_transition(pool: PgPool) {
    let store = store(&pool);
    let id = armed(&pool, &store, wait_on("Payment", "pay-1", &[]), None).await;
    // The operator moves the instance on; a stale wait row must not wake it.
    sqlx::query("INSERT INTO flow_waits (instance_id, aggregate_type, aggregate_id, transition) VALUES ($1, 'Payment', 'pay-9', 0) ON CONFLICT (instance_id) DO UPDATE SET aggregate_id = 'pay-9', transition = 0")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let event = cqrs_es_flow::log::LogEvent::new(
        cqrs_es_flow::log::LogPosition::new(1, 1),
        "Payment",
        "pay-9",
        1,
        "Captured",
        json!({}),
        t0(),
    );
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        writes::wake_waits(&mut tx, &event, t0()).await.unwrap(),
        0,
        "transition 0 does not match the instance's transition 1"
    );
    tx.commit().await.unwrap();
    assert_eq!(
        store.instance(id).await.unwrap().unwrap().meta.status,
        WorkflowStatus::Waiting
    );
}

/// A hint row left behind by an earlier transition (the conformance checks cannot make one: the
/// store drops hints as the instance moves on) is fenced by `transitions`, like a wait.
#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn a_hint_is_fenced_by_the_arming_transition(pool: PgPool) {
    let store = store(&pool);
    let id = Uuid::new_v4();
    spawn(&pool, id, t0()).await;
    let (c, _, _) = claim_workflow(&store, t0()).await;
    store
        .finish_step(
            c,
            advanced(
                "Poll",
                NextRun::at_hinted(t0() + secs(3600), Some(wait_on("Payment", "pay-1", &[]))),
            ),
            t0(),
        )
        .await
        .unwrap();
    let (kind, transition): (String, i64) =
        sqlx::query_as("SELECT kind, transition FROM flow_waits WHERE instance_id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!((kind.as_str(), transition), ("hint", 1));

    // The row claims to come from transition 0; the instance is at transition 1.
    sqlx::query("UPDATE flow_waits SET transition = 0 WHERE instance_id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    log_event(&pool, "Payment", "pay-1", 1, "Captured").await;
    let event = logged_event(&pool, "Payment", "pay-1", 1).await;
    assert_eq!(live_match(&pool, &event, t0() + secs(2)).await, 0);
    let m = store.instance(id).await.unwrap().unwrap().meta;
    assert_eq!(m.run_at, Some(t0() + secs(3600)), "not nudged");

    // The right transition is nudged; the row is spent and a nudge writes no history.
    sqlx::query("UPDATE flow_waits SET transition = 1 WHERE instance_id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(live_match(&pool, &event, t0() + secs(2)).await, 1);
    let m = store.instance(id).await.unwrap().unwrap().meta;
    assert_eq!(m.run_at, Some(t0() + secs(2)));
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_waits WHERE instance_id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
    let history = store.history(id, 10).await.unwrap();
    assert!(history.iter().all(|h| h.kind != "step.woken"));
}

// ---- concurrency and plans ---------------------------------------------------------------

#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn concurrent_claimers_never_take_the_same_item(pool: PgPool) {
    let store = store(&pool);
    let mut expected = HashSet::new();
    for i in 0..120 {
        let id = Uuid::new_v4();
        expected.insert(id);
        if i % 4 == 0 {
            spawn(&pool, Uuid::new_v4(), t0()).await; // a few more workflows
        }
        spawn(&pool, id, t0()).await;
    }
    let (d1, _) = schedule(&pool, "a", t0(), "x").await;
    let (d2, _) = schedule(&pool, "b", t0(), "x").await;
    let total = 120 + 30 + 2;
    let _ = (d1, d2, expected);

    let mut tasks = Vec::new();
    for _ in 0..6 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            let mut mine = Vec::new();
            loop {
                let items = store
                    .claim_due(t0(), 7, LEASE, &cqrs_es_flow::store::DueRoutes::any())
                    .await
                    .unwrap();
                if items.is_empty() {
                    break;
                }
                for i in items {
                    match i {
                        DueItem::Workflow { claim, .. } | DueItem::Deadline { claim, .. } => {
                            mine.push(claim.id);
                        }
                        other => panic!("unexpected {other:?}"),
                    }
                }
            }
            mine
        }));
    }
    let mut all = Vec::new();
    for t in tasks {
        all.extend(t.await.unwrap());
    }
    let unique: HashSet<_> = all.iter().copied().collect();
    assert_eq!(all.len(), unique.len(), "an item was claimed twice");
    assert_eq!(all.len(), total, "every due item was claimed once");
}

#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn claim_due_uses_the_partial_indexes_under_a_generic_plan(pool: PgPool) {
    // A big queue of finished work with a handful of due rows: the claim must not scan it.
    sqlx::query(
        "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status, run_at)
         SELECT gen_random_uuid(), 'probe', 'Probe', '{}', 'Probe', '{}',
                CASE WHEN g % 1000 = 0 THEN 'ready' ELSE 'completed' END,
                CASE WHEN g % 1000 = 0 THEN now() - interval '1 hour' END
           FROM generate_series(1, 30000) g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO flow_deadlines (id, kind, owner_type, owner_id, due_at, run_at, payload, status)
         SELECT gen_random_uuid(), 'k', 'T', g::text, now(), now(), '{}',
                CASE WHEN g % 1000 = 0 THEN 'scheduled' ELSE 'delivered' END
           FROM generate_series(1, 30000) g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE").execute(&pool).await.unwrap();

    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query(&format!(
        "PREPARE claim_choose(timestamptz, bigint, text[], text[]) AS {}",
        crate::queue::CHOOSE_SQL
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    // Both route shapes: any (NULL) and a list of names, as a worker passes it.
    for routes in ["NULL, NULL", "ARRAY['probe'], ARRAY['k']"] {
        let mut plan = String::new();
        for _ in 0..7 {
            // The first five executions are custom plans even when forced; run past that.
            let rows = sqlx::query(&format!(
                "EXPLAIN (COSTS OFF) EXECUTE claim_choose(now(), 10, {routes})"
            ))
            .fetch_all(&mut *conn)
            .await
            .unwrap();
            plan = rows
                .iter()
                .map(|r| r.get::<String, _>(0))
                .collect::<Vec<_>>()
                .join("\n");
        }
        for idx in [
            "flow_sagas_due",
            "flow_sagas_lease",
            "flow_deadlines_due",
            "flow_deadlines_lease",
        ] {
            assert!(plan.contains(idx), "{idx} not used ({routes}):\n{plan}");
        }
        assert!(!plan.contains("Seq Scan"), "{routes}: {plan}");
    }
}

#[sqlx::test(migrator = "crate::MIGRATOR")]
async fn the_database_clock_is_used_unless_the_worker_clock_is_requested(pool: PgPool) {
    let store = PgFlowStore::new(pool.clone());
    let id = Uuid::new_v4();
    // Due 'now' by the database's clock, but far in the worker's past: the worker `now`
    // passed to claim_due is ignored.
    let mut tx = pool.begin().await.unwrap();
    writes::spawn_workflow(
        &mut tx,
        req(id, Utc::now() + chrono::Duration::seconds(3600)),
        Utc::now(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert!(
        store
            .claim_due(
                Utc::now() + chrono::Duration::days(1),
                10,
                LEASE,
                &cqrs_es_flow::store::DueRoutes::any()
            )
            .await
            .unwrap()
            .is_empty(),
        "an hour away by the database clock"
    );
    sqlx::query("UPDATE flow_sagas SET run_at = clock_timestamp() - interval '1 second'")
        .execute(&pool)
        .await
        .unwrap();
    let items = store
        .claim_due(t0(), 10, LEASE, &cqrs_es_flow::store::DueRoutes::any())
        .await
        .unwrap();
    assert_eq!(
        items.len(),
        1,
        "due by the database clock whatever `now` says"
    );
    let DueItem::Workflow { claim, .. } = &items[0] else {
        panic!()
    };
    store
        .finish_step(*claim, advanced("Two", NextRun::Now), t0())
        .await
        .unwrap();
    let m = store.instance(id).await.unwrap().unwrap().meta;
    let run_at = m.run_at.unwrap();
    assert!(
        (Utc::now() - run_at).num_seconds().abs() < 30,
        "Next::go stamps database time, not the runtime's: {run_at}"
    );
    let _: Value = json!(null);
}
