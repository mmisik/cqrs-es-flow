//! `PgViewHandler`: a cqrs-es view written inside the subscription transaction (I15), and
//! read-your-writes through the real worker (I11, I16). The table is the postgres-es view table,
//! read back with stock `PostgresViewRepository`.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;
#[path = "views/generations.rs"]
mod generations;
#[path = "views/partitions.rs"]
mod partitions;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use common::{create_events_table, eventually, store};
use cqrs_es::event_sink::EventSink;
use cqrs_es::persist::GenericQuery;
use cqrs_es::persist::{PersistenceError, ViewContext, ViewRepository};
use cqrs_es::{Aggregate, CqrsFramework, EventEnvelope, View};
use cqrs_es_flow::consistency::{Consistency, Sources};
use cqrs_es_flow::query::{ProjectedView, QueryError, QueryHandle, QueryHandler, ReadQuery};
use cqrs_es_flow::store::{FlowStore, SubscriptionTx};
use cqrs_es_flow::{
    DomainEvent, FlowTx, Handle, LogPosition, RetryPolicy, TypedEventHandler, Worker, WorkerConfig,
};
use postgres_es::{PostgresViewRepository, postgres_cqrs};
use postgres_es_flow::{
    CaptureOptions, PgFlowStore, PgFlowStoreOptions, PgViewHandler, install_capture,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_util::sync::CancellationToken;

// ---- domain: a counter whose events a view tallies ---------------------------------------------

#[derive(Default, Serialize, Deserialize)]
struct Counter;

#[derive(Debug, Clone, PartialEq)]
enum CounterCmd {
    Add(i64),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum CounterEvent {
    Counted { n: i64 },
}

#[derive(Debug, thiserror::Error)]
#[error("counter error")]
struct CounterError;

impl Aggregate for Counter {
    const TYPE: &'static str = "Counter";
    type Command = CounterCmd;
    type Event = CounterEvent;
    type Error = CounterError;
    type Services = ();

    async fn handle(
        &mut self,
        CounterCmd::Add(n): CounterCmd,
        _: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), CounterError> {
        sink.write(CounterEvent::Counted { n }, self).await;
        Ok(())
    }

    fn apply(&mut self, _: CounterEvent) {}
}

/// The `n` of every event the view has seen, in order. `update` panics once on [`POISON`] when
/// [`PANIC_ONCE`] is armed.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct Tally {
    ns: Vec<i64>,
}

const POISON: i64 = 999;
static PANIC_ONCE: AtomicBool = AtomicBool::new(false);

impl View<Counter> for Tally {
    fn update(&mut self, event: &EventEnvelope<Counter>) {
        let CounterEvent::Counted { n } = event.payload;
        if n == POISON && PANIC_ONCE.swap(false, Ordering::SeqCst) {
            panic!("update fails once");
        }
        self.ns.push(n);
    }
}

impl ProjectedView<Counter> for Tally {
    const SUBSCRIPTION: &'static str = "tally";
}

type Repo = PostgresViewRepository<Tally, Counter>;
type Cqrs = CqrsFramework<
    Counter,
    cqrs_es::persist::PersistedEventStore<postgres_es::PostgresEventRepository, Counter>,
>;

/// postgres-es 0.5.0 `db/init.sql`, view table.
fn view_ddl(table: &str, payload: &str) -> String {
    format!(
        "CREATE TABLE {table} (
             view_id text NOT NULL,
             version bigint CHECK (version >= 0) NOT NULL,
             payload {payload} NOT NULL,
             PRIMARY KEY (view_id)
         )"
    )
}

// SQLx shares a parent pool across these fixtures. Leave connections available for tests
// that hold a transaction open while a second connection advances the projection.
static VIEW_FIXTURES: Semaphore = Semaphore::const_new(2);

async fn setup(pool: &PgPool, payload: &str) -> SemaphorePermit<'static> {
    let fixture = VIEW_FIXTURES.acquire().await.unwrap();
    create_events_table(pool).await;
    install_capture(pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    sqlx::query(&view_ddl("tally_view", payload))
        .execute(pool)
        .await
        .unwrap();
    fixture
}

fn cqrs(pool: &PgPool) -> Arc<Cqrs> {
    Arc::new(postgres_cqrs::<Counter>(pool.clone(), vec![], ()))
}

fn repo(pool: &PgPool) -> Repo {
    PostgresViewRepository::new("tally_view", pool.clone())
}

async fn add(cqrs: &Cqrs, id: &str, n: i64) {
    cqrs.execute(id, CounterCmd::Add(n)).await.unwrap();
}

async fn row(pool: &PgPool, id: &str) -> Option<(i64, serde_json::Value)> {
    sqlx::query_as("SELECT version, payload::jsonb FROM tally_view WHERE view_id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await
        .unwrap()
}

fn config() -> WorkerConfig {
    WorkerConfig::default()
        .with_poll_interval(Duration::from_millis(10))
        .with_subscription_retry(
            RetryPolicy::default()
                .with_max_attempts(5)
                .with_base(Duration::from_millis(1))
                .with_cap(Duration::from_millis(5))
                .with_jitter(0.0),
        )
}

fn worker(pool: &PgPool, handler: PgViewHandler<Counter, Tally>) -> Worker {
    Worker::builder(store(pool))
        .typed_event_handler::<Counter, _>(handler)
        .config(config())
        .build()
        .unwrap()
}

fn handler() -> PgViewHandler<Counter, Tally> {
    PgViewHandler::new("tally_view").unwrap()
}

/// One manual batch: the subscription transaction, with every event handed to `handler`.
/// Returns the transaction (not yet committed or rolled back) and the handler's results.
async fn run_batch(
    store: &PgFlowStore,
    handler: &PgViewHandler<Counter, Tally>,
) -> (
    Box<dyn SubscriptionTx>,
    Vec<Result<(), cqrs_es_flow::EventHandlerError>>,
) {
    let mut tx = store
        .begin_subscription(Tally::SUBSCRIPTION, Utc::now())
        .await
        .unwrap()
        .expect("the subscription is free");
    let batch = tx.read_batch(100).await.unwrap();
    let mut results = Vec::new();
    for log in &batch {
        let envelope = log.decode::<Counter>(&[]).unwrap();
        let mut flow_tx = FlowTx::new(&mut *tx);
        results.push(handler.handle(&mut flow_tx, &envelope, log).await);
    }
    // A failed handler call aborts the Postgres transaction: the worker rolls back then.
    if let (true, Some(last)) = (results.iter().all(Result::is_ok), batch.last()) {
        tx.advance(last.position).await.unwrap();
    }
    (tx, results)
}

/// Waits until the log rows committed so far are readable (below the xmin horizon).
async fn horizon(pool: &PgPool) {
    eventually("the log settles", Duration::from_secs(30), || async {
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM flow_log WHERE tx >= pg_snapshot_xmin(pg_current_snapshot()))",
        )
        .fetch_one(pool)
        .await
        .unwrap()
    })
    .await;
}

// ---- I15: exactly once, readable by postgres-es ------------------------------------------------

async fn exactly_once_and_readable(pool: PgPool, payload: &str) {
    let _fixture = setup(&pool, payload).await;
    let cqrs = cqrs(&pool);
    for (id, n) in [("a", 1), ("b", 10), ("a", 2), ("a", 3), ("b", 20)] {
        add(&cqrs, id, n).await;
    }
    let rt = worker(&pool, handler());
    eventually(
        "the view has caught up",
        Duration::from_secs(30),
        || async {
            rt.run_once().await.unwrap();
            row(&pool, "a").await.is_some_and(|(v, _)| v == 3)
                && row(&pool, "b").await.is_some_and(|(v, _)| v == 2)
        },
    )
    .await;
    rt.run_once().await.unwrap();

    let repo = Arc::new(repo(&pool));
    assert_eq!(repo.load("a").await.unwrap().unwrap().ns, [1, 2, 3]);
    assert_eq!(repo.load("b").await.unwrap().unwrap().ns, [10, 20]);
    // A stock GenericQuery reads the same table.
    let query = GenericQuery::<Repo, Tally, Counter>::new(Arc::clone(&repo));
    assert_eq!(query.load("a").await.unwrap().ns, [1, 2, 3]);
    // The version is postgres-es's (one per applied event), so its own writer carries on.
    let (mut view, ctx) = repo.load_with_context("a").await.unwrap().unwrap();
    assert_eq!(ctx.version, 3);
    view.ns.push(4);
    repo.update_view(view, ctx).await.unwrap();
    assert_eq!(row(&pool, "a").await.unwrap().0, 4);
}

// I15
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn every_event_is_applied_once_and_postgres_es_reads_the_row(pool: PgPool) {
    exactly_once_and_readable(pool, "json").await;
}

// I15: the payload column may be jsonb as well.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_jsonb_payload_column_works_too(pool: PgPool) {
    exactly_once_and_readable(pool, "jsonb").await;
}

// I15
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_rolled_back_batch_leaves_no_row_and_the_replay_applies_each_event_once(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let cqrs = cqrs(&pool);
    add(&cqrs, "a", 1).await;
    add(&cqrs, "a", 2).await;
    horizon(&pool).await;
    let store = store(&pool);
    let handler = handler();

    // The handler wrote the row for both events, then the process "crashed" before the commit.
    let (tx, results) = run_batch(&store, &handler).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    tx.rollback().await.unwrap();
    assert!(
        row(&pool, "a").await.is_none(),
        "an uncommitted write is visible"
    );
    let checkpoint = store.subscription(Tally::SUBSCRIPTION).await.unwrap();
    assert!(checkpoint.is_none_or(|c| c.position == LogPosition::START));

    // The batch is read again from the same checkpoint; this time it commits.
    let (tx, results) = run_batch(&store, &handler).await;
    assert!(results.iter().all(Result::is_ok));
    tx.commit().await.unwrap();
    assert_eq!(repo(&pool).load("a").await.unwrap().unwrap().ns, [1, 2]);
    assert_eq!(row(&pool, "a").await.unwrap().0, 2);
    let (tx, results) = run_batch(&store, &handler).await;
    assert!(results.is_empty());
    tx.rollback().await.unwrap();
    assert_eq!(row(&pool, "a").await.unwrap().0, 2);
}

// I15
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_failed_event_is_retried_and_neither_it_nor_its_predecessor_is_applied_twice(
    pool: PgPool,
) {
    let _fixture = setup(&pool, "json").await;
    let cqrs = cqrs(&pool);
    add(&cqrs, "a", 1).await; // e1
    add(&cqrs, "a", POISON).await; // e2: its first attempt panics in `update`
    add(&cqrs, "a", 3).await; // e3
    PANIC_ONCE.store(true, Ordering::SeqCst);
    let rt = worker(&pool, handler());
    eventually(
        "the view has all three events",
        Duration::from_secs(30),
        || async {
            rt.run_once().await.unwrap();
            row(&pool, "a").await.is_some_and(|(v, _)| v == 3)
        },
    )
    .await;
    assert!(
        !PANIC_ONCE.load(Ordering::SeqCst),
        "the failure was never injected"
    );
    assert_eq!(
        repo(&pool).load("a").await.unwrap().unwrap().ns,
        [1, POISON, 3]
    );
    rt.run_once().await.unwrap();
    assert_eq!(row(&pool, "a").await.unwrap().0, 3);
}

// ---- a second writer on the table --------------------------------------------------------------

/// A `ViewRepository` that behaves like postgres-es's for a new view, but leaves its transaction
/// open after the insert, so a test decides when the row becomes visible. It stands for a
/// second writer whose commit lands while the flow handler works: the one interleaving the
/// handler detects.
struct HeldRepo {
    pool: PgPool,
    held: Mutex<Option<sqlx::Transaction<'static, sqlx::Postgres>>>,
}

impl ViewRepository<Tally, Counter> for HeldRepo {
    async fn load(&self, _: &str) -> Result<Option<Tally>, PersistenceError> {
        Ok(None)
    }

    async fn load_with_context(
        &self,
        _: &str,
    ) -> Result<Option<(Tally, ViewContext)>, PersistenceError> {
        Ok(None)
    }

    async fn update_view(&self, view: Tally, ctx: ViewContext) -> Result<(), PersistenceError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| PersistenceError::UnknownError(Box::new(e)))?;
        sqlx::query("INSERT INTO tally_view (payload, version, view_id) VALUES ($1, $2, $3)")
            .bind(serde_json::to_value(&view)?)
            .bind(ctx.version + 1)
            .bind(&ctx.view_instance_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| PersistenceError::UnknownError(Box::new(e)))?;
        *self.held.lock().unwrap() = Some(tx);
        Ok(())
    }
}

// I15
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn an_interleaved_insert_by_another_writer_makes_the_handler_fail_and_leaves_its_row_alone(
    pool: PgPool,
) {
    let _fixture = setup(&pool, "json").await;
    let held = Arc::new(HeldRepo {
        pool: pool.clone(),
        held: Mutex::new(None),
    });
    // The application still has the view registered as a cqrs-es query: the mistake the docs warn about.
    let query = GenericQuery::<HeldRepo, Tally, Counter>::new(Arc::clone(&held));
    let framework = Arc::new(postgres_cqrs::<Counter>(
        pool.clone(),
        vec![Box::new(query)],
        (),
    ));
    add(&framework, "a", 7).await;
    assert!(
        held.held.lock().unwrap().is_some(),
        "the query did not write"
    );
    horizon(&pool).await;

    // The flow handler reads the row (not visible yet), applies the event and tries to insert.
    let store = store(&pool);
    let handler = handler();
    let batch = tokio::spawn(async move {
        let (tx, results) = run_batch(&store, &handler).await;
        (tx, results)
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !batch.is_finished(),
        "the insert should wait for the other writer"
    );
    // The query's transaction commits: its row is there, and the handler's insert collides.
    let pending = held.held.lock().unwrap().take().unwrap();
    pending.commit().await.unwrap();
    let (tx, results) = batch.await.unwrap();
    let err = results
        .into_iter()
        .next()
        .unwrap()
        .expect_err("the handler must fail");
    assert!(err.to_string().contains("another writer"), "{err}");
    tx.rollback().await.unwrap();
    let (version, payload) = row(&pool, "a").await.unwrap();
    assert_eq!(version, 1);
    assert_eq!(payload, serde_json::json!({ "ns": [7] }));
}

// Review round 3, P2: a `GenericQuery` registered from the start commits before flow can read
// the event. The handler used to load the updated row and apply the event again, nothing failed
// and the subscription looked healthy. The row ledger sees a row it never wrote: the event fails,
// the subscription parks, and the row is left as the query wrote it.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_generic_query_registered_from_the_start_parks_the_subscription(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let query = GenericQuery::<Repo, Tally, Counter>::new(Arc::new(repo(&pool)));
    let framework = postgres_cqrs::<Counter>(pool.clone(), vec![Box::new(query)], ());
    add(&framework, "a", 1).await;
    add(&framework, "a", 2).await;
    let rt = worker(&pool, handler());
    let store = store(&pool);
    eventually(
        "the subscription parks",
        Duration::from_secs(30),
        || async {
            rt.run_once().await.unwrap();
            store
                .subscription(Tally::SUBSCRIPTION)
                .await
                .unwrap()
                .is_some_and(|info| info.parked)
        },
    )
    .await;
    let info = store
        .subscription(Tally::SUBSCRIPTION)
        .await
        .unwrap()
        .unwrap();
    let error = info.last_error.unwrap_or_default();
    assert!(
        error.contains("another writer") && error.contains("tally_view"),
        "{error}"
    );
    assert_eq!(info.position, LogPosition::START, "nothing was applied");
    assert_eq!(
        repo(&pool).load("a").await.unwrap().unwrap().ns,
        [1, 2],
        "applied once"
    );
}

// An `UPDATE` of an existing row by another writer, committed while the handler waits on its
// `SELECT .. FOR UPDATE`: the select returns the other writer's row, whose version the ledger
// does not know, so the handler fails instead of applying the event on top of it.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn an_interleaved_update_by_another_writer_is_detected(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let cqrs = cqrs(&pool);
    add(&cqrs, "a", 1).await;
    horizon(&pool).await;
    let store = store(&pool);
    let (tx, results) = run_batch(&store, &handler()).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    tx.commit().await.unwrap();
    assert_eq!(row(&pool, "a").await.unwrap().0, 1);

    add(&cqrs, "a", 2).await;
    horizon(&pool).await;
    let mut other = pool.begin().await.unwrap();
    sqlx::query("UPDATE tally_view SET version = 2, payload = $1 WHERE view_id = 'a'")
        .bind(serde_json::json!({ "ns": [1, 200] }))
        .execute(&mut *other)
        .await
        .unwrap();
    let batch = tokio::spawn(async move {
        let handler = handler();
        run_batch(&store, &handler).await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !batch.is_finished(),
        "the select should wait for the row lock"
    );
    other.commit().await.unwrap();
    let (tx, results) = batch.await.unwrap();
    let err = results.into_iter().next().unwrap().expect_err("detected");
    assert!(err.to_string().contains("another writer"), "{err}");
    tx.rollback().await.unwrap();
    assert_eq!(
        row(&pool, "a").await.unwrap(),
        (2, serde_json::json!({ "ns": [1, 200] })),
        "left as the other writer wrote it"
    );
}

// A table that already holds rows (the old projection's, or a copy) is refused at the first
// event whose row exists; a fresh table is the way (next test). Deleting a row together with
// its ledger record (an erasure) is not a conflict: the row starts again.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_filled_table_is_refused_and_an_erased_row_starts_again(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    sqlx::query("INSERT INTO tally_view (view_id, version, payload) VALUES ('a', 1, $1)")
        .bind(serde_json::json!({ "ns": [1] }))
        .execute(&pool)
        .await
        .unwrap();
    let cqrs = cqrs(&pool);
    add(&cqrs, "a", 1).await;
    add(&cqrs, "b", 5).await;
    horizon(&pool).await;
    let store = store(&pool);
    let (tx, results) = run_batch(&store, &handler()).await;
    let err = results.into_iter().next().unwrap().expect_err("refused");
    assert!(err.to_string().contains("another writer"), "{err}");
    tx.rollback().await.unwrap();

    // Empty the table (no records exist yet), then the handler applies the events as the first.
    sqlx::query("DELETE FROM tally_view")
        .execute(&pool)
        .await
        .unwrap();
    let (tx, results) = run_batch(&store, &handler()).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    tx.commit().await.unwrap();
    add(&cqrs, "b", 6).await;
    horizon(&pool).await;
    // A row deleted without its record is someone else's doing.
    sqlx::query("DELETE FROM tally_view WHERE view_id = 'b'")
        .execute(&pool)
        .await
        .unwrap();
    let (tx, results) = run_batch(&store, &handler()).await;
    let err = results
        .into_iter()
        .next()
        .unwrap()
        .expect_err("deleted under it");
    assert!(err.to_string().contains("deleted"), "{err}");
    tx.rollback().await.unwrap();
    // An erasure deletes the record too: then the row starts again.
    sqlx::query("DELETE FROM flow_view_rows WHERE view_table = 'tally_view' AND view_id = 'b'")
        .execute(&pool)
        .await
        .unwrap();
    let (tx, results) = run_batch(&store, &handler()).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    tx.commit().await.unwrap();
    assert_eq!(
        row(&pool, "b").await.unwrap(),
        (1, serde_json::json!({ "ns": [6] }))
    );
}

/// Adopting a verified projection records its rows at their current version. The handler
/// can then resume from the checkpoint and apply each new event once.
/// The ledger does not see an edit of the payload alone that keeps the version (documented).
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn verified_rows_can_be_adopted_once(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let cqrs = cqrs(&pool);
    add(&cqrs, "a", 1).await;
    add(&cqrs, "b", 10).await;
    let store = store(&pool);
    horizon(&pool).await;
    let (tx, results) = run_batch(&store, &handler()).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    tx.commit().await.unwrap();
    // Simulate importing the projection alongside its checkpoint but without its ownership records.
    sqlx::query("DELETE FROM flow_view_rows")
        .execute(&pool)
        .await
        .unwrap();

    add(&cqrs, "a", 2).await;
    horizon(&pool).await;
    let (tx, results) = run_batch(&store, &handler()).await;
    let err = results
        .into_iter()
        .next()
        .unwrap()
        .expect_err("refused before adoption");
    assert!(err.to_string().contains("another writer"), "{err}");
    tx.rollback().await.unwrap();

    assert_eq!(handler().adopt_existing_rows(&pool).await.unwrap(), 2);
    assert_eq!(
        handler().adopt_existing_rows(&pool).await.unwrap(),
        0,
        "once"
    );
    let (tx, results) = run_batch(&store, &handler()).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    tx.commit().await.unwrap();
    assert_eq!(
        row(&pool, "a").await.unwrap(),
        (2, serde_json::json!({ "ns": [1, 2] }))
    );

    // Not detected: a payload edit that keeps the version.
    sqlx::query("UPDATE tally_view SET payload = $1 WHERE view_id = 'b'")
        .bind(serde_json::json!({ "ns": [10, 99] }))
        .execute(&pool)
        .await
        .unwrap();
    add(&cqrs, "b", 20).await;
    horizon(&pool).await;
    let (tx, results) = run_batch(&store, &handler()).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    tx.commit().await.unwrap();
    assert_eq!(
        row(&pool, "b").await.unwrap().1,
        serde_json::json!({ "ns": [10, 99, 20] })
    );
}

/// The README procedure, "Switching a view to a new writer": the old `GenericQuery` keeps
/// serving `tally_view`; the new projection is built by flow in a fresh table under its own
/// subscription; once it has caught up with the head, the two tables agree row for row, and the
/// readers switch. No event is applied twice in either table.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn switching_to_a_new_writer_builds_a_fresh_table_compares_then_switches(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    sqlx::query(&view_ddl("tally_view_v2", "jsonb"))
        .execute(&pool)
        .await
        .unwrap();
    let old = GenericQuery::<Repo, Tally, Counter>::new(Arc::new(repo(&pool)));
    let framework = postgres_cqrs::<Counter>(pool.clone(), vec![Box::new(old)], ());
    for (id, n) in [("a", 1), ("b", 10), ("a", 2)] {
        add(&framework, id, n).await;
    }
    // 1. The new projection, in a fresh table, while the old writer keeps running.
    let rt = worker(&pool, PgViewHandler::new("tally_view_v2").unwrap());
    let store = Arc::new(store(&pool));
    horizon(&pool).await;
    // An older transaction is still open (it holds an xid) when the last event commits: that
    // event is committed but not yet readable. Review round 4: the readable head left it out,
    // and a wait for it declared the new table caught up without it.
    let mut older = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *older)
        .await
        .unwrap();
    add(&framework, "b", 20).await;
    // 2. Wait for the committed head: it covers the hidden event too.
    let head = store.committed_head().await.unwrap().expect("events");
    let last: (String, i64) = sqlx::query_as(
        "SELECT tx::text, position FROM flow_log WHERE aggregate_id = 'b' AND sequence = 2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        head,
        LogPosition::new(last.0.parse().unwrap(), last.1),
        "the hidden event"
    );
    let consistency = Consistency::new(store.clone()).with_timeout(Duration::from_secs(30));
    let sources = Sources::new().view::<Counter, Tally>();
    let token = cqrs_es_flow::ConsistencyToken::new(head);
    let catch_up = || async {
        for _ in 0..3000 {
            rt.run_once().await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    // While the older transaction is open, the event is not readable: the wait cannot pass.
    let short = Consistency::new(store.clone()).with_timeout(Duration::from_millis(300));
    let early = short.wait(&sources, token);
    tokio::select! {
        waited = early => assert!(waited.is_err(), "passed with the event hidden"),
        () = catch_up() => panic!("unreachable"),
    }
    older.rollback().await.unwrap();
    let waiting = consistency.wait(&sources, token);
    tokio::select! {
        waited = waiting => waited.unwrap(),
        () = catch_up() => panic!("did not catch up"),
    }
    // 3. Compare: rows at the same version must hold the same view; none may be missing.
    let differ: Vec<String> = sqlx::query_scalar(
        "SELECT coalesce(o.view_id, n.view_id)
           FROM tally_view o FULL JOIN tally_view_v2 n USING (view_id)
          WHERE o.view_id IS NULL OR n.view_id IS NULL
             OR (o.version = n.version AND o.payload::jsonb IS DISTINCT FROM n.payload::jsonb)",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(differ.is_empty(), "{differ:?}");
    // 4. Switch the readers; the old query and table can go.
    let readers = PostgresViewRepository::<Tally, Counter>::new("tally_view_v2", pool.clone());
    assert_eq!(readers.load("a").await.unwrap().unwrap().ns, [1, 2]);
    assert_eq!(readers.load("b").await.unwrap().unwrap().ns, [10, 20]);
    assert_eq!(repo(&pool).load("b").await.unwrap().unwrap().ns, [10, 20]);
}

// The handler needs the Postgres transaction; on another store it fails the event.
#[tokio::test]
async fn on_a_store_that_is_not_postgres_the_handler_fails_the_event() {
    let mem = cqrs_es_flow::MemFlowStore::new();
    let mut tx = mem
        .begin_subscription(Tally::SUBSCRIPTION, Utc::now())
        .await
        .unwrap()
        .expect("the subscription is free");
    let log = cqrs_es_flow::log::LogEvent::new(
        LogPosition::new(1, 1),
        Counter::TYPE,
        "a",
        1,
        "Counted",
        serde_json::json!({ "Counted": { "n": 1 } }),
        Utc::now(),
    );
    let envelope = log.decode::<Counter>(&[]).unwrap();
    let err = handler()
        .handle(&mut FlowTx::new(&mut *tx), &envelope, &log)
        .await
        .expect_err("not a Postgres transaction");
    assert!(
        err.to_string().contains("needs the Postgres store"),
        "{err}"
    );
    tx.rollback().await.unwrap();
}

// ---- table names -------------------------------------------------------------------------------

#[test]
fn table_names_must_be_plain_identifiers() {
    for bad in [
        "a;drop",
        "\"x\"",
        "a.b.c",
        "",
        "a b",
        "t; DROP TABLE x",
        "a-b",
        ".t",
        "t.",
    ] {
        assert!(
            PgViewHandler::<Counter, Tally>::new(bad).is_err(),
            "{bad:?} accepted"
        );
    }
    for good in ["tally_view", "app.tally_view", "_t1", "Mixed_Case"] {
        assert!(
            PgViewHandler::<Counter, Tally>::new(good).is_ok(),
            "{good:?} refused"
        );
    }
}

// ---- read-your-writes through the real worker --------------------------------------------------

struct GetTally(String);

impl ReadQuery for GetTally {
    type Output = Option<Tally>;
    type Error = PersistenceError;
}

struct TallyReader(Repo);

impl QueryHandler<GetTally> for TallyReader {
    async fn handle(&self, q: GetTally) -> Result<Option<Tally>, PersistenceError> {
        self.0.load(&q.0).await
    }
    fn sources(&self) -> Sources {
        Sources::new().view::<Counter, Tally>()
    }
}

// I11, I16
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn ask_after_returns_the_fresh_view_while_the_worker_runs(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let flow_store = PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_peek_interval(Duration::from_millis(5)),
    );
    let rt = Worker::builder(flow_store.clone())
        .typed_event_handler::<Counter, _>(handler())
        .config(config())
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let running = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { rt.run(shutdown).await }
    });

    let reads = QueryHandle::new(TallyReader(repo(&pool))).with_consistency(
        Consistency::new(Arc::new(flow_store)).with_timeout(Duration::from_secs(30)),
    );
    let counters = Handle::new(cqrs(&pool));
    for n in 1..=5 {
        let sent = counters.send_to("c", CounterCmd::Add(n)).await.unwrap();
        let tally = reads
            .ask_after(GetTally("c".into()), &sent)
            .await
            .unwrap()
            .expect("the view row");
        assert_eq!(
            tally.ns,
            (1..=n).collect::<Vec<_>>(),
            "stale read after {n}"
        );
    }

    // I16: with the worker gone, the wait fails and no (stale) answer is given.
    shutdown.cancel();
    running.await.unwrap().unwrap();
    let sent = counters.send_to("c", CounterCmd::Add(6)).await.unwrap();
    let short = QueryHandle::new(TallyReader(repo(&pool))).with_consistency(
        Consistency::new(Arc::new(store(&pool))).with_timeout(Duration::from_millis(300)),
    );
    let err = short
        .ask_after(GetTally("c".into()), &sent)
        .await
        .unwrap_err();
    assert!(matches!(err, QueryError::Wait(_)), "{err}");
    assert_eq!(
        short
            .ask(GetTally("c".into()))
            .await
            .unwrap()
            .unwrap()
            .ns
            .len(),
        5
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn registered_single_partition_restarts_at_ordered_checkpoint(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let commands = cqrs(&pool);
    for (id, n) in [("a", 1), ("b", 10), ("a", 2)] {
        add(&commands, id, n).await;
    }
    common::append(&pool, "Other", "a", 1, None).await.unwrap();
    horizon(&pool).await;
    let registered = handler().register_partitions(&pool, 1, 7).await.unwrap();
    worker(&pool, registered).run_once().await.unwrap();
    assert_eq!(repo(&pool).load("a").await.unwrap().unwrap().ns, [1, 2]);
    assert!(
        store(&pool)
            .begin_subscription("tally", Utc::now())
            .await
            .is_err()
    );
    assert!(handler().register_partitions(&pool, 4, 7).await.is_err());
    assert!(handler().register_partitions(&pool, 1, 8).await.is_err());
    assert!(
        PgViewHandler::<Counter, Tally>::new("other")
            .unwrap()
            .register_partitions(&pool, 1, 7)
            .await
            .is_err()
    );
    add(&commands, "a", 3).await;
    horizon(&pool).await;
    let restarted = handler().register_partitions(&pool, 1, 7).await.unwrap();
    worker(&pool, restarted).run_once().await.unwrap();
    assert_eq!(repo(&pool).load("a").await.unwrap().unwrap().ns, [1, 2, 3]);
    assert_eq!(repo(&pool).load("b").await.unwrap().unwrap().ns, [10]);
    assert_eq!(row(&pool, "a").await.unwrap().0, 3);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn racing_projection_definitions_cannot_both_register(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    for (count, generation) in [(0, 1), (1025, 1), (3, 0)] {
        assert!(
            handler()
                .register_partitions(&pool, count, generation)
                .await
                .is_err()
        );
    }
    let (a, b) = tokio::join!(
        handler().register_partitions(&pool, 3, 1),
        handler().register_partitions(&pool, 4, 1)
    );
    assert_ne!(
        a.is_ok(),
        b.is_ok(),
        "{:?} {:?}",
        a.as_ref().err(),
        b.as_ref().err()
    );
    let h = a.or(b).unwrap();
    let routing = h.projection_routing().unwrap();
    assert!(
        store(&pool)
            .begin_projection("tally", Utc::now(), routing)
            .await
            .is_err()
    );
    assert!(
        store(&pool)
            .begin_subscription("tally", Utc::now())
            .await
            .is_err()
    );
    handler()
        .register_partitions(&pool, routing.count, 1)
        .await
        .unwrap();
    assert!(
        Worker::builder(store(&pool))
            .typed_event_handler::<Counter, _>(h)
            .build()
            .is_ok()
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn ordered_checkpoint_cannot_be_reconfigured(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    worker(&pool, handler()).run_once().await.unwrap();
    assert!(handler().register_partitions(&pool, 1, 1).await.is_err());
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn registered_projection_refuses_shared_row_updates(pool: PgPool) {
    #[derive(Debug, Default, Serialize, Deserialize)]
    struct Shared;
    impl View<Counter> for Shared {
        fn update(&mut self, _: &EventEnvelope<Counter>) {
            panic!("ownership must be checked first");
        }
    }
    impl ProjectedView<Counter> for Shared {
        const SUBSCRIPTION: &'static str = "shared";
        fn view_id(_: &EventEnvelope<Counter>) -> Option<String> {
            Some("all".into())
        }
    }
    let _fixture = setup(&pool, "json").await;
    let handler = PgViewHandler::<Counter, Shared>::new("tally_view")
        .unwrap()
        .register_partitions(&pool, 1, 1)
        .await
        .unwrap();
    let rt = Worker::builder(store(&pool))
        .typed_event_handler::<Counter, _>(handler)
        .config(config().with_subscription_retry(RetryPolicy::default().with_max_attempts(1)))
        .build()
        .unwrap();
    add(&cqrs(&pool), "a", 1).await;
    horizon(&pool).await;
    rt.run_once().await.unwrap();
    assert!(row(&pool, "all").await.is_none());
    let (pos, err): (i64, String) = sqlx::query_as(
        "SELECT position,last_error FROM flow_checkpoints WHERE name='shared' AND parked",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pos, 0);
    assert!(err.contains("aggregate ID"), "{err}");
}
