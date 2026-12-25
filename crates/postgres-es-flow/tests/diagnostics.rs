//! Design 0004, 6.3. Observe actual facade series while each fault is still present.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]
mod common;
mod flowfix;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use common::*;
use cqrs_es_flow::log::{Filter, LogEvent, LogPosition};
use cqrs_es_flow::worker::metric;
use cqrs_es_flow::{Clock, EventHandler, EventHandlerError, FlowTx, Worker};
use metrics::{
    Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};
use postgres_es_flow::PgFlowStore;
use sqlx::PgPool;
use tokio::sync::Notify;

// SQLx drives each test on its own thread. No global recorder or shared labels across tests.
#[derive(Default)]
struct Reading(Mutex<f64>);
impl metrics::CounterFn for Reading {
    fn increment(&self, value: u64) {
        *self.0.lock().unwrap() += value as f64;
    }
    fn absolute(&self, value: u64) {
        let mut current = self.0.lock().unwrap();
        *current = current.max(value as f64);
    }
}
impl HistogramFn for Reading {
    fn record(&self, value: f64) {
        let mut max = self.0.lock().unwrap();
        *max = max.max(value);
    }
}
impl metrics::GaugeFn for Reading {
    fn increment(&self, v: f64) {
        *self.0.lock().unwrap() += v;
    }
    fn decrement(&self, v: f64) {
        *self.0.lock().unwrap() -= v;
    }
    fn set(&self, v: f64) {
        *self.0.lock().unwrap() = v;
    }
}
#[derive(Default)]
struct Signals(Mutex<HashMap<Key, Arc<Reading>>>);
impl Signals {
    fn register(&self, key: &Key) -> Arc<Reading> {
        self.0
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone()
    }
    fn value(&self, name: &'static str, labels: &[(&'static str, &'static str)]) -> f64 {
        let key = Key::from_parts(name, labels);
        let map = self.0.lock().unwrap();
        *map.get(&key)
            .unwrap_or_else(|| panic!("missing {key:?}"))
            .0
            .lock()
            .unwrap()
    }
    fn keys(&self) -> HashSet<Key> {
        self.0.lock().unwrap().keys().cloned().collect()
    }
}
impl Recorder for Signals {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, k: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(self.register(k))
    }
    fn register_gauge(&self, k: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(self.register(k))
    }
    fn register_histogram(&self, k: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(self.register(k))
    }
}

const SUB: &[(&str, &str)] = &[("subscription", "sink")];
fn consumer(store: &PgFlowStore) -> Worker {
    Worker::builder(store.clone())
        .event_handler(SinkEventHandler::<Sink>::new("test"))
        .build()
        .unwrap()
}
async fn caught_up(store: &PgFlowStore, worker: &Worker, n: i64) {
    eventually("sink drained", Duration::from_secs(30), || async {
        worker.run_once().await.unwrap();
        sink_count(store.pool(), "sink").await == n
    })
    .await;
    DeliveryReport::load(store.pool(), "sink")
        .await
        .assert_exactly_once_in_order(n);
    let p = store
        .sample_worker_metrics("sink", Utc::now())
        .await
        .unwrap();
    assert_eq!(p.captured, p.readable);
    assert_eq!(Some(p.captured), p.handled);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn older_xid_hides_a_committed_capture(pool: PgPool) {
    setup(&pool).await;
    let store = store(&pool);
    let worker = consumer(&store);
    let signals = Signals::default();
    let _local = metrics::set_default_local_recorder(&signals);
    let mut older = pool.begin().await.unwrap();
    // Assign the older xid before inserting in reverse position order.
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *older)
        .await
        .unwrap();
    append(&pool, "Type", "second", 1, None).await.unwrap();
    insert_event(&mut older, "Type", "first", 1).await.unwrap();
    let p = store
        .sample_worker_metrics("sink", Utc::now())
        .await
        .unwrap();
    assert_eq!(p.handled, None);
    assert_eq!(p.readable, LogPosition::START);
    assert!(p.captured > p.readable);
    for (stage, head) in [
        ("captured", p.captured),
        ("readable", p.readable),
        ("handled", LogPosition::START),
    ] {
        let labels = &[("stage", stage), ("subscription", "sink")];
        assert_eq!(signals.value("flow_log_tx", labels), head.tx as f64);
        assert_eq!(
            signals.value("flow_log_position", labels),
            head.position as f64
        );
    }
    assert_eq!(signals.value("flow_horizon_blocked", &[]), 1.);
    assert_eq!(signals.value("flow_subscription_behind", SUB), 0.);
    assert_eq!(worker.run_once().await.unwrap().events_handled, 0);
    older.commit().await.unwrap();
    caught_up(&store, &worker, 2).await;
    assert_eq!(signals.value("flow_horizon_blocked", &[]), 0.);
    let ids: Vec<String> = sqlx::query_scalar("SELECT aggregate_id FROM sink ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(ids, ["first", "second"]);
}

struct Slow {
    entered: Arc<Notify>,
    resume: Arc<Notify>,
    sink: SinkEventHandler<Sink>,
}
impl EventHandler for Slow {
    const NAME: &'static str = "sink";
    fn filter(&self) -> Filter {
        Filter::all()
    }
    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        if event.sequence == 1 {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        self.sink.handle(tx, event).await
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn active_handler_holds_the_checkpoint(pool: PgPool) {
    setup(&pool).await;
    let store = store(&pool);
    let signals = Signals::default();
    let _local = metrics::set_default_local_recorder(&signals);
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let worker = Worker::builder(store.clone())
        .event_handler(Slow {
            entered: entered.clone(),
            resume: resume.clone(),
            sink: SinkEventHandler::new("test"),
        })
        .build()
        .unwrap();
    append(&pool, "Type", "delayed", 2, None).await.unwrap();
    let observe = async {
        tokio::time::timeout(Duration::from_secs(30), entered.notified())
            .await
            .unwrap();
        let p = store
            .sample_worker_metrics("sink", Utc::now())
            .await
            .unwrap();
        assert_eq!(p.captured, p.readable);
        assert_eq!(p.handled, Some(LogPosition::START));
        assert_eq!(signals.value("flow_subscription_behind", SUB), 1.);
        assert_eq!(signals.value(metric::HANDLER_ACTIVE, SUB), 1.);
        tokio::time::sleep(Duration::from_millis(25)).await;
        resume.notify_one();
    };
    tokio::join!(caught_up(&store, &worker, 2), observe);
    assert_eq!(signals.value(metric::HANDLER_ACTIVE, SUB), 0.);
    assert!(signals.value(metric::HANDLER_DURATION, SUB) >= 0.020);
    assert_eq!(signals.value("flow_subscription_behind", SUB), 0.);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn exhausted_pool_is_visible_before_acquire_returns(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Type", "blocked", 2, None).await.unwrap();
    let single = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = store(&single);
    let worker = consumer(&store);
    let signals = Signals::default();
    let _local = metrics::set_default_local_recorder(&signals);
    let connection = single.acquire().await.unwrap();
    // Cancelling a blocked sample must not leave a phantom waiter.
    assert!(
        tokio::time::timeout(
            Duration::from_millis(10),
            store.sample_worker_metrics("sink", Utc::now())
        )
        .await
        .is_err()
    );
    assert_eq!(signals.value("flow_pool_waiters", &[]), 0.);
    let observe = async {
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(signals.value("flow_pool_waiters", &[]), 1.);
        drop(connection);
    };
    tokio::join!(caught_up(&store, &worker, 2), observe);
    assert_eq!(signals.value("flow_pool_waiters", &[]), 0.);
    assert!(signals.value("flow_pool_acquire_seconds", &[]) >= 0.020);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn paused_due_worker_is_visible_before_delivery(pool: PgPool) {
    let w = flowfix::World::new(pool).await;
    let owner = flowfix::ScriptedOwner::new(flowfix::Reply::Applied);
    let calls = owner.calls.clone();
    let worker = w
        .builder()
        .event_handler(flowfix::OfferEventHandler)
        .deadline_owner(owner)
        .build()
        .unwrap();
    let signals = Signals::default();
    let _local = metrics::set_default_local_recorder(&signals);
    w.place("private-id").await;
    w.tick(&worker).await.unwrap();
    w.clock.advance(Duration::from_secs(3607));
    let sample = || {
        w.store
            .sample_worker_metrics("offer_deadlines", w.clock.now())
    };
    let p = sample().await.unwrap();
    assert_eq!(p.handled, Some(p.captured));
    let queue = &[("queue", "deadline")];
    assert_eq!(signals.value("flow_due_overdue_seconds", queue), 7.);
    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(w.tick(&worker).await.unwrap().deliveries, 1);
    assert_eq!(w.tick(&worker).await.unwrap().deliveries, 0);
    sample().await.unwrap();
    assert_eq!(signals.value("flow_due_overdue_seconds", queue), 0.);
    assert_eq!(*calls.lock().unwrap(), [(1, 1)]);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn expired_workflow_wait_reports_only_saga_lateness(pool: PgPool) {
    let w = flowfix::World::new(pool).await;
    let worker = w
        .builder()
        .workflow(flowfix::CheckoutWorkflow {
            orders: w.orders.clone(),
            window: chrono::Duration::minutes(1),
        })
        .starter(flowfix::CheckoutStarter)
        .build()
        .unwrap();
    let signals = Signals::default();
    let _local = metrics::set_default_local_recorder(&signals);
    w.place("order").await;
    w.tick(&worker).await.unwrap();
    let sample = || {
        w.store
            .sample_worker_metrics("checkout_starter", w.clock.now())
    };
    let queue = &[("queue", "saga")];
    sample().await.unwrap();
    assert_eq!(signals.value("flow_due_overdue_seconds", queue), 0.);
    w.clock.advance(Duration::from_secs(75));
    sample().await.unwrap();
    assert_eq!(signals.value("flow_due_overdue_seconds", queue), 15.);
    assert_eq!(
        signals.value("flow_due_overdue_seconds", &[("queue", "deadline")]),
        0.
    );
    w.tick(&worker).await.unwrap();
    w.tick(&worker).await.unwrap();
    let p = sample().await.unwrap();
    assert_eq!(p.handled, Some(p.captured));
    assert_eq!(signals.value("flow_due_overdue_seconds", queue), 0.);
    assert_eq!(w.order_events("order").await, ["Placed", "Cancelled"]);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn hot_stream_signal_has_constant_cardinality(pool: PgPool) {
    setup(&pool).await;
    let store = store(&pool);
    let worker = consumer(&store);
    let signals = Signals::default();
    let _local = metrics::set_default_local_recorder(&signals);
    // The wait matcher starts at the readable head on first registration.
    worker.run_once().await.unwrap();
    store
        .sample_worker_metrics("sink", Utc::now())
        .await
        .unwrap();
    assert_eq!(signals.value("flow_hot_stream_ratio", &[]), 0.);
    append(&pool, "Type", "private-0", 100, None).await.unwrap();
    caught_up(&store, &worker, 100).await;
    assert_eq!(signals.value("flow_hot_stream_ratio", &[]), 1.);
    let keys = signals.keys();
    for i in 1..100 {
        append(&pool, "Type", &format!("private-{i}"), 1, None)
            .await
            .unwrap();
    }
    caught_up(&store, &worker, 199).await;
    assert_eq!(signals.value("flow_hot_stream_ratio", &[]), 100. / 199.);
    assert_eq!(signals.value("flow_stream_sample_events", &[]), 199.);
    assert_eq!(signals.keys(), keys);
    for key in keys {
        for label in key.labels() {
            assert!(matches!(
                label.value(),
                "sink" | "flow.waits" | "saga" | "deadline" | "captured" | "readable" | "handled"
            ));
        }
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn sampler_tracks_persistent_parks_across_workers(pool: PgPool) {
    use cqrs_es_flow::store::FlowStore;
    setup(&pool).await;
    let observer = store(&pool);
    let signals = Signals::default();
    let _local = metrics::set_default_local_recorder(&signals);
    let sample = || observer.sample_worker_metrics("sink", Utc::now());
    assert_eq!(sample().await.unwrap().parked, None);
    assert_eq!(
        signals.value("flow_subscription_checkpoint_present", SUB),
        0.
    );
    sqlx::query("INSERT INTO flow_checkpoints(name,parked) VALUES ('sink',true)")
        .execute(&pool)
        .await
        .unwrap();
    let progress = sample().await.unwrap();
    assert_eq!(progress.handled, Some(LogPosition::START));
    assert_eq!(progress.parked, Some(true));
    assert_eq!(
        signals.value("flow_subscription_checkpoint_present", SUB),
        1.
    );
    assert_eq!(signals.value(metric::SUBSCRIPTION_PARKED, SUB), 1.);
    store(&pool).resume_subscription("sink").await.unwrap();
    assert_eq!(sample().await.unwrap().parked, Some(false));
    assert_eq!(signals.value(metric::SUBSCRIPTION_PARKED, SUB), 0.);

    sqlx::raw_sql(
        "INSERT INTO flow_checkpoints(name,partition_count,routing_version,generation,source_type,
        view_table,parked,partitions_ready,projection_revision,event_types)
        VALUES ('parts',2,1,1,'Type','sink',true,true,1,'{}');
        INSERT INTO flow_checkpoints(name,projection_name,projection_generation,partition_id,parked)
        VALUES ('child1','parts',1,1,true), ('child0','parts',1,0,false)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let parts = || observer.sample_worker_metrics("parts", Utc::now());
    let child = |id| {
        signals.value(
            metric::SUBSCRIPTION_PARKED,
            &[("subscription", "parts"), ("partition", id)],
        )
    };
    assert_eq!(parts().await.unwrap().parked, Some(true));
    assert_eq!(child("0"), 0.);
    assert_eq!(child("1"), 1.);
    store(&pool).resume_partition("parts", 1, 1).await.unwrap();
    assert_eq!(parts().await.unwrap().parked, Some(false));
    assert_eq!(child("1"), 0.);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn invalid_remote_commands_fail_once_without_counting_an_advance(pool: PgPool) {
    use cqrs_es_flow::{
        store::{FlowStore, WorkflowStatus},
        workflow::RemoteCommand,
    };
    use flowfix::{Behavior, ProbeStarter, ProbeWorkflow, World, script};
    let world = World::new(pool.clone()).await;
    sqlx::raw_sql(include_str!("../src/shards/messages.sql"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TABLE flow_owners(owner text, generation bigint);
        INSERT INTO flow_owners VALUES ('gshop',1);
        INSERT INTO flow_message_routes VALUES ('gshop/1','A',true,1,'flow'),('gbilling/1','B',false,2,'flow')")
        .execute(&pool).await.unwrap();
    let signals = Signals::default();
    let _local = metrics::set_default_local_recorder(&signals);
    for (id, kind, size, reason) in [
        ("empty", "", 1, "kind is empty"),
        ("large", "charge", 65_536, "envelope exceeds"),
    ] {
        let workflow = ProbeWorkflow::new(script(move |_, _| {
            Behavior::Remote(Box::new(RemoteCommand {
                source: "gshop/1/order".into(),
                target: "gbilling/1/order".into(),
                kind: kind.into(),
                payload: serde_json::json!("x".repeat(size)),
                expires_at: None,
                cause: None,
            }))
        }));
        let worker = world
            .builder()
            .workflow(workflow)
            .starter(ProbeStarter)
            .build()
            .unwrap();
        world.place(id).await;
        assert_eq!(world.tick(&worker).await.unwrap().steps_run, 1);
        assert_eq!(world.tick(&worker).await.unwrap().steps_run, 0);
        let instance = world
            .instances("probe")
            .await
            .into_iter()
            .find(|r| {
                r.meta
                    .last_error
                    .as_deref()
                    .is_some_and(|err| err.contains(reason))
            })
            .unwrap();
        assert_eq!(instance.meta.status, WorkflowStatus::Failed);
        assert_eq!(instance.meta.attempts, 1);
        assert_eq!(instance.meta.transitions, 0);
        let history = world.store.history(instance.meta.id, 10).await.unwrap();
        assert_eq!(history[0].kind, "step.failed");
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM flow_outbox")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let labels = |outcome| [("saga", "probe"), ("step", "Probe"), ("outcome", outcome)];
    assert_eq!(signals.value(metric::STEPS, &labels("failed")), 2.);
    assert!(
        !signals
            .keys()
            .contains(&Key::from_parts(metric::STEPS, &labels("advanced")))
    );
}
