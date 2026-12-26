//! Integration messaging over Postgres and a deliberately fallible test transport.
#![allow(clippy::unwrap_used)]
mod common;

use cqrs_es_flow::{
    EventHandler, EventHandlerError, FlowError, LogEvent, RetryPolicy, Worker, WorkerConfig,
    inbox_handler, message_contracts, messaging::*, outbox_handler,
};
use postgres_es_flow::{
    PgTx,
    messaging::{PgMessaging, PgOutbox, SCHEMA},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Added(u64);
message_contracts!(Contracts {
    Added => ("Added", "orders.added", 1, |a: &Added| a.0 > 0),
});

fn translate(event: &LogEvent) -> Result<Option<Added>, EventHandlerError> {
    Ok(event.payload["Appended"]["n"].as_u64().map(Added))
}
outbox_handler!(Facts, "orders.facts", PgTx, Contracts, "sales", "Order" {
    "Appended" => translate,
});

const LEASE: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
enum PrivateEvent {
    Appended { n: u64 },
}

struct Translate(u64);

#[cqrs_es_flow::outbox(subscription = "sales.export", source = "sales", aggregate = "Order")]
impl Translate {
    #[publish]
    async fn appended(&self, event: PrivateEvent) -> Added {
        let PrivateEvent::Appended { n } = event;
        Added(n + self.0)
    }
}

#[sqlx::test(migrations = false)]
async fn generated_subscription_stages_typed_payload_once(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    common::append(&pool, "Order", "o1", 1, None).await.unwrap();
    common::append(&pool, "Other", "o2", 1, None).await.unwrap();
    let worker = Worker::builder(common::store(&pool))
        .event_handler(Translate(5))
        .build()
        .unwrap();
    common::eventually(
        "stage translated event",
        Duration::from_secs(30),
        || async {
            worker.run_once().await.unwrap();
            count(&pool, "flow_integration_outbox").await > 0
        },
    )
    .await;
    worker.run_once().await.unwrap();
    let store = PgMessaging(pool);
    let row = store.claim(LEASE).await.unwrap().unwrap();
    let msg: Envelope = serde_json::from_slice(&row.bytes).unwrap();
    assert!(Translate(5).accepts(&msg));
    assert_eq!(msg.source, "sales");
    assert_eq!(msg.decode::<Added>().unwrap().0, 6);
    assert!(store.claim(LEASE).await.unwrap().is_none());
}

struct Lenient;
#[cqrs_es_flow::outbox(
    subscription = "sales.lenient",
    source = "sales",
    registry = Contracts,
    malformed = record
)]
impl Lenient {
    #[publish]
    async fn appended(&self, event: PrivateEvent) -> Added {
        let PrivateEvent::Appended { n } = event;
        Added(n)
    }

    #[publish]
    async fn raw(&self, log: &LogEvent) -> Result<Option<Added>, EventHandlerError> {
        Ok(log.payload_as::<Option<u64>>()?.map(Added))
    }
}

struct Outage;
#[cqrs_es_flow::outbox(subscription = "sales.outage", source = "sales", malformed = record)]
impl Outage {
    #[publish]
    async fn appended(&self, _log: &LogEvent) -> Result<Added, EventHandlerError> {
        Err(EventHandlerError::other(std::io::Error::other("down")))
    }
}

struct Strict;
#[cqrs_es_flow::outbox(subscription = "sales.strict", source = "sales")]
impl Strict {
    #[publish]
    async fn appended(&self, event: PrivateEvent) -> Added {
        let PrivateEvent::Appended { n } = event;
        Added(n)
    }
}

struct BrokenCodec;
#[cqrs_es_flow::outbox(
    subscription = "sales.broken_codec",
    source = "sales",
    registry = PUBLIC.with_codec(Codec::new(
        |_| Err(FlowError::Invalid("codec".into())),
        |_| None,
    )),
    malformed = record
)]
impl BrokenCodec {
    #[publish]
    async fn appended(&self, _log: &LogEvent) -> Added {
        Added(1)
    }
}

async fn insert(pool: &PgPool, id: &str, event: &str, payload: serde_json::Value) {
    sqlx::query("INSERT INTO events VALUES ('Order', $1, 1, $2, '1.0', $3, '{}'::json)")
        .bind(id)
        .bind(event)
        .bind(payload)
        .execute(pool)
        .await
        .unwrap();
}

fn once(pool: &PgPool, handler: impl EventHandler) -> Worker {
    Worker::builder(common::store(pool))
        .event_handler(handler)
        .config(
            WorkerConfig::default()
                .with_subscription_retry(RetryPolicy::default().with_max_attempts(1)),
        )
        .build()
        .unwrap()
}

#[derive(Clone, Default)]
struct Trace(std::sync::Arc<std::sync::Mutex<String>>);

impl tracing::field::Visit for Trace {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        writeln!(self.0.lock().unwrap(), "{}={value:?}", field.name()).unwrap();
    }
}

impl tracing::Subscriber for Trace {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().starts_with("cqrs_es_flow")
    }
    fn new_span(&self, attrs: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        attrs.record(&mut self.clone());
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        values.record(&mut self.clone());
    }
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[sqlx::test(migrations = false)]
async fn malformed_events_are_recorded_once_and_skipped(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    let appended = |n: serde_json::Value| serde_json::json!({"Appended": {"n": n}});
    insert(&pool, "a", "Appended", appended(1.into())).await;
    insert(
        &pool,
        "b-private-id",
        "Appended",
        appended("private-payload".into()),
    )
    .await;
    insert(&pool, "c", "Appended", appended(0.into())).await;
    insert(&pool, "d", "Raw", "secret".into()).await;
    insert(&pool, "e", "Raw", serde_json::Value::Null).await;
    insert(&pool, "f", "Appended", appended(2.into())).await;
    let trace = Trace::default();
    // SQLx can poll the handler on another thread. This integration test
    // binary has a single collector, restricted to Flow diagnostics.
    tracing::subscriber::set_global_default(trace.clone()).unwrap();
    // The second round replays the whole log.
    for _ in 0..2 {
        sqlx::query("DELETE FROM flow_checkpoints")
            .execute(&pool)
            .await
            .unwrap();
        let worker = once(&pool, Lenient);
        common::eventually("reach the last event", Duration::from_secs(30), || async {
            assert!(worker.run_once().await.unwrap().parked.is_empty());
            let done: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM flow_checkpoints c JOIN flow_log l
                     ON l.aggregate_id='f' AND (c.tx, c.position) >= (l.tx, l.position)
                     WHERE c.name='sales.lenient')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            done
        })
        .await;
        assert_eq!(count(&pool, "flow_integration_outbox").await, 2);
        let recorded: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT aggregate_id, event_type, reason FROM flow_integration_violations
             WHERE subscription='sales.lenient' AND sequence=1 ORDER BY 1",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let row = |id: &str, event: &str, why: &str| (id.into(), event.into(), why.into());
        assert_eq!(
            recorded,
            [
                row("b-private-id", "Appended", "undecodable"),
                row("c", "Appended", "invalid_contract"),
                row("d", "Raw", "undecodable"),
            ]
        );
    }
    let output = trace.0.lock().unwrap();
    assert!(
        output.contains("malformed event skipped"),
        "captured {} bytes",
        output.len()
    );
    assert!(output.contains("subscription=\"sales.lenient\""));
    assert!(output.contains("undecodable") && output.contains("invalid_contract"));
    assert!(!output.contains("b-private-id") && !output.contains("private-payload"));
}

#[sqlx::test(migrations = false)]
async fn outages_and_the_default_policy_still_park(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    insert(&pool, "a", "Appended", serde_json::json!("malformed")).await;
    for (worker, name) in [
        (once(&pool, Outage), Outage::NAME),
        (once(&pool, Strict), Strict::NAME),
        (once(&pool, BrokenCodec), BrokenCodec::NAME),
    ] {
        common::eventually("park", Duration::from_secs(30), || async {
            worker.run_once().await.unwrap().parked == [name]
        })
        .await;
    }
    assert_eq!(count(&pool, "flow_integration_violations").await, 0);
    assert_eq!(count(&pool, "flow_integration_outbox").await, 0);
}

struct Broker(bool);
impl Publisher for Broker {
    async fn publish(&self, route: &str, id: Uuid, bytes: &[u8]) -> Result<(), BoxError> {
        let message: Envelope = serde_json::from_slice(bytes)?;
        assert_eq!(route, "orders.added");
        assert_eq!(message.logical_id, id);
        assert!(message.decode::<Added>().is_some());
        if !self.0 {
            return Err("unavailable".into());
        }
        Ok(())
    }
}

async fn count(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
async fn subscription_relay_and_fencing(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    common::append(&pool, "Order", "o1", 1, None).await.unwrap();
    let worker = Worker::builder(common::store(&pool))
        .event_handler(Facts)
        .build()
        .unwrap();
    common::eventually("stage with checkpoint", Duration::from_secs(30), || async {
        worker.run_once().await.unwrap();
        count(&pool, "flow_integration_outbox").await == 1
    })
    .await;
    let store = PgMessaging(pool.clone());
    let first = store.claim(LEASE).await.unwrap().unwrap();
    assert!(store.claim(LEASE).await.unwrap().is_none());
    sqlx::query("UPDATE flow_integration_outbox SET ready_at=now()")
        .execute(&pool)
        .await
        .unwrap();
    let next = store.claim(LEASE).await.unwrap().unwrap();
    assert_eq!(first.bytes, next.bytes);
    assert_eq!(next.attempt, 2);
    assert!(matches!(
        store.finish(&first, None).await,
        Err(FlowError::ClaimLost)
    ));
    assert!(matches!(
        store.finish(&first, Some(LEASE)).await,
        Err(FlowError::ClaimLost)
    ));
    store.finish(&next, Some(Duration::ZERO)).await.unwrap();
    let retry = RetryPolicy::default()
        .with_max_attempts(1)
        .with_base(Duration::ZERO);
    let send = |broker| publish_one(&store, broker, &Contracts, LEASE, &retry);
    assert!(matches!(
        send(&Broker(false)).await.unwrap(),
        PublishOutcome::Retry(_)
    ));
    assert!(matches!(
        send(&Broker(true)).await.unwrap(),
        PublishOutcome::Published
    ));
    assert!(store.claim(LEASE).await.unwrap().is_none());
}

#[derive(Serialize, Deserialize)]
struct Wire {
    fact: Envelope,
    source_aggregate: (String, String, u64),
}

const PUBLIC: ContractRegistry =
    ContractRegistry::new(Contracts.contracts(), |m| Contracts.accepts(m));
const CUSTOM: ContractRegistry = PUBLIC.with_codec(Codec::new(
    |m| {
        let event = m
            .event
            .as_ref()
            .ok_or_else(|| FlowError::Invalid("no source event".into()))?;
        Ok(serde_json::to_vec(&Wire {
            fact: m.clone(),
            source_aggregate: (
                event.aggregate_type.clone(),
                event.aggregate_id.clone(),
                event.sequence,
            ),
        })?)
    },
    |bytes| Some(serde_json::from_slice::<Wire>(bytes).ok()?.fact),
));

struct CustomFormat;
#[cqrs_es_flow::outbox(
    subscription = "sales.custom",
    source = "sales",
    aggregate = "Order",
    registry = CUSTOM
)]
impl CustomFormat {
    #[publish]
    async fn appended(&self, event: PrivateEvent) -> Added {
        let PrivateEvent::Appended { n } = event;
        Added(n)
    }
}

#[derive(Default)]
struct Sent(std::sync::Mutex<Vec<(Uuid, Vec<u8>)>>);
impl Publisher for Sent {
    async fn publish(&self, route: &str, id: Uuid, bytes: &[u8]) -> Result<(), BoxError> {
        assert_eq!(route, "orders.added");
        self.0.lock().unwrap().push((id, bytes.into()));
        Ok(())
    }
}

#[sqlx::test(migrations = false)]
async fn custom_format_is_staged_replayed_and_relayed_unchanged(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    common::append(&pool, "Order", "o1", 2, None).await.unwrap();
    let mut staged: Vec<(Uuid, Vec<u8>)> = Vec::new();
    for replay in [false, true] {
        sqlx::query("DELETE FROM flow_checkpoints")
            .execute(&pool)
            .await
            .unwrap();
        let worker = once(&pool, CustomFormat);
        common::eventually("stage both facts", Duration::from_secs(30), || async {
            assert!(worker.run_once().await.unwrap().parked.is_empty());
            sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM flow_checkpoints c JOIN flow_log l
                     ON l.sequence=2 AND (c.tx, c.position) >= (l.tx, l.position)
                     WHERE c.name='sales.custom')",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        })
        .await;
        let rows = sqlx::query_as(
            "SELECT logical_id, body FROM flow_integration_outbox ORDER BY logical_id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        if replay {
            assert_eq!(staged, rows);
        }
        staged = rows;
    }
    let mut sources: Vec<_> = staged
        .iter()
        .map(|(_, body)| {
            let wire: Wire = serde_json::from_slice(body).unwrap();
            assert_eq!(wire.fact.payload, wire.source_aggregate.2);
            wire.source_aggregate
        })
        .collect();
    sources.sort();
    let source = |n| ("Order".to_owned(), "o1".to_owned(), n);
    assert_eq!(sources, [source(1), source(2)]);

    let (store, sent) = (PgMessaging(pool.clone()), Sent::default());
    let retry = RetryPolicy::default().with_cap(Duration::ZERO);
    let pending = "flow_integration_outbox WHERE published_at IS NULL";
    // A relay with the default codec cannot read the row, so it keeps it.
    let outcome = publish_one(&store, &sent, &PUBLIC, LEASE, &retry).await;
    assert!(matches!(outcome.unwrap(), PublishOutcome::Invalid));
    assert!(sent.0.lock().unwrap().is_empty());
    assert_eq!(count(&pool, pending).await, 2);
    for left in [1, 0] {
        let outcome = publish_one(&store, &sent, &CUSTOM, LEASE, &retry).await;
        assert!(matches!(outcome.unwrap(), PublishOutcome::Published));
        assert_eq!(count(&pool, pending).await, left);
    }
    let mut sent = sent.0.into_inner().unwrap();
    sent.sort();
    assert_eq!(sent, staged);
}

#[sqlx::test(migrations = false)]
async fn validates_before_and_after_staging(pool: PgPool) {
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let mut message = Envelope::new("sales", Uuid::new_v4(), "key", &Added(1)).unwrap();
    PgOutbox(&mut tx).stage(&Contracts, &message).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(count(&pool, "flow_integration_outbox").await, 0);
    let mut conn = pool.acquire().await.unwrap();
    let mut outbox = PgOutbox(&mut conn);
    outbox.stage(&Contracts, &message).await.unwrap();
    outbox.stage(&Contracts, &message).await.unwrap();
    message.payload = 2.into();
    assert!(outbox.stage(&Contracts, &message).await.is_err());
    message.id = Uuid::new_v4();
    message.logical_id = message.id;
    message.payload = 0.into();
    assert!(outbox.stage(&Contracts, &message).await.is_err());
    sqlx::query("UPDATE flow_integration_outbox SET body='bad'")
        .execute(&pool)
        .await
        .unwrap();
    let store = PgMessaging(pool.clone());
    let result = publish_one(
        &store,
        &Broker(true),
        &Contracts,
        LEASE,
        &RetryPolicy::default(),
    )
    .await
    .unwrap();
    assert!(matches!(result, PublishOutcome::Invalid));
    assert_eq!(count(&pool, "flow_integration_outbox").await, 1);
    assert!(store.claim(LEASE).await.unwrap().is_none());
}

struct Receiver(Disposition);
inbox_handler!(Receiver, PgConnection { Added => apply });
impl Receiver {
    async fn apply(
        &self,
        conn: &mut PgConnection,
        msg: &Envelope,
        body: Added,
    ) -> Result<Disposition, BoxError> {
        sqlx::query("INSERT INTO effects VALUES ($1)")
            .bind(body.0 as i64)
            .execute(&mut *conn)
            .await?;
        let reply = Envelope::new("shipping", Uuid::new_v4(), &msg.key, &body)?;
        PgOutbox(conn).stage(&Contracts, &reply).await?;
        Ok(self.0)
    }
}

struct Packet(Vec<u8>, bool);
impl Delivery for Packet {
    fn route(&self) -> &str {
        "orders.added"
    }
    fn bytes(&self) -> &[u8] {
        &self.0
    }
    async fn settle(self, disposition: Disposition) -> Result<(), BoxError> {
        if self.1 {
            assert_eq!(disposition, Disposition::Ack);
            return Err("lost ack".into());
        }
        Ok(())
    }
}

fn packet(message: &Envelope) -> Packet {
    Packet(serde_json::to_vec(message).unwrap(), false)
}

#[sqlx::test(migrations = false)]
async fn aborted_transaction_cannot_ack(pool: PgPool) {
    struct Aborted;
    impl InboxHandler<PgConnection> for Aborted {
        async fn handle(
            &self,
            db: &mut PgConnection,
            _: &Envelope,
        ) -> Result<Disposition, BoxError> {
            assert!(sqlx::query("SELECT 1/0").execute(db).await.is_err());
            Ok(Disposition::Ack)
        }
    }

    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    let store = PgMessaging(pool.clone());
    let msg = Envelope::new("sales", Uuid::new_v4(), "key", &Added(1)).unwrap();
    let result = consume_one(&store, "one", &Aborted, packet(&msg)).await;
    assert!(result.is_err());
    assert_eq!(count(&pool, "flow_integration_receipts").await, 0);
    assert_eq!(count(&pool, "flow_integration_inbox").await, 0);
}

#[sqlx::test(migrations = false)]
async fn rollback_lost_ack_alias_collision_and_concurrent_redelivery(pool: PgPool) {
    use Disposition::*;
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    sqlx::query("CREATE TABLE effects(n bigint)")
        .execute(&pool)
        .await
        .unwrap();
    let store = PgMessaging(pool.clone());
    let msg = Envelope::new("sales", Uuid::new_v4(), "order-1", &Added(2)).unwrap();
    let wait = Retry(LEASE);
    assert_eq!(
        consume_one(&store, "one", &Receiver(wait), packet(&msg))
            .await
            .unwrap(),
        wait
    );
    assert_eq!(count(&pool, "effects").await, 0);
    assert_eq!(count(&pool, "flow_integration_outbox").await, 0);
    let mut lost = packet(&msg);
    lost.1 = true;
    assert!(
        consume_one(&store, "one", &Receiver(Ack), lost)
            .await
            .is_err()
    );
    let consume = |packet| consume_one(&store, "one", &Receiver(Ack), packet);
    assert_eq!(consume(packet(&msg)).await.unwrap(), Ack);
    let mut changed_bytes = packet(&msg);
    changed_bytes.0.push(b' ');
    assert_eq!(consume(changed_bytes).await.unwrap(), Reject);
    let mut resend = msg.clone();
    resend.id = Uuid::new_v4();
    resend.correlation_id = Uuid::new_v4();
    assert_eq!(consume(packet(&resend)).await.unwrap(), Ack);
    resend.key = "order-2".into();
    assert_eq!(consume(packet(&resend)).await.unwrap(), Reject);
    resend.id = Uuid::new_v4();
    resend.key = msg.key.clone();
    resend.payload = 3.into();
    assert_eq!(consume(packet(&resend)).await.unwrap(), Reject);
    resend.payload = msg.payload.clone();
    resend.source = "different".into();
    assert_eq!(consume(packet(&resend)).await.unwrap(), Reject);
    assert_eq!(count(&pool, "effects").await, 1);
    assert_eq!(count(&pool, "flow_integration_outbox").await, 1);
    let mut alias = msg.clone();
    alias.id = Uuid::new_v4();
    let (a, b) = tokio::join!(
        consume_one(&store, "two", &Receiver(Ack), packet(&msg)),
        consume_one(&store, "two", &Receiver(Ack), packet(&alias))
    );
    assert_eq!((a.unwrap(), b.unwrap()), (Ack, Ack));
    assert_eq!(count(&pool, "effects").await, 2);
    assert_eq!(count(&pool, "flow_integration_outbox").await, 2);
    assert_eq!(consume(Packet(vec![], false)).await.unwrap(), Reject);
    alias.route = "other".into();
    assert_eq!(consume(packet(&alias)).await.unwrap(), Reject);
}

#[sqlx::test(migrations = false)]
async fn recreated_stream_publishes_again_but_replay_is_idempotent(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    let relay = PgMessaging(pool.clone());
    let mut ids = std::collections::HashSet::new();
    for (round, n) in [1, 1, 2].into_iter().enumerate() {
        if round > 0 {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query("DELETE FROM events WHERE aggregate_type='Order'")
                .execute(&mut *tx)
                .await
                .unwrap();
            for id in ["valid", "invalid"] {
                postgres_es_flow::erase_aggregate(&mut *tx, "Order", id)
                    .await
                    .unwrap();
            }
            tx.commit().await.unwrap();
        }
        insert(
            &pool,
            "valid",
            "Appended",
            serde_json::json!({"Appended":{"n":n}}),
        )
        .await;
        insert(&pool, "invalid", "Appended", serde_json::json!({})).await;
        for replay in [false, true] {
            if replay {
                sqlx::query("DELETE FROM flow_checkpoints")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            let worker = once(&pool, Lenient);
            common::eventually(
                "checkpoint recreated stream",
                Duration::from_secs(30),
                || async {
                    assert!(worker.run_once().await.unwrap().parked.is_empty());
                    sqlx::query_scalar(
                        "SELECT EXISTS (SELECT FROM flow_checkpoints c JOIN flow_log l
                    ON (c.tx,c.position) >= (l.tx,l.position)
                    WHERE c.name='sales.lenient' AND l.aggregate_id='invalid')",
                    )
                    .fetch_one(&pool)
                    .await
                    .unwrap()
                },
            )
            .await;
            if !replay {
                let row = relay.claim(LEASE).await.unwrap().unwrap();
                assert!(ids.insert(row.logical_id));
                let message: Envelope = serde_json::from_slice(&row.bytes).unwrap();
                assert_eq!(message.decode::<Added>().unwrap().0, n);
                relay.finish(&row, None).await.unwrap();
            }
            assert!(relay.claim(LEASE).await.unwrap().is_none());
            assert_eq!(
                count(&pool, "flow_integration_violations").await,
                i64::try_from(round + 1).unwrap()
            );
        }
    }
}
