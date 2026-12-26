//! Real JetStream PubAck, deduplication, delayed redelivery and transactional handling.
#![allow(clippy::unwrap_used)]
use async_nats::jetstream::{self, consumer::pull};
use cqrs_es_flow::{MessageRegistry, RetryPolicy, inbox, messaging::*};
use nats_es_flow::{JetStreamConsumer, JetStreamPublisher};
use postgres_es_flow::messaging::{PgMessaging, PgOutbox, SCHEMA};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "Placed", route = "flow_test.placed", version = 1)]
struct Placed(u32);

#[derive(MessageRegistry)]
enum Orders {
    Placed(Placed),
}

struct Project;
#[inbox(consumer = "orders")]
impl Project {
    #[consume]
    async fn apply(
        &self,
        conn: &mut PgConnection,
        order: Placed,
    ) -> Result<Disposition, sqlx::Error> {
        sqlx::query("INSERT INTO orders VALUES ($1)")
            .bind(i64::from(order.0))
            .execute(conn)
            .await?;
        Ok(Disposition::Ack)
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable NATS_URL with JetStream enabled and DATABASE_URL"]
async fn round_trip(pool: PgPool) -> Result<(), BoxError> {
    let client = async_nats::connect(std::env::var("NATS_URL")?).await?;
    let js = jetstream::new(client);
    let name = format!("FLOW_{}", Uuid::new_v4().simple());
    let mut stream = js
        .create_stream(jetstream::stream::Config {
            name: name.clone(),
            subjects: vec![Placed::ROUTE.into()],
            ..Default::default()
        })
        .await?;
    let mut durable = stream
        .create_consumer(pull::Config {
            durable_name: Some("orders".into()),
            ..Default::default()
        })
        .await?;
    let mut receiver = JetStreamConsumer::new(&durable).await?;
    let publisher = JetStreamPublisher(js.clone());
    sqlx::raw_sql(SCHEMA).execute(&pool).await?;
    sqlx::query("CREATE TABLE orders (id bigint)")
        .execute(&pool)
        .await?;
    let mut tx = pool.begin().await?;
    let mut msg = Envelope::new("shop", Uuid::new_v4(), "order-7", &Placed(7))?;
    msg.logical_id = Uuid::new_v4();
    assert!(matches!(
        Orders::decode(&msg),
        Some(Orders::Placed(Placed(7)))
    ));
    PgOutbox(&mut tx).stage(&Orders::REGISTRY, &msg).await?;
    tx.commit().await?;
    let store = PgMessaging(pool.clone());
    let outcome = publish_one(
        &store,
        &publisher,
        &Orders::REGISTRY,
        Duration::from_secs(60),
        &RetryPolicy::default(),
    )
    .await?;
    assert!(matches!(outcome, PublishOutcome::Published));
    let first = tokio::time::timeout(Duration::from_secs(10), receiver.receive())
        .await??
        .unwrap();
    // Simulate a lost publish confirmation, then a consumer deferring work.
    publisher
        .publish(Placed::ROUTE, msg.logical_id, first.bytes())
        .await?;
    assert_eq!(stream.info().await?.state.messages, 1);
    first
        .settle(Disposition::Retry(Duration::from_millis(50)))
        .await?;
    let second = tokio::time::timeout(
        Duration::from_secs(10),
        consume_next(&store, Project::CONSUMER, &Project, &mut receiver),
    )
    .await??;
    assert_eq!(second, Some(Disposition::Ack));
    assert_eq!(durable.info().await?.num_ack_pending, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT id FROM orders")
            .fetch_all(&pool)
            .await?,
        [7]
    );
    js.delete_stream(name).await?;
    Ok(())
}
