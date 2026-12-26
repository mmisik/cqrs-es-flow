# nats-es-flow

Use JetStream to move public facts or commands between services. A subscription stages
its output in the transaction that advances its checkpoint. A separate relay publishes
each row and waits for JetStream's PubAck. The receiver commits its business writes and
inbox records before acknowledging the delivery.

## Wire up a service

Use `cqrs-es-flow`, `postgres-es-flow`, `nats-es-flow`, SQLx 0.8, serde and
`async-nats` 0.50. Configure a stream for `orders.placed` and a durable pull consumer
with explicit acknowledgements. Choose persistence, replicas and retention appropriate
for the service. Provision credentials and subject permissions outside the handlers.
A producer's self-reported `source` field alone cannot authenticate a message.

Run `postgres_es_flow::messaging::migrate(&pool).await?` in each participating
database, or install just the [components the service uses](../postgres-es-flow/README.md#optional-integration-messaging).
Register `OrderFacts` with the usual `Worker::builder(...).event_handler(OrderFacts)`.
Keep the subscription name and the inbox consumer name stable across deploys.

```rust,no_run
use std::time::Duration;
use async_nats::jetstream::{Context, consumer::PullConsumer};
use cqrs_es_flow::{LogEvent, RetryPolicy, messaging::*};
use nats_es_flow::{JetStreamConsumer, JetStreamPublisher};
use postgres_es_flow::messaging::PgMessaging;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};

#[derive(Serialize, Deserialize, Message)]
#[message(kind = "OrderPlaced", route = "orders.placed", version = 1,
          validate = Self::is_valid)]
pub struct Placed { order_id: String }

impl Placed {
    fn is_valid(&self) -> bool { !self.order_id.is_empty() }
}

#[derive(MessageRegistry)]
pub enum Orders {
    Placed(Placed),
}

struct OrderFacts;

#[outbox(subscription = "orders.facts", source = "checkout",
         aggregate = "Order", registry = Orders::REGISTRY)]
impl OrderFacts {
    #[publish]
    async fn placed(&self, event: &LogEvent) -> Placed {
        Placed { order_id: event.aggregate_id.clone() }
    }
}

struct Shipping;

#[inbox(consumer = "shipping")]
impl Shipping {
    #[consume]
    async fn reserve(&self, db: &mut PgConnection, order: Placed)
        -> Result<Disposition, sqlx::Error>
    {
        sqlx::query("INSERT INTO shipments (order_id) VALUES ($1)")
            .bind(order.order_id).execute(db).await?;
        Ok(Disposition::Ack)
    }
}

// These functions run independently. Keep the instances across iterations.
async fn relay(db: &PgMessaging, transport: &impl Publisher)
    -> Result<PublishOutcome, BoxError>
{
    let retry = RetryPolicy::default().with_base(Duration::from_secs(1))
        .with_cap(Duration::from_secs(300));
    Ok(publish_one(db, transport, &Orders::REGISTRY, Duration::from_secs(60), &retry).await?)
}

async fn receive(db: &PgMessaging, source: &mut impl Consumer)
    -> Result<Option<Disposition>, BoxError>
{
    consume_next(db, Shipping::CONSUMER, &Shipping, source).await
}

async fn configure(pool: PgPool, js: Context, durable: &PullConsumer)
    -> Result<(PgMessaging, JetStreamPublisher, JetStreamConsumer), BoxError>
{
    Ok((PgMessaging(pool), JetStreamPublisher(js), JetStreamConsumer::new(durable).await?))
}
```

Call `relay` in a supervised loop. Sleep on `Idle`, report `Retry` and alert on
`Invalid`. Both failures retain the row. Transient errors use jittered backoff and
invalid rows wait for the cap. A new claim fences out older attempts. Later messages
may overtake retries. Give the lease enough time for network and database timeouts.

Call `receive` in a separate loop. `None` ends the stream. `Ack` commits.
`Retry(delay)` rolls back and requests redelivery. `Reject` rolls back and terminates
the delivery, including malformed messages. Monitor rejections and configure your own
dead-letter handling. A handler or storage error leaves the delivery unsettled.
Set the broker's acknowledgement timeout and delivery limit accordingly.

## Choosing the macro arguments

* `Message` implements the payload contract. `validate` is an optional function
  from `&Self` to `bool`. Derive serde traits on the payload.
* `MessageRegistry` checks that each kind and version pair appears once. Use
  `Orders::REGISTRY` for staging and publication or `Orders::decode(&envelope)`
  to obtain a typed enum variant. Without a separate registry, omit `registry`
  on `#[outbox]` and pass the publisher struct itself as the relay's registry.
* `registry` on `#[outbox]` is a constant expression. A `#[publish]` method returning
  a message it does not list fails to compile. A handwritten registry takes part through
  `ContractRegistry::new(&[Contract::of::<Placed>()], accepts)`.
* `malformed = record` skips an event that can never be mapped and records it in
  `flow_integration_violations`. The default, `malformed = park`, retries and then parks
  the subscription. See [malformed events](#malformed-events).
* `#[publish]` infers `Placed` from `placed` and `OrderPlaced` from `order_placed`.
  Use `#[publish(event = "OrderPlaced")]` to pin the private event name across
  method renames. Omitting `aggregate` matches that name on any aggregate.
  An owned argument deserializes the stored JSON payload, so its serde format must
  match the event enum's. With serde's default format the payload is
  `{"Placed": {..}}`, so take the enum itself. A struct with the variant's fields
  works for `#[serde(tag = "type")]` enums. Use `&LogEvent` for raw metadata.
  Return `T`, `Option<T>`, `Result<T, EventHandlerError>` or
  `Result<Option<T>, EventHandlerError>` where `T` implements `Message`.
* `#[consume]` infers the connection and payload from the method. Insert
  `message: &Envelope` between them for IDs and tracing. The error must convert
  into `BoxError`. Keep the consumer name stable to preserve duplicate detection.

All four macros use the default `macros` feature of `cqrs-es-flow`. Handwritten
`Message`, `Registry`, `EventHandler` and `InboxHandler` implementations can be
mixed with generated ones. The declarative macros remain available without this feature.

## Identity and recovery

* The contract registry validates messages at staging and publication. The generated
  inbox handler checks the route, kind, schema version and payload before dispatch.
  Unknown private events and erased rows skip translation. A mapper can return
  `Ok(None)` for a deliberate omission. Errors use the subscription's retry and parking policy.
* For multiple outputs use `Envelope::from_event` with stable output indices. For
  commands use `Envelope::new` with a stable delivery UUID and a business key unique
  within the logical consumer. Use `PgOutbox(db).stage(&Replies::REGISTRY, &reply)` inside an
  inbox handler to persist a reply in the same commit.
* A lost PubAck can lead to a duplicate. JetStream sees `logical_id` as `Nats-Msg-Id`.
  Its deduplication window is finite. The Postgres inbox compares raw bytes for a
  repeated delivery ID. For a fresh ID with an existing key it checks source, route,
  kind, version and JSON payload. A match acknowledges without another effect or
  reply. A mismatch terminates the delivery.
* Only writes through the supplied transaction are atomic with the inbox. For an
  independently committing aggregate or external provider, stage a durable intent
  and use a separate idempotent executor with recovery. Do not rely on an inbox
  rollback to undo external effects.
* The application manages deletion, erasure and replay horizons for the integration
  tables. Outbox rows include the wire payload. Removing inbox keys enables re-execution.

## Keep an existing wire format

The outbox writes `Envelope` as JSON by default. To publish another format, attach a
`Codec` to the registry. `Envelope::event` holds the source aggregate, sequence, time and
metadata of an event-derived fact. It is `None` for `Envelope::new`.

```rust,no_run
use cqrs_es_flow::{FlowError, LogEvent, messaging::*};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize, Message)]
#[message(kind = "OrderPlaced", route = "orders.placed", version = 1)]
struct Placed { order_id: String }

#[derive(MessageRegistry)]
enum Orders { Placed(Placed) }

#[derive(Serialize, Deserialize)]
struct Wire {
    message_id: Uuid,
    logical_id: Uuid,
    trace_id: Uuid,
    producer: String,
    key: String,
    name: String,
    version: u16,
    subject: String,
    stream: (String, String, u64),
    data: serde_json::Value,
}

fn encode(m: &Envelope) -> Result<Vec<u8>, FlowError> {
    let event = m.event.as_ref()
        .ok_or_else(|| FlowError::Invalid("message without a source event".into()))?;
    Ok(serde_json::to_vec(&Wire {
        message_id: m.id,
        logical_id: m.logical_id,
        trace_id: m.correlation_id,
        producer: m.source.clone(),
        key: m.key.clone(),
        name: m.kind.clone(),
        version: m.version,
        subject: m.route.clone(),
        stream: (event.aggregate_type.clone(), event.aggregate_id.clone(), event.sequence),
        data: m.payload.clone(),
    })?)
}

fn decode(bytes: &[u8]) -> Option<Envelope> {
    let w: Wire = serde_json::from_slice(bytes).ok()?;
    Some(Envelope {
        id: w.message_id,
        logical_id: w.logical_id,
        correlation_id: w.trace_id,
        source: w.producer,
        key: w.key,
        kind: w.name,
        version: w.version,
        route: w.subject,
        payload: w.data,
        event: None,
    })
}

const FACTS: ContractRegistry = Orders::REGISTRY.with_codec(Codec::new(encode, decode));

struct OrderFacts;

#[outbox(subscription = "orders.facts", source = "checkout", registry = FACTS)]
impl OrderFacts {
    #[publish]
    async fn placed(&self, event: &LogEvent) -> Placed {
        Placed { order_id: event.aggregate_id.clone() }
    }
}
```

* Pass the same `FACTS` to `publish_one`. A relay with another codec reports `Invalid` and
  keeps the row. Before changing the codec, publish the pending rows or let `decode` read
  both formats.
* `encode` must be deterministic, because staging an event again compares bytes. Use
  `event.occurred_at` and never the current time. If the format includes the stream ID, as
  above, staging an event again after a shard move that renames the stream is an identity
  conflict.
* Staging decodes the bytes again and requires the same IDs, source, key, kind, version and
  route, and a payload the registry accepts. A codec error fails the batch and follows the
  retry and parking policy, even with `malformed = record`. It is a bug in the codec and
  not a malformed event.
* The inbox accepts only the default format and rejects these messages. Their consumers
  need their own decoding and deduplication.

## Malformed events

With `malformed = record`, these events advance the checkpoint without a fact:

| Reason | Cause |
|---|---|
| `undecodable` | The owned argument does not deserialize, or a mapper returns `EventHandlerError::Decode`, for example from `log.payload_as::<T>()?` |
| `invalid_contract` | `validate` or the registry rejects the mapped message |

The violation commits with the checkpoint, and a replay adds no second row. It holds the
event's identity, type and reason, never the payload, and an error is logged. Any other
error, such as a database outage, still retries and parks. Alert on the number of rows.
Nothing is repaired automatically. After fixing the mapping, stage the fact yourself with
`Envelope::from_event` and delete the row. The fact then arrives late and out of order.

Add the table by applying `SCHEMA` before enabling the option. Without it the
subscription parks. Custom stores implement `TxOps::record_violation`.

## Add a different broker

Keep the contracts, handlers and database unchanged. Implement `Publisher` to map a
logical route, send the exact bytes with the provided logical ID and wait for durable
confirmation. Implement `Consumer` and `Delivery` to expose the actual logical route,
preserve bytes and settle each delivery. A dropped delivery must remain recoverable.
For a partitioned log, commit only contiguous completed offsets. A deferred offset
must block advancement past that gap. For a queue or stream with pending entries,
provide redelivery and recovery of abandoned entries. Document how delayed retries
and permanent rejection work on that transport.

## Live test

Point `DATABASE_URL` at a disposable PostgreSQL instance with database creation
privileges and `NATS_URL` at a disposable JetStream server started with `-js`.

```sh
cargo test -p nats-es-flow --test jetstream -- --ignored
```
