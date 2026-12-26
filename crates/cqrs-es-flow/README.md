# cqrs-es-flow

Durable event handlers, workflows with timers, and deadlines for
[cqrs-es](https://crates.io/crates/cqrs-es) 0.5, built only on its public API (no fork).

cqrs-es commits events in one transaction and then dispatches queries in-process, best effort: a
crash in between silently drops the reaction. This crate closes that gap *below* cqrs-es. The
storage backend copies every committed event into a global log in the committing transaction, and
everything else (handlers, workflows, deadlines) reads that log with a durable checkpoint.

This crate holds the backend-independent core: the traits, the `Worker`, an in-memory store and
a test harness. For a database, add [`postgres-es-flow`](https://crates.io/crates/postgres-es-flow).
For a complete application, read the
[checkout example](https://github.com/mmisik/cqrs-es-flow/tree/main/examples/checkout).

For service-to-service delivery, `messaging` defines the transactional inbox and
outbox, broker traits and relay operations. The
[JetStream guide](https://github.com/mmisik/cqrs-es-flow/tree/main/crates/nats-es-flow)
shows `#[derive(Message)]`, `#[derive(MessageRegistry)]`, `#[outbox]` and `#[inbox]`.
The generated implementations use the public traits. With default features disabled,
the declarative `message_contracts!`, `outbox_handler!` and `inbox_handler!` still work.

An `#[outbox]` subscription stages through `FlowTx`. The Postgres backend implements
`TxOps::stage_message` in the checkpoint transaction. Custom stores can implement that
hook to support the same handlers. The default hook returns an error so a store without
an outbox cannot advance the checkpoint past an unstaged publication.

| You write | What it is |
|---|---|
| `#[event_handler]` / `EventHandler` | A callback run inside the transaction that advances its subscription's checkpoint. Its writes are exactly-once. |
| `#[workflow]` / `Workflow` | A durable state machine: poll for what others do (an event is a hint to look sooner), sleep, send commands, compensate. Each step runs at least once. |
| `#[derive(DomainEvent)]` | `cqrs_es::DomainEvent` without the hand-written `event_type` match: the variant name and a version (`"1.0"` by default). Flow selects events by that name. See [`cqrs-es-flow-derive`](https://crates.io/crates/cqrs-es-flow-derive). |
| `#[derive(Command)]` + `Handle<A>` | A command that knows its aggregate and id, and a store-erased sender (`Handle<Order>` instead of `CqrsFramework<Order, ES>`), so a workflow needs no generics or port trait. `StepCtx::send(&handle, command)` stamps the step's deterministic command id; `CommandBus` is an optional registry of handles. See [Sending commands](#sending-commands). |
| `#[derive(Deadline)]` + `DeadlineOwner` | "Call this owner at time T", rescheduled and cancelled transactionally. |
| `Worker` | Runs subscriptions and one due queue for steps, wait expiries and deadline deliveries. |

## Feature flags

| Feature | Default | |
|---|---|---|
| `macros` | yes | Re-exports `#[workflow]`, `#[event_handler]`, `#[derive(Deadline)]` and `#[derive(Command)]` from [`cqrs-es-flow-macros`](https://crates.io/crates/cqrs-es-flow-macros), and `#[derive(DomainEvent)]` from [`cqrs-es-flow-derive`](https://crates.io/crates/cqrs-es-flow-derive). |
| `mem` | yes | `MemFlowStore` and `MemEventStore`: an in-memory backend for tests and examples. |
| `testing` | yes | `testing::WorkflowTest`, a given/wake/expect harness for single steps, and `testing::RecordingDispatch`, a fake command target behind a `Handle`. Implies `mem`. |
| `conformance` | no | `conformance::Harness` and `conformance_tests!`: the store-agnostic suite (81 checks) every backend must pass. For backend authors. |

MSRV is Rust 1.88.

## A workflow, and its test

A workflow is an enum of states. Each state is a type with one `step` that decides where to go
next; `#[workflow]` checks the transition graph at compile time (a step can only return one of
the states listed after `=`). This one waits a day, then sends a reminder:

```rust
use std::time::Duration;

use cqrs_es_flow::prelude::*;
use cqrs_es_flow::testing::WorkflowTest;
use serde::{Deserialize, Serialize};

/// Holds the workflow's services (a mailer, command buses, ...). Nothing here.
pub struct ReminderWorkflow;

#[derive(Debug, Serialize, Deserialize)]
pub struct Begin {
    user: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Wait {
    user: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Remind {
    user: String,
}

#[cqrs_es_flow::workflow(name = "reminder", workflow = ReminderWorkflow)]
#[derive(Debug)]
pub enum Reminder {
    #[start]
    Begin(Begin) = Wait,
    #[sleeps]
    Wait(Wait) = Remind,
    Remind(Remind), // no `=`: terminal
}

impl State<ReminderWorkflow> for Begin {
    type Next = reminder::BeginNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &ReminderWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<reminder::BeginNext>, StepError> {
        Ok(Next::sleep(Wait { user: self.user }, Duration::from_secs(86_400)))
    }
}

impl State<ReminderWorkflow> for Wait {
    type Next = reminder::WaitNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &ReminderWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<reminder::WaitNext>, StepError> {
        Ok(Next::go(Remind { user: self.user }))
    }
}

impl State<ReminderWorkflow> for Remind {
    type Next = reminder::RemindNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &ReminderWorkflow,
        ctx: &StepCtx,
        _: Ticked,
    ) -> Result<Next<reminder::RemindNext>, StepError> {
        // Send the email here. Delivery is at least once: use `ctx.command_id()` as the
        // idempotency key of anything that is not an aggregate command.
        let _key = ctx.command_id();
        Ok(Next::done())
    }
}

#[tokio::main]
async fn main() {
    // Steps are unit-testable without a store, a worker or a clock.
    let test = WorkflowTest::new(ReminderWorkflow);
    test.given(Reminder::Begin(Begin { user: "ada".into() }))
        .wake(Wake::Started)
        .await
        .expect_step("Wait")
        .expect_sleep(Duration::from_secs(86_400));
}
```

`WorkflowTest` runs one step. To run a whole workflow with timers, use `MemFlowStore` with a
`ManualClock` and `Worker::run_once`: time moves only when the test says so. The
[checkout example](https://github.com/OWNER/cqrs-es-flow/blob/main/examples/checkout/tests/mem.rs)
does exactly that.

## Waiting for others: look first, poll, take a hint

The default way to wait for something that someone else produces (a payment captured by a
webhook, a document signed) is to **look at the current state and poll**. The step checks first
and either moves on or returns `Next::poll(self, every)`; `State::wake_on` names an event that is
only a *hint* to look sooner. An event that happened earlier (even before the workflow existed) is
simply found by the look, and a missed hint costs at most the interval, never correctness.

```rust
use std::time::Duration;

use cqrs_es_flow::prelude::*;
use cqrs_es_flow::testing::WorkflowTest;
use serde::{Deserialize, Serialize};

pub struct ShopWorkflow;

#[derive(Debug, Serialize, Deserialize)]
pub struct AwaitPayment {
    order: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Ship {
    order: String,
}

#[cqrs_es_flow::workflow(name = "shop", workflow = ShopWorkflow)]
#[derive(Debug)]
pub enum Shop {
    #[start]
    #[sleeps] // a poll is entered by a timer
    AwaitPayment(AwaitPayment) = AwaitPayment | Ship, // it may move to itself
    Ship(Ship),
}

/// Stands in for loading the payment aggregate (or asking the provider).
fn paid(order: &str) -> bool {
    order == "paid"
}

impl State<ShopWorkflow> for AwaitPayment {
    type Next = shop::AwaitPaymentNext;
    type Wake = Ticked; // started, timer or nudged: the step looks either way

    /// A hint: a `Payment` event makes the next look happen now. Optional.
    fn wake_on(&self) -> Option<AwaitSpec> {
        Some(AwaitSpec::new("Payment", format!("pay-{}", self.order)).events(["Captured"]))
    }

    async fn step(
        self,
        _: &ShopWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<shop::AwaitPaymentNext>, StepError> {
        if paid(&self.order) {
            Ok(Next::go(Ship { order: self.order }))
        } else {
            Ok(Next::poll(self, Duration::from_secs(30)))
        }
    }
}

impl State<ShopWorkflow> for Ship {
    type Next = shop::ShipNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &ShopWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<shop::ShipNext>, StepError> {
        Ok(Next::done())
    }
}

#[tokio::main]
async fn main() {
    let test = WorkflowTest::new(ShopWorkflow);
    test.given(Shop::AwaitPayment(AwaitPayment { order: "o-1".into() }))
        .wake(Wake::Timer)
        .await
        .expect_poll(Duration::from_secs(30))
        .expect_wake_on(&AwaitSpec::new("Payment", "pay-o-1").events(["Captured"]));
    test.given(Shop::AwaitPayment(AwaitPayment { order: "paid".into() }))
        .wake(Wake::Nudged)
        .await
        .expect_step("Ship");
}
```

Every poll round is a new logical transition (new command ids for what it sends), and a round that
returns the same step with an unchanged state writes no history: the instance counts it in
`polls`. The hint is armed with the timer under the same event boundary a wait uses, so an event
that committed while the step ran is not lost; it makes the instance due at once and the step
runs with `Wake::Nudged` (the event is not delivered). With `#[workflow]` the hint can also be
declared on the state, `#[wakes_on(Payment: Captured, id = ..)]`
([macros README](https://crates.io/crates/cqrs-es-flow-macros)).

`Next::await_event` stays for **an event your own step causes**, such as the reply to a command it
sent: that event cannot precede the step. A wait only sees events committed after the arming step
started its first attempt, so for an event others produce it would miss earlier ones and time out.

## Guarantees

* **Handlers**: every committed event reaches every subscription at least once, in log order, so
  in order per aggregate. A handler's *transactional* writes commit with the checkpoint:
  exactly-once.
* **Workflow steps and deadline deliveries** are at-least-once. Commands they send carry a
  deterministic `flow.command_id` and the receiving event store refuses a repeat (below).
* A failing handler event is retried with backoff and then parks its subscription. It is never
  skipped; an operator resumes it (`Worker::control().resume_subscription`).
* **A worker claims only what it can run**: workflows it registered (by `Workflow::NAME`) and
  deadlines of kinds it has an owner for. In a rolling deploy, an older worker leaves a new
  workflow's instances alone, so it cannot spend their retry budget; they wait, due, for a worker
  that knows them. This protects new workflows once every running worker has this behaviour, so
  roll it out before adding workflows or deadline kinds.

## Sending commands

`Aggregate::Command` has no id and no bounds in cqrs-es, and `CqrsFramework<A, ES>` names the event
store. Flow adds two small things on top, both optional:

* `#[derive(Command)]` (the `Command` trait) gives a command its aggregate type and id. See
  [`cqrs-es-flow-macros`](https://crates.io/crates/cqrs-es-flow-macros) for the attributes. A
  type cannot also derive clap's `Parser` / `Subcommand`: both use the helper attribute
  `command`.
* `Handle<A>` is a cloneable, `Send + Sync` sender for aggregate `A` that hides the store type.
  `Handle::new(Arc<CqrsFramework<A, ES>>)` builds one; `handle.send(command)` routes by the
  command's id, `handle.send_to(id, command)` takes the id (for commands that stay plain), and
  `send_with_id` / `send_to_with_id` stamp an idempotency key (`flow.command_id`) so a repeat is
  reported as `Executed::Duplicate`. `with_metadata(hook)` adds application metadata (user id,
  request id) to every send; keys starting with `flow.` are dropped.

In a step, `ctx.send(&self.orders, command).await?` is `ctx.execute(..)` with the aggregate id
taken from the command: the same `flow.command_id`, so a replayed step is deduplicated exactly as
before (`ctx.nth(n).send(..)` for the `n`-th command of a step). `?` turns a domain rejection into
`StepError::Fatal`, as `StepError::from_aggregate` always did.

```rust
# use cqrs_es::Aggregate;
# use cqrs_es::event_sink::EventSink;
# use cqrs_es_flow::{Command, DomainEvent, MemFlowStore};
# use cqrs_es_flow::prelude::*;
# use serde::{Deserialize, Serialize};
# use std::sync::Arc;
# #[derive(Debug, Default, Serialize, Deserialize)]
# pub struct Order;
# #[derive(Clone, Debug, PartialEq, Command)]
# #[command(aggregate = Order, id = order_id)]
# pub enum OrderCommand { Reserve { order_id: String } }
# #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
# pub enum OrderEvent { Reserved }
# #[derive(Debug, thiserror::Error)]
# #[error("order error")]
# pub struct OrderError;
# impl Aggregate for Order {
#     const TYPE: &'static str = "Order";
#     type Command = OrderCommand;
#     type Event = OrderEvent;
#     type Error = OrderError;
#     type Services = ();
#     async fn handle(&mut self, _: OrderCommand, _: &(), sink: &EventSink<Self>) -> Result<(), OrderError> {
#         sink.write(OrderEvent::Reserved, self).await;
#         Ok(())
#     }
#     fn apply(&mut self, _: OrderEvent) {}
# }
# #[tokio::main]
# async fn main() {
let store = MemFlowStore::new();
let cqrs = Arc::new(cqrs_es::CqrsFramework::new(store.event_store::<Order>(), vec![], ()));
let orders = Handle::new(cqrs); // no event store type from here on

let sent = orders.send(OrderCommand::Reserve { order_id: "o-1".into() }).await.unwrap();
assert_eq!((sent.aggregate_type, sent.aggregate_id.as_str()), ("Order", "o-1"));

// In a workflow step: the command id is derived from the instance and transition.
let ctx = StepCtx::new("checkout", uuid::Uuid::nil(), "Reserve", chrono::Utc::now());
let command = OrderCommand::Reserve { order_id: "o-2".into() };
assert_eq!(ctx.send(&orders, command.clone()).await.unwrap(), cqrs_es_flow::Executed::Applied);
assert_eq!(ctx.send(&orders, command).await.unwrap(), cqrs_es_flow::Executed::Duplicate);
# }
```

`CommandBus::builder().register(handle).build()?` collects handles, one per aggregate type
(a second registration for a type is an error), and `bus.send(command)` routes by the command's
type. A handle is checked at compile time; the bus only at the first send, so call
`bus.handle::<A>()` at startup and keep the result. `CommandDeadline::from_handle(handle, to_command)`
sends elapsed deadlines through a handle too.

## Reading your writes

A handler runs after the command committed, so a read right after a command can still miss it.
`Consistency` closes that gap on demand: `consistency.token(&sent)` gives a `ConsistencyToken`
(it prints as `"<tx>.<position>"`, so an HTTP handler can return it in a header), and
`QueryHandle::ask_after(query, token_or_sent)` waits until the subscriptions the query handler
reads (`QueryHandler::sources`) have handled everything up to it, then runs the handler. The token
of a `Sent` is the position of that write's own events: every `Handle` send stamps them with a
fresh `flow.write_id` (`Sent::write_id`), so another command on the same aggregate, earlier or
later, does not move it. A wait that cannot succeed (timeout, a parked or missing subscription) is
an error and the handler is not called; a caller that prefers a stale answer calls `ask`. A token
is never resolved from a log that missed the write: on Postgres the lookup checks the events table
that holds it and fails instead of answering "nothing to wait for". The guarantee requires
reads from the primary, synchronous writes, and a complete source list.

```rust
use std::sync::Arc;
use cqrs_es_flow::{LogPosition, MemFlowStore};
use cqrs_es_flow::consistency::{Consistency, ConsistencyToken, Sources};
use cqrs_es_flow::query::{QueryHandle, QueryHandler, ReadQuery};
use cqrs_es_flow::store::FlowStore;

struct Count;
impl ReadQuery for Count {
    type Output = u32;
    type Error = std::convert::Infallible;
}

struct Counter;
impl QueryHandler<Count> for Counter {
    async fn handle(&self, _: Count) -> Result<u32, std::convert::Infallible> { Ok(7) }
    // The subscriptions whose writes this handler reads.
    fn sources(&self) -> Sources { Sources::new().named("counter_view") }
}

# #[tokio::main]
# async fn main() {
let store = MemFlowStore::new();
// A subscription called `counter_view` whose checkpoint is at position 5 (a worker does this).
let mut tx = store.begin_subscription("counter_view", chrono::Utc::now()).await.unwrap().unwrap();
tx.advance(LogPosition::new(1, 5)).await.unwrap();
tx.commit().await.unwrap();

let reads = QueryHandle::new(Counter).with_consistency(Consistency::new(Arc::new(store)));
// The checkpoint is past the token, so the wait returns at once and the handler runs.
let token: ConsistencyToken = "1.4".parse().unwrap();
assert_eq!(reads.ask_after(Count, token).await.unwrap(), 7);
# }
```

`ViewHandler` runs a cqrs-es `View` (marked with `ProjectedView`) from a subscription through any
`ViewRepository`, at least once; on Postgres, `postgres_es_flow::PgViewHandler` does it inside the
subscription transaction, exactly once.

## Idempotency contract

Workflow steps and deadline deliveries are **at-least-once**: a crash after a command committed
but before the step or delivery was recorded sends the command again. cqrs-es hands the command
metadata to the event store only *after* the aggregate has handled the command, so the aggregate
cannot see the repeat. The **receiver's event store** deduplicates it, atomically with the
effect:

1. Commands sent by flow carry the deterministic metadata key `flow.command_id`
   (`StepCtx::command_metadata`, `Elapsed::command_metadata`; `StepCtx::send`,
   `StepCtx::execute` and `CommandDeadline` add it for you). The id is stable across retries of the same step
   or delivery and different for the next one (an operator advance / restart of a workflow, and a
   deadline delivery after `Outcome::Reschedule`, count as a next one; an operator retry does not).
2. The store records `(aggregate type, aggregate id, command id)` in the same transaction as the
   events. A second commit with the same triple fails and **writes nothing**. Postgres:
   the capture trigger's command ledger (`flow_commands`, SQLSTATE `FLW01`, on by default, see
   [postgres-es-flow](https://crates.io/crates/postgres-es-flow)). `MemEventStore` behaves the same.
3. The failure is an `AggregateError::UnexpectedError` whose chain holds `DuplicateCommand` or
   whose message contains `flow_duplicate_command`. `is_duplicate_command(&err)` recognises it;
   `execute_command` / `StepCtx::send` / `StepCtx::execute` turn it into `Executed::Duplicate`, and
   `CommandDeadline` into `Outcome::Applied`. A custom store opts in by returning such an error.
4. The **aggregate** can say the same thing for the repeats the ledger cannot see (the first
   effect came from some other send — an HTTP handler, a workflow restarted under a fresh
   command id): it rejects the command with `AlreadyDone` in the error's source chain, as the
   error or under a variant via `#[from]` / `#[source]`. `is_already_done(&err)` recognises it,
   and the same stamped sends classify it as `Executed::Duplicate` (`CommandDeadline`:
   `Outcome::Applied`) — a replayed strict command satisfies the step instead of failing the
   workflow. A rejection without the marker is a genuine rejection and stays fatal, so mark
   only the "the effect already happened" rejections; or keep the commands steps send
   idempotent by state (a repeated `Confirm` on a confirmed order is a no-op), as the checkout
   example does — the ledger then catches the repeat.

What is deduplicated: commands that carry `flow.command_id` **and produced events**, per
aggregate instance (the same id sent to two aggregates is two commands). Several events from one
command are one entry. Classified as already done: `UserError` rejections whose chain carries
`AlreadyDone`, whatever the ledger saw.

What is not:

* **External side effects** in steps, event handlers or deadline owners (emails, HTTP calls,
  payments). Make those idempotent yourself, using the same ids (`StepCtx::command_id`,
  `Elapsed::command_id`) as the idempotency key. Event handlers' *transactional* writes
  (`PgTx`) are exactly-once because they commit with the checkpoint.
* Commands sent **without** the metadata, or through a store that does not implement the
  contract (stock `postgres-es` without the trigger option, cqrs-es `MemStore`). Plain
  `Handle::send` / `send_to` are unstamped on purpose: their domain errors come back unchanged,
  including an `AlreadyDone` rejection.
* Commands that produced **no events** the first time: nothing was recorded, so the repeat runs
  normally (and, being a repeat of a no-op, is harmless unless the aggregate state changed
  in between).
* A repeat the aggregate **rejects without the marker** is reported as the domain error, not as
  a duplicate: `CommandDeadline` maps it to `Stale`, a step's `?` makes it
  `StepError::Fatal`. That is the point — "out of stock" is data, not a replay.
* Commits made before the ledger was installed (no backfill).

An **outbox** (writing the intent to send a command in the workflow's own transaction and having a
relay deliver it) is not provided. It would make *sending* durable, but the workflow step already
is: it is retried until it finishes. The outbox would still need the same receiver-side
deduplication, and costs a second queue, a relay and an ordering story.

## Stability

From 0.1, adding a field or a variant is not a breaking change, as long as you follow three rules:

* **Configs**: `WorkerConfig`, `RetryPolicy`, `PgFlowStoreOptions` and `CaptureOptions` are
  `#[non_exhaustive]`. Start from `Default` and change what you need with the `with_*` setters
  (`WorkerConfig::default().with_handler_timeout(..)`); the fields stay public for reading.
* **Records**: the structs the library hands you (`Elapsed`, `LogEvent`, `TickReport`, ...) and the
  records a store backend builds (`InstanceMeta`, `DeadlineRecord`, `SubscriptionInfo`, ...) are
  `#[non_exhaustive]` too: read their public fields, and build them with their `new` constructor
  and `with_*` setters (tests and backends only).
* **Growing enums**: `Wake`, `Ticked`, `Transition`, `Outcome`, `WorkflowStatus`, `DeadlineStatus`,
  `StepRecord` and the other enums of the store interface are `#[non_exhaustive]`: match them with
  a `_` arm. Their struct variants that carry data are non-exhaustive as well, so patterns end in
  `..` (`Transition::Sleep { state, delay, .. }`).

`Awaiting` (the event or the expiry), `LogPosition` and `RawDeadlineKey` are closed by definition
and stay exhaustive: match `Awaiting` without a `_` arm. `Transition::Sleep` and `Transition::Until`
carry an optional `wake_on` hint; `InstanceMeta` carries `polls`.

## Naming

The API says *workflow*, *event handler* and *worker*. Storage keeps the older vocabulary on
purpose, so existing data and dashboards keep working: the Postgres table is `flow_sagas`, history
and command metadata use `saga` keys (`flow.saga`), and metrics are named `flow_saga_steps_total`,
`flow_saga_step_duration_seconds` and `flow_react_failures_total`.

## License

Licensed under either of Apache License, Version 2.0 or
MIT license at your option.
