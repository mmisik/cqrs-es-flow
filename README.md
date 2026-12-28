# cqrs-es-flow

Durable event handlers, workflows with timers, and deadlines for Rust applications using
[cqrs-es](https://crates.io/crates/cqrs-es) 0.5. Use it to keep read models up to date, coordinate
commands across aggregates, and run scheduled actions that survive a restart. The Postgres
backend integrates with the standard [postgres-es](https://crates.io/crates/postgres-es) 0.5 event
store through a database trigger.

See [recoverable commands and mapped facts](docs/recoverable-messaging.md) for independent
effects, JetStream workers, repair and the standalone provisioning example.

## What it does

In cqrs-es, in-process query dispatch happens after the event is committed. If the process stops
between those operations, the event is stored but its read model can miss the update. With
cqrs-es-flow, Postgres copies each new event into `flow_log` in the same transaction that
commits the original event. A worker uses persisted checkpoints to resume processing after a
restart.

## Showcase: checkout with a payment window

A customer places an order, stock is reserved, and a payment arrives separately. The checkout
has to handle a payment that arrives early, release stock if the customer never pays, and show
the current status to the caller.

1. **Start on `OrderEvent::Placed`.** The worker starts a checkout workflow. Its first step sends
   `Reserve` to the order, then persists the payment window with the next step.
2. **Look up the payment and decide.** `AwaitPayment` reads the payment aggregate each time it
   runs, so it can find a payment that arrived before the workflow started. While the payment is
   open, `Next::poll` schedules another check. A captured or declined payment wakes that check
   early. A captured payment confirms the order. A decline or timeout releases the reservation
   and cancels it. See the [workflow and starter](examples/checkout/src/workflow.rs).
3. **Update and read the order summary.** An event handler writes to `order_summary` in the
   same transaction that advances its checkpoint. After placing an order, the caller passes
   the command receipt to `ask_after` to wait for that projection before reading it. See the
   [projection](examples/checkout/src/projection.rs) and [caller](examples/checkout/src/main.rs).
4. **Expire an order that stays open.** A separate deadline is scheduled when the order is placed
   and cancelled on confirmation or cancellation. If the workflow stalls and the order is still
   open after 24 hours, the deadline sends `Expire`. See the
   [deadline scheduler and owner](examples/checkout/src/deadline.rs).

The workflow declares its allowed transitions in Rust. The macro checks them at compile time,
and the worker persists the active step and its state so it can resume after a restart.

```rust,ignore
#[workflow(name = "checkout", workflow = CheckoutWorkflow)]
#[derive(Debug)]
pub enum Checkout {
    #[start]
    Reserve(Reserve) = AwaitPayment,
    #[sleeps]
    AwaitPayment(AwaitPayment) = AwaitPayment | Confirm | ReleaseReservation,
    Confirm(Confirm),
    #[compensating]
    ReleaseReservation { order_id: String, reason: String },
}
```

### Run it

With Rust 1.88 or later, run the demo from the repository root. The in-memory version advances a
test clock and prints the events for a paid order, an unpaid one, and one that only the 24-hour
deadline can finish.

```sh
cargo run -p checkout -- --mem
```

```text
order-a: Placed -> StockReserved -> Confirmed
order-b: Placed -> StockReserved -> Cancelled
order-c after 23 h: Placed
order-c after 24 h: Placed -> Expired
```

Run against PostgreSQL to see `ask_after` read each order summary after placement and the worker
project both final statuses. The demo uses the local Compose database by default and accepts a
`DATABASE_URL` override.

```sh
docker compose up -d --wait
cargo run -p checkout
```

Next, run `cargo run -p checkout --example recovery` without a database. The payment commits,
its response is lost, and the result broker goes offline. Watch the handler recover the capture
and replay the receipt. The [checkout walkthrough](examples/checkout/README.md#choose-a-level)
continues with PostgreSQL outbox repair, worker health, JetStream and two-primary checkout.

## Add it to a Postgres application

Use `cqrs-es-flow` for the worker and handlers and `postgres-es-flow` for the database backend.
Run `migrate` to create the Flow tables, then call `install_capture` on the table your
`postgres-es` event store writes to. The default options backfill existing events when you first
install capture. Build a worker with `PgFlowStore` and register your handlers, workflows, and
deadline owners as needed. Each handler's name identifies its checkpoint, so a new name starts
processing from the beginning of the captured log. See the
[Postgres setup guide](crates/postgres-es-flow/README.md#install) and
[checkout worker setup](examples/checkout/src/pg.rs).

## Crates

| Crate | Role |
|---|---|
| [`cqrs-es-flow`](crates/cqrs-es-flow) | Core traits, `Worker`, in-memory store (`MemFlowStore`), `WorkflowTest` harness |
| [`cqrs-es-flow-macros`](crates/cqrs-es-flow-macros) | Workflow, event handler, messaging, command and deadline macros (use them through `cqrs-es-flow`) |
| [`cqrs-es-flow-derive`](crates/cqrs-es-flow-derive) | Derives for `DomainEvent` and `Snapshot` |
| [`cqrs-es-flow-snapshot`](crates/cqrs-es-flow-snapshot) | Snapshot policy, `#[derive(Snapshot)]`, differential replay and an optional in-memory repository |
| [`postgres-es-flow`](crates/postgres-es-flow) | Postgres backend: capture trigger, gap-safe log reader, `PgFlowStore`, `PgTx` |
| [`nats-es-flow`](crates/nats-es-flow) | JetStream publisher and durable pull consumer for transactional messaging |
| [`examples/checkout`](examples/checkout) | The end-to-end example (not published) |

For implementation details, see the [architecture guide](docs/architecture.md).
The core crate also covers
[read-your-writes queries](crates/cqrs-es-flow/README.md#reading-your-writes).

## Transactional messaging

Derive `Message` on public payloads and `MessageRegistry` on an enum of contracts.
Map private events with `#[outbox]` and `#[publish]`, then dispatch incoming payloads
with `#[inbox]` and `#[consume]`.
The [messaging API](crates/cqrs-es-flow/src/messaging.rs) runs independently of the broker.
The [Postgres implementation](crates/postgres-es-flow/src/messaging.rs) stages publications
with a checkpoint and commits incoming effects with duplicate detection. The optional
[JetStream guide](crates/nats-es-flow/README.md) shows the whole path and how to add a transport.
These tables are separate from cross-shard workflow commands.

## Feature flags

The core `cqrs-es-flow` crate has these features.

| Feature | Default | Enables |
|---|---|---|
| `macros` | yes | Re-exports `workflow`, `event_handler`, `inbox`, `outbox`, and the `Message`, `MessageRegistry`, `Deadline`, `Command` and `DomainEvent` derives |
| `mem` | yes | `MemFlowStore` / `MemEventStore`, an in-memory backend for tests |
| `testing` | yes | `testing::WorkflowTest` (implies `mem`) |
| `conformance` | no | The backend conformance suite (`conformance_tests!`), for store authors |

`postgres-es-flow` has no features. Rust 1.88 or later (edition 2024). PostgreSQL 13 or later;
CI runs 13 through 17.

## Guarantees

* **Ordering.** Subscriptions process matching events from the captured log at least once, in log
  order. Postgres orders the log by transaction ID and position. Readers wait for older
  transactions to finish so a late commit cannot be skipped. The per-aggregate ordering guard
  parks a subscription if it detects a sequence violation.
* **Event handlers are exactly-once for their transactional writes.** The handler runs in the
  transaction that advances its checkpoint; either both commit or neither does. A handler that
  fails is retried with backoff and then parks its subscription. It never skips the event.
* **Workflow steps and deadline deliveries are at-least-once.** Flow's command helpers stamp a
  stable `flow.command_id` across retries. The Postgres command ledger, enabled by default,
  records the ID atomically with the command's events and rejects a second commit for the same
  aggregate while the entry is retained. Aggregates can report an effect that already happened
  using `AlreadyDone`. Use `StepCtx::command_id()` or `Elapsed::command_id()` as an idempotency key
  when calling an external service. See the
  [idempotency contract](crates/cqrs-es-flow/README.md#idempotency-contract).

## Operating constraints

* **Do not combine with postgres-es 0.5's snapshot store under concurrent writers.**
  `postgres_snapshot_cqrs` / `new_snapshot_store` misbehaves when commands run concurrently (two
  first snapshots both succeed and the aggregate loads diverging state; an update can commit its
  events and still report a conflict). That is independent of this crate, and the event log stays
  correct; use `postgres_cqrs` or `postgres_aggregate_cqrs`. Details in the [postgres-es-flow README](crates/postgres-es-flow/README.md#do-not-use-postgres-es-05s-snapshot-store-under-concurrent-writers).
* **NOTIFY is opt-in.** The default is polling with a lock-free peek (50 ms). In the design-phase
  spike (not the shipped code), a 2,800 tx/s polling run measured p50 12-23 ms and p99 70-84 ms
  delivery latency; under write contention (5.6k transactions, many primary-key retries) the same
  spike measured p99 133-193 ms. Treat these as indicative, not a guarantee. `NOTIFY` wakes
  consumers on commit but serializes commits cluster-wide and lowers write throughput by 30 to 75
  percent.
* **`handler_timeout`** (30 s by default) is a hard limit per event; **`batch_budget`** (5 s) is a
  soft limit per batch. A handler runs inside the checkpoint transaction, so a stalled one would hold
  the transaction's xid and, with it, the delivery horizon of every subscription. When one call exceeds
  `handler_timeout` (or errors or panics), the events before it are committed and a failed attempt is
  counted against that event. A slow but healthy handler is never failed for the batch's sake: when
  `batch_budget` is used up the worker commits what it handled and starts the next batch. On Postgres a
  call stuck in a database statement is also cut off on the server (`pg_cancel_backend`, plus
  `statement_timeout` as a backstop). For slow work, start a workflow instead.
* **The xmin horizon.** Delivery latency is bounded by the oldest transaction holding an xid
  *anywhere in the Postgres cluster*: a forgotten idle-in-transaction session, a long migration
  or a prepared transaction hides every newer event until it ends. Monitor
  `max(age(backend_xid)) FROM pg_stat_activity` and `pg_prepared_xacts`, and set
  `idle_in_transaction_session_timeout`.
* Size the pool for `subscriptions + writers + 1`: each running subscription holds one connection
  while it processes a batch.

* **Retention and backups.** `flow_log` keeps a second copy of event payloads and metadata,
  including any personal data. The Postgres backend provides per-aggregate erasure, in-place
  log tombstones, and pruning for aged command IDs and finished workflow instances. Plan for
  capture and log ordering when restoring a database. See
  [Retention and erasure](crates/postgres-es-flow/README.md#retention-and-erasure) and
  [Backups and restores](crates/postgres-es-flow/README.md#backups-and-restores).

More in [postgres-es-flow's operations section](crates/postgres-es-flow/README.md#operations).

## Naming and storage

The Rust API says *workflow*, *event handler* and *worker*. **Storage keeps the older words on
purpose**, so databases and dashboards from before the rename keep working: the table is
`flow_sagas`, instance JSON and command metadata use `saga` keys (`flow.saga`), and the metrics are
`flow_saga_steps_total`, `flow_saga_step_duration_seconds` and `flow_react_failures_total`.
Keep your existing `name` values when you move to `#[workflow]` / `#[event_handler]`: they are the
stored identity of instances and checkpoints.

## Status

Pre-1.0: this is the 0.1 release line and the API may still change in 0.x releases. The Postgres
backend has integration tests that CI runs against PostgreSQL 13 through 17 (concurrent writers,
retry and failure paths, fenced failures, the ordering guard); the in-memory backend has its own
test suite. See the [changelog](CHANGELOG.md).

## Development

For long event streams, enable the `snapshot` feature on `postgres-es-flow` and derive
`Snapshot` from `cqrs-es-flow-snapshot`. The [runnable example](crates/postgres-es-flow/examples/snapshots.rs)
shows how to provision the table, replace or discard a snapshot and switch back to event-only
replay. See [design 0003](docs/design/0003-aggregate-snapshots.md) for the contract and
[benchmark results](BENCHMARKS.md) for measured trade-offs.

```sh
docker compose up -d                       # Postgres 16 (PG_VERSION=13|14|15|17 to switch)
export DATABASE_URL=postgres://flow:flow@localhost:5432/flow
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option. Unless you explicitly state otherwise, any
contribution intentionally submitted for inclusion in this project, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or conditions.
