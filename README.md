# cqrs-es-flow

Durable event handlers, workflows with timers, and deadlines for
[cqrs-es](https://crates.io/crates/cqrs-es) 0.5, built only on its public API (no fork), with a
Postgres backend that sits next to stock [postgres-es](https://crates.io/crates/postgres-es) 0.5.

## Why

cqrs-es commits events in the event store's transaction and *then* dispatches them to queries
in-process, best effort. Nothing durable links the two: a crash, a deploy or an error between the
commit and the dispatch drops the reaction, and nothing notices. Read models drift, "payment
captured" never confirms the order, and a timer set in memory is gone after a restart.

cqrs-es-flow closes that gap below cqrs-es. The backend copies every committed event into a global
log **in the writer's transaction** (on Postgres, a trigger on the postgres-es `events` table), and
everything else reads that log through a durable, transactional checkpoint:

* **Event handlers**: a callback that runs in the same transaction as its checkpoint, so its
  database writes (a projection row, a scheduled deadline, a started workflow) happen exactly once.
* **Workflows**: durable state machines. A step can poll for what others do (an event makes it
  look sooner), sleep, send commands and compensate. They survive restarts and run on any worker.
* **Deadlines**: "call this owner at time T", rescheduled and cancelled in the same transaction
  as the event that caused them, with generations so a stale delivery is a no-op.

The aggregates and the command side stay exactly as they are.

## Quick start

On a Postgres that already holds your postgres-es `events` table, this runs a handler that
writes one audit row per event, in the checkpoint transaction. (Create the `audit` table in your
own migrations.)

```rust,no_run
use cqrs_es_flow::prelude::*;
use postgres_es_flow::{CaptureOptions, PgFlowStore, PgTx, install_capture, migrate};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

struct Audit;

impl EventHandler for Audit {
    // Stable: it names the subscription's checkpoint. Renaming it replays the log.
    const NAME: &'static str = "audit";

    fn filter(&self) -> Filter {
        Filter::all()
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        // The checkpoint transaction. This write commits with the checkpoint, or not at all.
        let pg = tx.backend::<PgTx>().expect("running on Postgres");
        sqlx::query("INSERT INTO audit (aggregate_type, aggregate_id, sequence) VALUES ($1, $2, $3)")
            .bind(&event.aggregate_type)
            .bind(&event.aggregate_id)
            .bind(i64::try_from(event.sequence).unwrap_or(i64::MAX))
            .execute(pg.sqlx())
            .await
            .map_err(EventHandlerError::other)?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;

    migrate(&pool).await?; // flow_log, checkpoints, workflow and deadline tables
    install_capture(&pool, "events", CaptureOptions::default()).await?; // the trigger

    let worker = Worker::builder(PgFlowStore::new(pool)).event_handler(Audit).build()?;
    worker.run(CancellationToken::new()).await?; // until the token is cancelled
    Ok(())
}
```

Workflows, deadlines and testing without a database are in the
[**checkout example**](examples/checkout): a Postgres checkout that reserves stock, waits for a
payment with a timeout, confirms or compensates, keeps a read model in the checkpoint
transaction and expires stale orders with a deadline.

```sh
docker compose up -d
cargo run -p checkout
```

## Crates

| Crate | |
|---|---|
| [`cqrs-es-flow`](crates/cqrs-es-flow) | Core traits, `Worker`, in-memory store (`MemFlowStore`), `WorkflowTest` harness |
| [`cqrs-es-flow-macros`](crates/cqrs-es-flow-macros) | `#[workflow]`, `#[event_handler]`, `#[derive(Deadline)]`, `#[derive(Command)]` (use them through `cqrs-es-flow`) |
| [`cqrs-es-flow-derive`](crates/cqrs-es-flow-derive) | `#[derive(DomainEvent)]` (use it through `cqrs-es-flow`; no flow dependency) |
| [`postgres-es-flow`](crates/postgres-es-flow) | Postgres backend: capture trigger, gap-safe log reader, `PgFlowStore`, `PgTx` |
| [`examples/checkout`](examples/checkout) | The end-to-end example (not published) |

See the [architecture guide](docs/architecture.md) and the [runtime notes](docs/notes/runtime.md)
for the design and backend behavior.

## Feature flags

`cqrs-es-flow`:

| Feature | Default | |
|---|---|---|
| `macros` | yes | Re-export the three macros |
| `mem` | yes | `MemFlowStore` / `MemEventStore`, an in-memory backend for tests |
| `testing` | yes | `testing::WorkflowTest` (implies `mem`) |
| `conformance` | no | The backend conformance suite (`conformance_tests!`), for store authors |

`postgres-es-flow` has no features. Rust 1.88 or later (edition 2024). PostgreSQL 13 or later;
CI runs 13 through 17.

## Guarantees

* **Ordering.** Every committed event is delivered to every subscription at least once, in log
  order, which is commit-assignment order: events of one aggregate arrive in sequence order. A
  reader never skips a transaction that commits late (it only reads rows older than the oldest
  running transaction). If an ordering violation is ever detected the subscription parks instead
  of delivering out of order.
* **Event handlers are exactly-once for their transactional writes.** The handler runs in the
  transaction that advances its checkpoint; either both commit or neither does. A handler that
  fails is retried with backoff and then parks its subscription. It never skips the event.
* **Workflow steps and deadline deliveries are at-least-once**, with an idempotency contract:
  every command a step or deadline sends carries a deterministic `flow.command_id`, and the
  receiving event store refuses a second commit of the same id, atomically with the effect.
  Postgres: the capture trigger's command ledger (`flow_commands`, on by default). So a command
  to an aggregate takes effect once even if the step runs twice. **External side effects**
  (emails, HTTP, payments) are not covered: use `StepCtx::command_id()` as their idempotency key.
  A strict aggregate that rejects a replay says so with `AlreadyDone` in its error, and such a
  rejection satisfies the send like a duplicate; a rejection without the marker stays a domain
  error. Read [the contract](crates/cqrs-es-flow/README.md#idempotency-contract) before relying on it.

## Operating constraints

* **Do not combine with postgres-es 0.5's snapshot store under concurrent writers.**
  `postgres_snapshot_cqrs` / `new_snapshot_store` misbehaves when commands run concurrently (two
  first snapshots both succeed and the aggregate loads diverging state; an update can commit its
  events and still report a conflict). That is independent of this crate, and the event log stays
  correct; use `postgres_cqrs` or `postgres_aggregate_cqrs`. Details in the [postgres-es-flow README](crates/postgres-es-flow#do-not-use-postgres-es-05s-snapshot-store-under-concurrent-writers).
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

* **`flow_log` is a second, permanent copy of every event's payload and metadata**, personal data
  included, and `flow_sagas` / `flow_history` keep workflow data. There are no pruning helpers in
  0.1 apart from `postgres_es_flow::forget_aggregate` (erases an aggregate's `flow_log` copy; also
  needed before re-using an aggregate id whose events were deleted). See
  [Retention and erasure](crates/postgres-es-flow#retention-and-erasure). A restore that runs with
  `session_replication_role = replica` skips the capture trigger; see
  [Restores and replication](crates/postgres-es-flow#restores-and-replication-session_replication_role--replica).

More in [postgres-es-flow's operations section](crates/postgres-es-flow#operations).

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
