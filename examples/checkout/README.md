# checkout

An end-to-end example for [cqrs-es-flow](../../README.md): a shop checkout on Postgres with stock
[postgres-es](https://crates.io/crates/postgres-es) 0.5. Not published; it exists to be read,
run, and to keep the documentation honest (CI runs its tests).

When an order is placed:

1. a **workflow** reserves stock, then looks at the payment: it confirms the order when the
   payment is captured, and cancels it as the compensating step if the payment is declined or the
   15 minutes run out. While the payment is open it polls (every 30 s), and a `Payment` event
   makes it look at once;
2. an **event handler** writes an `order_summary` read-model row, in the same transaction that
   advances its checkpoint (exactly once, unlike a cqrs-es `Query`);
3. a **deadline** expires any order still open after 24 hours, as a safety net.

```text
 Placed ──starter──► Reserve ──► AwaitPayment ──captured──► Confirm
                                  │      ▲
                                  │      └─ still open: poll again (a Payment event makes it sooner)
                                  └─ Declined / 15 min ─► ReleaseReservation (cancels the order)
```

## Run it

```sh
docker compose up -d                 # from the repository root: Postgres 16 on :5432
cargo run -p checkout                # uses DATABASE_URL, default postgres://flow:flow@localhost:5432/flow
```

The program places two orders, pays one, lets the other run out of its (shortened, 5 s) payment
window (the demo polls every second, so it is cancelled within a second of the window closing), and prints the read model once both are final:

```text
placed order-3f2a9c1b-paid
summary right after placing: order-3f2a9c1b-paid is placed (4200 cents for ada)
placed order-3f2a9c1b-unpaid
summary right after placing: order-3f2a9c1b-unpaid is placed (4200 cents for ada)
captured the payment of order-3f2a9c1b-paid; order-3f2a9c1b-unpaid is left to time out in 5s
order_summary: order-3f2a9c1b-paid is confirmed
order_summary: order-3f2a9c1b-unpaid is cancelled
```

Flags: `--serve` keeps the worker running after the scenario until Ctrl-C. Ctrl-C at any time
cancels the worker's token and waits for in-flight steps to finish (graceful shutdown).

No database? `cargo run -p checkout -- --mem` runs the same checkout on `MemFlowStore` with a
`ManualClock`: the 16 minutes pass instantly. (cqrs-es's in-memory store prints a line per load
and store; that noise is upstream's.)

## Tests

```sh
export DATABASE_URL=postgres://flow:flow@localhost:5432/flow
cargo test -p checkout
```

| Test | What it shows |
|---|---|
| `src/workflow.rs` unit tests | `WorkflowTest`: one step at a time, with fake order and payment services (`expect_poll`, `expect_wake_on`). No store, no clock |
| `tests/mem.rs` | The whole checkout on `MemFlowStore` + `ManualClock`: paid, unpaid, declined, the deadline; a payment captured before the checkout ran; a payment event nudging a checkout that polls hourly; polling leaving no history. Deterministic, no database |
| `tests/postgres.rs` | The same on Postgres (each test gets a fresh database via `#[sqlx::test]`), plus `Worker::run` with graceful shutdown |

## Where to look

| File | |
|---|---|
| [`src/domain.rs`](src/domain.rs) | `Order` and `Payment`: cqrs-es aggregates. `OrderCommand` derives `Command` (its id is in every variant); `PaymentCommand` stays plain |
| [`src/workflow.rs`](src/workflow.rs) | `#[workflow]`, typestate steps, polling with `State::wake_on` as a hint, compensation |
| [`src/projection.rs`](src/projection.rs) | `#[event_handler]`, `FlowTx::backend::<PgTx>()`, a `QueryHandler` and `ask_after` (read-your-writes) |
| [`src/deadline.rs`](src/deadline.rs) | `#[derive(Deadline)]`, scheduling in a handler, `CommandDeadline::from_handle` |
| [`src/app.rs`](src/app.rs) | Registering everything on the worker |
| [`src/pg.rs`](src/pg.rs) | `migrate`, `install_capture`, building the worker |
| [`src/main.rs`](src/main.rs) | `Worker::run(token)` and Ctrl-C |

## Things the example does on purpose

* **Command ids.** Steps send commands with `StepCtx::send` through a `Handle<Order>` (so the
  workflow needs no generics and no port trait), and the expiry deadline with
  `CommandDeadline::from_handle`; both stamp a deterministic `flow.command_id`, so a command that is sent
  twice (a crash between the commit and the bookkeeping) is refused by the event store.
* **Idempotent aggregate commands.** The commands flow sends (`Reserve`, `Confirm`, `Cancel`,
  `Expire`) are no-ops when repeated in the state they lead to. The command-id check only helps
  for a command the aggregate would accept twice; a strict state machine would otherwise turn a
  harmless retry into a failed workflow.
* **External effects.** There are none. An email or a payment-provider call in a step would
  need an idempotency key: use `StepCtx::command_id()`.
* **Look first, then poll.** The payment is made by someone else (in a real system a webhook),
  possibly before the checkout exists, so `AwaitPayment` does not wait for an event: every round
  it loads the `Payment` aggregate and decides (`Confirm`, `ReleaseReservation`, or
  `Next::poll(self, ..)`). An event that already happened is simply found. `State::wake_on` names
  the `Payment` events as a hint so the next look happens at once; a missed hint only costs up to
  the poll interval. A step that waits with `Next::await_event` would miss a payment captured
  before it started (the example's regression tests show that). Keep `await_event` for an event
  the step itself causes, such as the reply to a command it sent.
* **Polling leaves no history.** A round that finds the payment still open returns the same state
  to the same step, so no history row is written; the instance counts the rounds in `polls`
  (see `tests/mem.rs`).
* **Names.** The public API says workflow, event handler and worker. Storage keeps the older
  vocabulary on purpose: the workflow table is `flow_sagas`, and `tests/postgres.rs` queries it.

## Local checkout on fixed shards

Run `python -B tests/topology/shards.py 16 --local-checkout` from the repository
root. [The test](tests/postgres/local.rs) builds a `PgApp::from_store` and
`shard_worker` per verified primary. Order and Payment share the same scoped
key, for example `gnorth/7/42`. Their aggregate types distinguish the streams.
The payment hint and lookup use that same key. Ordinary single-store workers
retain the `pay-` prefix. Keep one convention throughout a deployment.

## Two-primary checkout

From the repository root run `python tests/topology/shards.py 16 --checkout`
with Docker and the postgres:16-alpine image cached. The drill restarts
the two checkout primaries between [test phases](tests/split.rs). A third
primary exercises [destination isolation](tests/split/qualification.rs).
See the [recovery procedure](../../crates/postgres-es-flow/README.md#stopped-recovery-for-fixed-histories)
before restoring messaging data.
The ordinary checkout still runs entirely in one store.

[SplitCheckout](src/split.rs) reserves stock on A. Its next step writes
a charge request to the outbox and saves the expected message ID in
`Waiting`. B records a simulated billing event and its reply in one
transaction. The order and payment keys for local order `late` are
`gshop/1/late` and `gbilling/1/late`. A charge carries the cents as a JSON
number. A refund repeats the amount and identifies the original charge.
Billing checks the workflow, step, group pair, local ID, amount and charge
identity. A zero amount demonstrates refusal.

The home workflow checks replies once a second. If it sees success before
the deadline it persists `Confirm` before sending the local command. At
timeout it persists `Cancel` and releases stock. `Reconcile` keeps polling
while the charge is uncertain. A late success creates a separately keyed
refund. The workflow completes only after refund success or evidence
that no charge occurred. A refused refund needs manual reconciliation.

The [crash drill](tests/split.rs)
uses a manual home clock and the destination's database clock for admission.
It does not contact a payment provider. Register this workflow and starter
alone for these orders. The ordinary checkout and its expiry scheduler
would compete with the split workflow for the same orders.
