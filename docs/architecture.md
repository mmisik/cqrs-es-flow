# Architecture

This is the design as released in 0.1. The [runtime notes](notes/runtime.md) describe the detailed
semantics backends must match. For usage, start with the [README](../README.md) and the
[checkout example](../examples/checkout).

## The gap

`CqrsFramework::execute_with_metadata` commits events in the store's transaction and then calls
each `Query::dispatch` in-process. Nothing durable links the two. A crash after the commit drops
the reaction. cqrs-es-flow closes the gap below cqrs-es:

```
command ──► postgres-es commit (tx) ──► events ──AFTER INSERT trigger──► flow_log (same tx)
                                                                          │ (NOTIFY flow_log, opt-in)
            ┌─────────────────────────────────────────────────────────────┘
            ▼
  subscription "X": BEGIN; lock flow_checkpoints[X]; read batch (tx < xmin horizon);
                    handler.handle(FlowTx, event) …; advance checkpoint; COMMIT
            │ writes: start workflow, schedule/cancel deadline, update projection
            ▼
  due queue (SKIP LOCKED, database clock): flow_sagas (ready / waiting / expired lease)
                                           flow_deadlines (scheduled / expired lease)
            ▼
  workflow step / deadline delivery ──► commands (deterministic command id) ──► back to the top
```

The aggregates, the command side and the postgres-es tables are untouched. The only schema added
to the application's database is the `flow_*` tables and one trigger on the events table.

## Crates

| Crate | Role |
|---|---|
| `cqrs-es-flow` | Storage-agnostic traits, `Worker`, `MemFlowStore`, `WorkflowTest` |
| `cqrs-es-flow-derive` | `#[derive(DomainEvent)]`; standalone, no flow dependency |
| `cqrs-es-flow-macros` | `#[workflow]`, `#[event_handler]`, `#[derive(Deadline)]`, `#[derive(Command)]`; sugar over public traits only |
| `postgres-es-flow` | `flow_*` schema, trigger installer, gap-safe reader, `PgFlowStore`, `PgTx` |

## Core contracts

* `Worker` runs subscriptions and claims workflow steps and deadlines. It manages leases, retries,
  timeouts, panic isolation and concurrency for all backends. `run(token)` serves until the token
  is cancelled (in-flight items finish or hit their timeout); `run_once` drains everything due at
  the clock's current time, for tests.
* A subscription is a named consumer with a durable checkpoint and retry state. Workers running the
  same subscription share its checkpoint.
* `EventHandler` and `TypedEventHandler<A>` provide the `handle` callback, which the worker calls
  inside the checkpoint transaction. `FlowTx` offers `spawn::<W>()`, `deadlines().schedule/cancel`,
  and `backend::<PgTx>()` for projection rows.
* `Workflow`: `step(ctx, state, wake) -> Next<State>`; `WorkflowState` maps the state enum to the
  persisted `(step, state)` pair (only the current step's fields are stored).
* `State<S>`: typestate step with `type Next` (allowed targets), `type Wake` (`Ticked` or
  `Awaiting<E>`) and `step(self, workflow, ctx, wake)`. `workflow::dispatch` lifts it into
  `Workflow::step`. `step` also receives `&S`, the workflow value that holds its services.
* `State::wake_on(&self) -> Option<AwaitSpec>` (default `None`): an event that is only a *hint* to
  run a timer-entered state sooner (below).
* `Next`: `go`, `sleep`/`until` (target must be `Sleeps`), `poll(self, every)` (a sleep back into
  the same state: the default way to wait for others), `await_event` (target must be `Awaits`;
  only for an event the step itself causes), `done`, `fail`.
* `WorkflowStarter` starts instances from events inside the checkpoint transaction; the instance id
  is derived from the event, so a replay cannot start it twice.
* `Deadline` (payload, `KIND`) + `DeadlineOwner` (`elapsed -> Outcome`), `DeadlineKey<D>`,
  `stable_deadline_id` (frozen namespace), `CommandDeadline` for the one-command case.
* `store::FlowStore` / `SubscriptionTx`: the backend SPI. Every fenced write takes a `Claim`.
  The read side for operator tooling is on the same SPI: `list_instances` (filtered, keyset-paged
  listings), `instance_view` (one instance with state, wake kind and bounded history) and
  `instance_summary` (per-status counts per workflow) — plain reads that never take a lock the
  worker needs, with payloads (step states, wake values, history detail) kept out of listings by
  default.

## The log and the delivery horizon (Postgres)

* An `AFTER INSERT` trigger copies each event into `flow_log` in the writer's transaction, adding
  the writer's `xid8` (`tx`) and a `bigserial` `position`.
* Readers take `(tx, position)` order and only rows with
  `tx < pg_snapshot_xmin(pg_current_snapshot())`: events of transactions older than the oldest one
  still running. A transaction that commits late is therefore never skipped. The price is that
  delivery latency is bounded by the oldest transaction holding an xid anywhere in the cluster.
* `(tx, position)` is xid-assignment order. Stock postgres-es assigns the xid at the event insert,
  after loading the aggregate, so per-aggregate order holds. The reader also checks that sequences
  increase per aggregate and **parks the subscription** on a violation instead of reordering
  (`FlowError::OrderingViolation`). `strict_order` makes writers that already hold an xid retry
  instead.
* Idle polling uses a lock-free peek (an index-only scan), so an idle subscription burns no xid and
  takes no lock. `NOTIFY` is opt-in because every notifying transaction serializes commits.

## Subscriptions and failures

* One batch is one transaction: the subscription's `flow_checkpoints` row is locked
  (`FOR UPDATE SKIP LOCKED`), the batch is read, the handler's writes and the checkpoint advance
  commit together. Two workers on one subscription never overlap; the loser sees "contended".
* **Failures are fenced.** A failed attempt is recorded with the checkpoint the worker observed,
  under the row lock. If the checkpoint has moved (another worker advanced it), the store returns
  `FailureOutcome::Stale` and nothing changes, so a slow worker cannot delay or park a subscription
  that has moved on (`flow_subscription_stale_failures_total`). The attempt count, backoff and the
  park decision are computed inside the lock.
* On an error at event `k` of a batch the worker abandons the transaction, replays events before
  `k` in a fresh one and commits them, then records the failure, so the failure counter always
  describes the event after the checkpoint. After the retry budget the subscription parks; an
  operator resumes it (`Worker::control().resume_subscription`).
* **`SubscriptionTx::rollback`** rolls back and releases the checkpoint lock *before returning*.
  Dropping a transaction also rolls back, but sqlx finishes that in the background, so the lock
  could outlive the drop and the next `begin_subscription` would see the subscription as busy.
  The worker calls `rollback` on every abandoned batch.
* **`handler_timeout`** (default 30 s) bounds a whole batch. A handler holds the checkpoint
  transaction, and with it an xid and so the xmin horizon of every subscription; on expiry the
  handler future is dropped, the transaction rolls back and a failed attempt is recorded.

## Waiting for others: polls, hints and the wait boundary

**The default pattern is to look first and poll.** A step that waits for something others produce
(a payment, a signature) checks the current state, and either moves on or returns
`Next::poll(self, every)`. An event is only a *hint*: `State::wake_on` names it, the store arms it
with the timer, and a match makes the instance due now (`Wake::Nudged`, no payload, state
untouched). A missed hint costs latency, at most `every`, never correctness. The state lists itself
among its `#[workflow]` targets and is `#[sleeps]`. Each round is a new logical transition; a round
that returns the same step with the same state writes no history and bumps `polls`. The hint
reuses the machinery below (boundary, lock order, catch-up scan), as a `flow_waits` row of kind
`hint`.

`Next::await_event` is for **an event your own step causes** (the reply to a command it sent), which
cannot precede the step. For events others produce it would miss anything committed before the
arming step's first claim, which is what the boundary below means.

### Waits and the wait boundary

A workflow instance is a row (`flow_sagas`) with its current step and that step's state. `step`
returns a `Next`; the store records the transition and the next due time atomically
(`finish_step`, fenced by a claim token).

An `await_event` step stores a wait row and is woken by the built-in `flow.waits` subscription
when a matching event arrives, or by `claim_due` when the wait's `until` passes
(`Wake::WaitExpired`). Arming a wait must neither lose events nor wake on old ones. A step
typically sends the command that produces the awaited event *before* it returns, and the matcher
may see that event before the wait row exists.

Every logical transition therefore has one **event boundary**, captured at its first claim and
stored with the instance. On Postgres it is a `pg_snapshot` (`flow_sagas.claim_snapshot`); an event
is *after* the boundary iff its transaction is not visible in that snapshot
(`NOT pg_visible_in_snapshot(tx, snap)`). That is exact even for events that committed before the
claim but are still hidden above the xmin horizon, which a "highest readable position" boundary
would get wrong. The wait row copies the boundary (`flow_waits.after_snapshot`), and both the
catch-up scan at arm time and the live matcher use it. The boundary is kept across retries, lease
recovery and operator retry of the same transition, and cleared when the transition completes. The
consequence: **an await sees events committed after the first claim of the step that armed it**, not
events from before it. (In memory the boundary is the log position.) The exact rules are in
[the runtime notes](notes/runtime.md).

## Deadlines

A deadline is a row keyed by `(kind, owner type, owner id, slot)` with a generation. Scheduling an
existing key reschedules it and bumps the generation; cancelling removes it from the queue. A
delivery carries its generation, and finishing a delivery whose generation or status has moved on
is a recorded no-op (`deadline.stale_delivery`), so a stale delivery cannot act. The owner stays
authoritative: it can answer `Applied`, `Stale` or `Reschedule(time)`. Scheduling and cancelling
happen inside a handler's transaction, so they commit with the event that caused them.

## The due queue

One queue serves workflow steps, expired waits and deadline deliveries: oldest due time first,
`FOR UPDATE SKIP LOCKED`, due times compared against the database clock (the worker's clock only
in tests, `PgFlowStoreOptions::use_worker_clock`). A claim takes a lease and increments the attempt
count. A worker that dies leaves an expired lease, which the next poll reclaims under a new token;
the old worker's late `finish_step` gets `ClaimLost`. Panics, timeouts and `StepError::Transient`
retry with backoff until the workflow's `RetryPolicy` is exhausted, then the instance fails and is
visible to operators (`Control::retry`, `advance`, `terminate`, `restart`), who find instances
through the store's query API (`list_instances`, `instance_view`, `instance_summary`).

## Ordering and delivery guarantees

* Every committed event is seen by every subscription at least once, in `(tx, position)` order.
* An event handler's transactional writes commit with its subscription checkpoint: exactly-once.
* Workflow steps and deadline deliveries are at-least-once. Commands carry `flow.command_id` (UUID
  v5 of the instance and transition, or the deadline id, generation and delivery round) and the receiving event
  store deduplicates them (next section).

## Idempotency contract

Direct dispatch (a step or deadline owner calls `CqrsFramework::execute_with_metadata`) is
at-least-once, and cqrs-es passes metadata to the store only after the aggregate handled the
command, so the aggregate cannot dedupe. The receiver's **event store** does, atomically with the
effect:

* Key: `(aggregate type, aggregate id, flow.command_id)`; only commands that carry the metadata
  and produced events are recorded; several events of one command are one entry.
* Postgres: the capture trigger (`dedupe_commands`, on by default)
  inserts the key into `flow_commands` in the events' transaction. A key already recorded by a
  *different* transaction raises SQLSTATE `FLW01` (message prefix `flow_duplicate_command:`; not
  23505, which postgres-es maps to a retryable `AggregateConflict`); the commit rolls back whole.
  Concurrent duplicates serialize on the unique index; a rolled-back first writer releases the key.
  Same-transaction repeats (multi-event commands) pass.
* `MemEventStore` implements the same semantics with an in-memory set under the commit lock.
* Recognition is backend-agnostic: `cqrs_es_flow::is_duplicate_command(&AggregateError<E>)` looks
  for `DuplicateCommand` in the `UnexpectedError` source chain or the marker
  `flow_duplicate_command` in its text. `execute_command` / `StepCtx::execute` return
  `Executed::Duplicate`; `CommandDeadline` maps it to `Outcome::Applied`.
* The aggregate can also say "already done" itself: a `UserError` whose source chain carries
  `cqrs_es_flow::AlreadyDone` (as the error, or under a variant via `#[from]` / `#[source]`) is
  classified by the same stamped sends as `Executed::Duplicate` (`is_already_done` recognises
  it), so a strict aggregate's replay — a crash after the effect came from some other send, an
  operator restart with a fresh command id — satisfies the step instead of failing the
  workflow. A rejection without the marker stays a domain error: make commands steps send
  idempotent by state, or mark the "already done" rejections.
* Not covered: external side effects (use the ids as idempotency keys), commands without the
  metadata, commands that produced no events the first time, commits before installation, and a
  repeat the aggregate rejects **without** the `AlreadyDone` marker (that is a genuine domain
  error). No outbox: see the ADR addendum.

## Testing

* `MemFlowStore` + `MemEventStore` + `ManualClock` + `Worker::run_once` run a whole checkout
  deterministically, with no database and no waiting. `WorkflowTest` runs one step.
* The Postgres tests run the real `PgFlowStore` and the real `Worker` (there is no store wrapper
  or stub in between) against a live database, one throwaway database per test.
* One store-agnostic conformance suite (`cqrs_es_flow::conformance`, feature `conformance`) encodes
  the `FlowStore` contract as 85 checks (subscriptions, workflows, waits and the boundary,
  polls and wake-up hints, deadlines, operators, log positions, command dedupe, instance
  queries). `conformance_tests!` expands it against a backend's
  `Harness`; both `MemFlowStore` and `PgFlowStore` run it, and a third-party backend can too.
  Backend-specific tests (query plans, trigger install, xmin hazards, the 10k-event gate,
  concurrency) stay next to their backend.
* `examples/checkout` keeps all of it honest in CI.

## Naming and persisted identifiers

The Rust API uses `EventHandler`, `Worker`, and `Workflow` in place of `Reactor`, `FlowRuntime`, and
`Saga`. A saga is a workflow with compensating steps. Keep the existing `name` values when migrating
to `#[event_handler]` and `#[workflow]` so subscriptions keep their checkpoints and workflows keep
their instance identities. Preserve any explicit step tags when moving to `#[workflow(tag = "...")]`.

For storage and telemetry compatibility, the PostgreSQL schema still uses `flow_sagas` and its `saga`
column. Instance JSON, history entries, command metadata (`flow.saga`) and metrics retain their
existing keys (`flow_saga_steps_total`, `flow_saga_step_duration_seconds`,
`flow_react_failures_total`).

## Inspiration

cqrs-es (repo layout, `persistence/` split), disintegrate (macros behind a feature, listener
feature, docker-compose), apalis (repo hygiene: deny, clippy config), mire (xid8 cursor, xid8 as
text in sqlx, fenced transactional checkpoint), Oskar Dudycz's outbox-ordering article (reader
query), Commanded EventStore (per-stream partitioning, post-0.1).
