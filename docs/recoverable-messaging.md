# Recoverable commands and mapped facts

Use the transactional inbox when the reservation and business write can share a database
transaction. Use a recoverable command when an effect commits independently. Examples
include an event-store append and a call to a provisioning service. An expired lease can
allow two executions. The remote operation needs an idempotency key or durable evidence
that the handler can look up. There is no exactly-once external I/O guarantee.

## Run the standalone example

Start **empty, disposable** PostgreSQL and JetStream instances. The example creates tables,
an application stream called DEMO and a durable pull consumer. It deliberately leaves them
available for inspection. Discard both instances when done.

```sh
export DATABASE_URL=postgres://flow:flow@127.0.0.1:5432/flow
export NATS_URL=nats://127.0.0.1:4222
cargo run --locked -p cqrs-es-flow-runtime --example workspaces
```

[The example](../crates/cqrs-es-flow-runtime/examples/workspaces.rs) commits workspace
provisioning on a separate connection. The first run deliberately panics after commit.
The panic hook prints a diagnostic. The driver catches it. The next run finds the effect
and deliberately loses its lease. The third run publishes the recovered answer. The
example checks a requested replay, an outage that requires dead-letter redrive, a repaired
mapping, a drained outbox and cancellation. A successful process exits with code zero.

For a small filesystem-only rehearsal run
`cargo run -p cqrs-es-flow --example recoverable`.

## Start a service

1. Provision subjects, permissions, streams, retention, durable consumers and credentials
   outside the driver. Set individual explicit acknowledgements and allow at least the
   configured delivery budget. Use a concrete filter for each command.
2. Run `postgres_es_flow::messaging::migrate_commands` explicitly. The transactional
   inbox and combined legacy DDL do not install the new tables. Use `Commands::new`
   to verify the default tables or `Commands::open` with two plain lowercase identifiers
   for pre-provisioned equivalents. The managed store preserves raw answer bytes. JSONB
   tables preserve JSON values and may normalize their encoding.
3. For mapped facts install the event log, outbox and violation migrations. The violations
   component advances to version 2. Outbox version 1 stays readable by existing relays.
   Upgrade the violation writer before running the new repair operator.
4. Choose a protocol and an admission policy. `JsonProtocol<C,R,NS>` validates typed
   envelopes and sorts payload keys recursively. A custom protocol must supply the exact
   command bytes. Changing those bytes, the UUID namespace or routes changes identity.
   The raw delivery hash always covers unmodified bytes. Broker replay metadata is separate.
5. Implement `CommandHandler`. Use a stable business key per command kind. Return an
   earlier terminal response from `recover` or return None only when a repeat is safe.
   Pending releases the lease and clears consecutive failures. Transient errors use
   registered labels. A definite failure is a terminal response. Do not put payloads,
   identifiers or credentials in error labels or panic messages.
6. Implement `Probe` to read optional message and lock keys cheaply. The probe is advisory.
   The protocol validates the delivery and admission checks source authority. The wrapper
   runs before claim on every delivery, including replay. It can refuse an operation without
   polling the claim. Use the same lease owner for application locks, recovery and execution.
   A wrapper must release locks on return and tolerate cancellation via expiry.
7. Register commands and side tasks with `Workers`. Pass a preflight future that calls
   `Durable::verify` for the exact route before starting any job. Share one Gate among
   drivers that serialize the same keys. Use the driver's bare loop only when the handler
   owns settlement. A bare terminal request without an archive is parked.
8. Schedule `Settings::results` and one `Settings::relay` per shared registry. Subscribe
   each PostgreSQL `Publication` as an event handler on the existing worker. Clone the
   same Facts definition for each mapping. Keep subscription names, event ids and fact
   order stable. A custom Codec can encode the per-fact occurrence time from SourceEvent.
   The default JSON envelope omits source event metadata.
9. On shutdown cancel the parent token. The driver stops fetching and drains active work.
   The default supervisor gives cancelled jobs 30 seconds. Jobs in a group stop together
   on failure. Independent jobs continue. A custom supervisor can poll these futures directly.

## Policies and operations

| Setting | Default |
| --- | --- |
| Lease and deferral | 60 s and 5 s |
| Transient budget | 5 consecutive failures, 2 s doubling up to 60 s |
| Malformed delivery | 5 s delay, archive on delivery 5 |
| Pull | 4 concurrent, maximum 64, 5 s expiry, stop after 5 failed fetches |
| Keep-alive | Minimum of ack wait / 3, lease / 3 and 10 s. Renewal bounded by 2 s |
| Handler failure, standby, unconfirmed poison, failed archive | 5 s, 30 s, 60 s, 5 s |
| Result sweep | 128 rows every 5 s |
| Relay | 60 s lease, 1 s idle, 1 to 300 s with 20% jitter and unlimited retries |
| Retention | Disabled. Optional daily purge in batches of 1,000 published facts |

The driver uses plain acknowledgements. Stored results survive failed publication.
Resends and explicit replays require broker confirmation. Keep result deduplication
enabled downstream because concurrent sweeps and lost acknowledgements can repeat a
publication. A repeated message id requires identical raw bytes. A new id with the same
business key must match command hash, source, route and schema. An unfinished original
retains its own lease. A resend cannot take it over.

Use `inspect` and `counts` for command operations. Restrict access to stored replies.
Only confirmed poisoned rows permit raw archive copies. Keep replay data in a restricted
stream. Configure discard-new on bounded archives. Pass the original redrive generation
and expected safe code to `redrive`. Reuse that generation after an interrupted publish.
Max-delivery recovery requires a captured advisory and an intact WorkQueue original.
Acknowledge the advisory only on successful recovery or an already removed original.

Use `ViolationStore::list` and `Publication::resolve` with a bounded operator reason.
Repair locks the row, reloads the source, validates all facts and stages them atomically.
A store with incomplete history must return Unknown for a missing successor. The fallback
scans later events in order, excluding open and dismissed violations of that subscription.
A later fact or erased event blocks ordered repair. Dismissal records a decision without
publishing. Do not purge unpublished facts. Retain the command ledger, evidence, log and
archive for the entire replay and repair horizon required by your application.

## Monitor a worker

Keep one `cqrs_es_flow_runtime::StallTracker` per worker. Feed it a full poll from
`postgres_es_flow::messaging::subscription_health` with a positive backlog cap.
The sample type is shared with `cqrs_es_flow::messaging::health`. Other adapters
can populate it directly. No PostgreSQL dependency is required by the runtime.

```rust
use cqrs_es_flow_runtime::StallTracker;
use postgres_es_flow::messaging::subscription_health;
use std::time::{Duration, Instant};

// Construct once outside the polling loop.
let mut tracker = StallTracker::new(Duration::from_secs(90));

// At each successful poll, using the worker's registered names.
let sample = subscription_health(&pool, &names, 100_001).await?;
let report = tracker.assess(&sample, Instant::now());
```

A subscription stalls only when its checkpoint is unchanged for **longer** than
the bound while it has a backlog. Allow for handler timeout, batch budget and
polling interval. Progress in either cursor field resets the timer. Parking takes
precedence over backoff. Both clear the timer, as do an empty backlog and removal
from the worker. A failed poll should skip assessment. Passing an empty slice tells
the tracker that the worker has no subscriptions. The application decides when to
alert, suppress a heartbeat or fail readiness.

## Observe publication

Keep `Samples` for command gauges. Use `refresh_publications` for age and open
violations alone. For a detailed report, use one `OutboxSamples` per store and
observer, and call `samples.refresh(&store, &observer).await?` on each poll.
These types are re-exported by `cqrs_es_flow_runtime`.

`PgMessaging` implements `OutboxHealth::snapshot` on the standard outbox and
violation tables. A single statement reads all unpublished rows, including leased
and delayed work, and groups retained and unresolved violations by reason.
Custom stores should supply an equally consistent snapshot and use bounded
reason codes. An empty outbox reports zero age. A successful refresh emits
zero for vanished reasons. A failed read emits nothing.

The default `Metrics` observer publishes these additional signals. Existing
`Observe` implementations can override the three optional callbacks.

| Metric | Meaning | Callback |
| --- | --- | --- |
| `flow_outbox_unpublished` | Pending rows | `unpublished` |
| `flow_violations_recorded` | Retained rows by reason | `violations` |
| `flow_violations_open_by_reason` | Unresolved rows by reason | `violations` |
| `flow_publish_failures_total` | Failed broker calls in this process | `publish_failed` |

Read the database gauges once per logical store when aggregating replicas.
The runtime relay uses `publish_one_observed`. It counts a failed broker call
even if recording its retry fails. A lease claim or malformed row alone does
not count. The original `publish_one` remains available without observation.

## Check a custom adapter

Enable `conformance` on `cqrs-es-flow` in your test dependencies. Use disposable
stores only. The fixtures reset data, expire leases and remove published rows.
The command cases intentionally catch panics to simulate crashes and require
a test profile with unwinding enabled.

1. Implement `cqrs_es_flow::conformance::messaging::CommandFixture` for a store
   implementing `Commit`. Give each case an empty inbox and violation history.
   Advance lease and retry deadlines without sleeping. Call `commands(&mut fixture).await`
   to exercise all four scenarios. See the [memory fixture](../crates/cqrs-es-flow/tests/recoverable.rs)
   and [PostgreSQL fixture](../crates/postgres-es-flow/tests/messaging_conformance.rs).
2. Implement `PublicationFixture` around a real two-fact ordered mapping and its
   violation store. Run `transactional_publication` on a fresh log with one event,
   then `ordered_repair` on a separate log with two events for the same aggregate.
   The [PostgreSQL example](../crates/postgres-es-flow/tests/publication.rs) shows
   how to induce a conflict and purge published rows without losing the source.
3. Keep application-specific envelope, admission, transport and schema tests.
   The core fixtures exercise store semantics using synthetic contracts.
