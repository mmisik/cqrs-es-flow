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

The default observer emits flow_* metrics. Use a custom Observe implementation for other
names. Keep Samples across refreshes and call refresh_publications for publisher gauges.
Successful refreshes clear vanished labels. A failed query must not clear an alert.
