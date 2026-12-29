# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The workspace libraries share a version and are released together.

## [Unreleased]

### Changed

* A closed write gate is checked before a command is decoded. A standby no longer
  archives commands that it cannot decode or authorize.
* `Publication::apply` includes the mapping or storage cause in its error, so
  `flow_checkpoints.last_error` explains a parked subscription. Repair still
  returns the safe reason only.

### Added

* Observer events for failed deliveries, lease renewals, progress acknowledgements,
  settlements and dead-letter archives.
* Subscription stall tracking with separate parked and retry reports.
* Outbox backlog, age and reason-level violation statistics with zero resets,
  and a relay callback for failed broker calls.
* Reusable recoverable command and publication checks under the `conformance` feature.

* Recoverable commands with application-defined recovery, fenced PostgreSQL leases,
  replay, result sweeps and opt-in command storage.
* JetStream durable verification, keyed workers, dead-letter recovery and redrive.
* Multi-fact mapping and transactional repair with version 2 violation history.
  The outbox remains at version 1.
* Optional worker supervision in the new `cqrs-es-flow-runtime` crate and a
  [standalone example](docs/recoverable-messaging.md).

* `postgres_es_flow::messaging` now migrates the outbox, inbox and violation
  records together or individually. Services can adopt existing tables in
  their own transaction and check the outbox with `verify_outbox`.
* [Transactional messaging](crates/nats-es-flow/README.md) adds broker-independent
  inbox, outbox and delivery traits, `Message` and `MessageRegistry` derives,
  `#[outbox]` and `#[inbox]` handlers, optional Postgres tables and a JetStream
  adapter in `nats-es-flow`. `#[outbox]` checks its registry at compile time and can
  record and skip malformed events with `malformed = record`.
* `ContractRegistry::with_codec` lets the outbox keep an application's
  [existing wire format](crates/nats-es-flow/README.md#keep-an-existing-wire-format).
  `Envelope::event` gives the codec the source aggregate, sequence, time and metadata.
  The default bytes are unchanged and the inbox accepts only the default format.
* `LogEvent::payload_as` deserializes the raw payload.

* [Transfer retirement](crates/postgres-es-flow/README.md#retiring-transfer-artifacts)
  adds a dry run, retention checks, retryable cleanup by transfer UUID and
  verification of a quiescent restore against independently retained evidence.

* [Repeated shared transfers](crates/postgres-es-flow/README.md#repeated-transfers)
  support stopped and online moves of one workflow group on a fixed pair.
  Message endpoints can separate and rejoin while preserving delivery evidence.
  After rollback, operators can start a fresh move at the same generation.
  Upgrade all coordinators together before using this retry path.
  Fresh shared guards are required.

* [Combined failure qualification](BENCHMARKS.md#storage-shards-and-recovery)
  exercises promotion, interrupted delivery and repeated online moves
  with workflows and messages. The report checks pending age across
  both primaries and reconciles final message and effect counts.

* [Online transfers](crates/postgres-es-flow/README.md#online-transfer-on-shared-primaries)
  keep the source writable during a resumable copy. Operators can bound
  retained images, batch size, transfer rate and cutover preparation time.

* [Stopped transfers](crates/postgres-es-flow/README.md#stopped-transfer-on-shared-primaries)
  can fence a group on shared primaries and resume an isolated copy with
  a verified manifest. Translation preserves event visibility, command
  deduplication and shared subscription coverage. Operators can roll back
  before grant or recover forward into a new ownership generation.

* [Ownership authority](crates/postgres-es-flow/README.md#ownership-authority-and-fencing)
  fences writes and claims for a dedicated pair of primaries. Two durable
  witnesses support recovery after interrupted publication or an older
  control backup. Data transfer remains separate.

* [Fixed placement](crates/postgres-es-flow/README.md#fixed-shard-routing)
  now supports a process connection budget, required snapshot checks,
  fenced maintenance and scoped operator actions and history pages.
  Reprovision the optional shard schema. Use the routed stream ID for waits
  and deadline owners. See the [local checkout](examples/checkout/README.md#local-checkout-on-fixed-shards).

* [Shard receipts](crates/postgres-es-flow/README.md#shard-receipts-and-combined-projections)
  expose ownership and history before resolution. Routed sends check live
  placement and incomplete capture. Preserve the canonical `s2:` wire string
  exactly when transporting a token.

* Nested shard targets and [combined queries](crates/postgres-es-flow/README.md#combined-queries-on-a-primary-or-standby)
  over multiple projections in one primary or physical standby snapshot.
  Exhaustive matches on `Target` must now handle `All`.

* Fixed shard imports now invalidate and replay one source after erasure
  or redaction. Use [guarded reads and recovery](crates/postgres-es-flow/README.md#erasure-and-recovery-of-combined-views)
  and reprovision the optional shard and combined schemas.

* Opt-in PostgreSQL [receipts across promotion](crates/postgres-es-flow/README.md#receipts-across-promotion)
  with an independent routing authority. Fixed shard receipts now require
  the `s2:` envelope. Reprovision the unreleased baseline for the new
  generation table.

* Online PostgreSQL projection publication and rollback with
  `PgViewHandler::publish_generation` and `PgFlowStore::projection_snapshot`.
  See the [generation guide](crates/postgres-es-flow/README.md#online-generation-switching).

* Opt-in cross-shard workflow commands with transactional outbox and inbox,
  durable replies and a two-primary checkout recovery example. Dispatch
  now limits concurrency per destination and stops after twelve claims.
  Inspect exhausted messages and grant individual retries with `pending`
  and `redrive`. Existing messaging installations need the
  [ledger upgrades](crates/postgres-es-flow/README.md#durable-commands-between-fixed-shards).
  After sending a remote command, operator retry preserves the decision.
  Restart, advance and termination are blocked. Stopped recovery verifies
  a separately retained inbox seal. Completed commands can be retired
  without making their identities reusable.
* Snapshot receivers can append events and update snapshots inside the inbox
  transaction with `PgSnapshotRepository::append_in_transaction`.
* Shard-scoped receipts, tokens and combined projection waits with transactional
  per-source cursors on the destination primary.
* Opt-in fixed PostgreSQL shard routing for new deployments, with scoped
  stream IDs, verified primaries and ownership checks on event writes.
* Opt-in PostgreSQL `reads::PgReadRouter` for relaxed and checkpoint-verified
  physical standby queries with deadline-bounded primary fallback.
  See the [replication drill](tests/topology/replica.py).

* PostgreSQL stream table [layout rehearsals](docs/design/0006-postgresql-partitioning-retention-archival.md#optional-consumer-ddl).
  Verification now rejects unsafe or incomplete hash trees, unsupported
  partition layouts and partitioned logs. The baseline keeps receipt
  checks on parent tables when PostgreSQL clones capture triggers.

* Opt-in `PgViewHandler::register_partitions` and matching Rust and SQL stream routing.
  Registration pins the event filter and projection revision.
  Multi-partition views now run with independent checkpoints, retries, parking,
  status and resume. Logical consistency waits and worker diagnostics use
  the minimum coverage of all active partitions. Idle partitions advance
  after checking the readable log for pending events.
* Opt-in aggregate snapshot policy crate `cqrs-es-flow-snapshot`, `#[derive(Snapshot)]` macro in
  `cqrs-es-flow-derive`, and `SnapshotEventStore` implementing `cqrs_es::EventStore` with
  differential tail replay, cache-miss fallback, bounded privacy-safe telemetry hooks, and
  in-memory repository support (`mem` feature).
* Optional `snapshot` feature on `postgres-es-flow` providing `PgSnapshotRepository`,
  `pg_snapshot_store` / `pg_snapshot_cqrs`, consumer-owned `SNAPSHOTS_DDL` (`aggregate_snapshots`
  keyed by `(aggregate_type, aggregate_id)`), `verify_snapshot_table`, and transaction-aware
  `discard_snapshot_in_transaction` / `force_replace_snapshot_in_transaction`. Event-only
  consumers can leave snapshots disabled.
* `WorkerBuilder::on_tick` observes completed live subscription and due-queue loop passes,
  with loop identity and outcomes for progress, idle, blocking, failures, and saturation.

### Changed

* `FlowStore::record_projection_failure` replaces `record_partition_failure`.
  Registered workers pass the complete definition even for count one.

* Squashed the PostgreSQL migrations into `0001_initial.sql`. Reprovision development
  databases created with the previous baseline before running `migrate` or `verify`.

### Fixed

* PostgreSQL write receipts reject partial capture of a multi-event write.
  Fenced retries also check the original command after later appends.
  Reprovision development databases to pick up the revised baseline.
* The PostgreSQL read router refuses local reads during logical restore.

* Require `serde_json` 1.0.157 or later to address RUSTSEC-2026-0649, RUSTSEC-2026-0650
  and RUSTSEC-2026-0659. The lockfile replaces the yanked Serde 1.0.229 packages with 1.0.230.
* PostgreSQL logical restores now prevent imported command transaction IDs from
  admitting duplicate events. Run
  `rebase_after_logical_restore` after every logical restore, even with no log work.

## [0.2.3] - 2026-12-03

### Added

* `postgres_es_flow::tombstone_aggregate` and `PgFlowStore::tombstone_aggregate` scrub an
  aggregate's `flow_log` payloads and metadata while keeping its sequence rows. Migration 0004
  adds the tombstone flag and function; migrations 0001–0003 remain unchanged.
* `LogEvent::erased` lets subscription workers advance over tombstoned rows without decoding or
  delivering them. Its constructors default to `false`; direct struct literals must set it.

## [0.2.2] - 2026-12-02

### Added

* `postgres_es_flow::erase_event_metadata` removes one subject-attribution key from matching
  `flow_log` metadata in place. The rows and their sequence positions remain, preserving the
  subscriptions' delivery feed.

### Fixed

* Flow errors and tracing omit aggregate ids and arbitrary handler error text that could carry
  subject-linked data.
* `install_capture` accepts a caller-owned transaction, allowing backfill and related cleanup
  to commit atomically.
* `install_capture` supports event tables whose payload and metadata columns are `jsonb`.

### Changed

* Migrations 0002 and 0003 add JSONB capture support and event-metadata erasure/error-text
  updates. Migration 0001 remains byte-identical; databases at 0.2.1 upgrade in place.

## [0.2.1] - 2026-12-02

### Added

* PostgreSQL workflow diagnostics and operator controls that can share the caller's
  transaction. Restarting a terminated workflow can create a child linked to its parent,
  and parked retries can be expedited in the same transaction.

### Changed

* Consolidated the PostgreSQL schema into `0001_initial.sql`, including capture verification,
  erasure, retention, and workflow diagnostic indexes. Reprovision development databases
  created with the earlier split migrations before running `migrate` or `verify`.
* Updated the main README to use the checkout workflow as its getting-started example.

## [0.1.6] - 2026-11-30

### Added

* Per-send command metadata on `Handle` and `StepCtx`, plus composable
  `Handle::and_metadata`: additional metadata overrides earlier hooks, reserved
  `flow.*` keys are scrubbed, and flow-owned identifiers are stamped last.
* Read-only Postgres schema inspection: `verify`, `status`, `SchemaDrift`,
  and `SchemaStatus`. Migration 0005 adds the capture-status SQL helper;
  the four previously shipped migrations remain unchanged.

* **Erasure across every flow table, and retention pruning** (migration 3,
  `0003_retention_and_erasure.sql`; closes the last §88.0 prerequisite of the
  cqrs-es-flow migration). An erasure ("right to be forgotten") used to reach only the
  `flow_log` copy; it now removes **every row one aggregate has in any flow table**, in the
  caller's transaction, so it is atomic with the caller's own deletion of the aggregate's
  events. The coverage of `flow_erase_aggregate(aggregate_type, aggregate_id)`: `flow_log`
  (payloads and metadata), `flow_waits` (armed waits and hints whose target is the aggregate),
  `flow_commands` (the ledger's ids for it), `flow_deadlines` (the deadlines the aggregate
  owns, payloads included) and the `flow_history` rows of those deadlines. It deliberately does
  not touch the events table, the workflow instances (below), `flow_view_rows`-owned
  projection rows, the checkpoints or anything outside the flow schema. From Rust:
  `postgres_es_flow::erase_aggregate(executor, type, id)` returns an `AggregateErasure` with
  the per-table counts (free function, works on the caller's transaction, plus a
  `PgFlowStore` method); `forget_aggregate` / `flow_forget_aggregate` keep their name,
  signature and `flow_log`-row return but run the same full erasure, so the capture conflict's
  remedy (`cqrs_es_flow::is_capture_conflict`) and the trigger's hint stay stable. New
  instance-side half: `flow_erase_instance(instance_id)` /
  `postgres_es_flow::erase_instance` deletes one workflow instance's `flow_sagas` row (state,
  wake, correlation id, last error), its `flow_waits` row and its `flow_history` rows — the
  minimal, explicit support for anonymising the instances that carried a subject's data.
  Mid-workflow semantics are documented and tested: a wait on the erased aggregate is deleted
  (the instance can never be woken by the erased events again) while the instance's own expiry
  still fires with `WaitExpired`; erasing a live instance drops it mid-flight (`ClaimLost`).
* **`postgres_es_flow::prune` / `prune_in_transaction`** (new `prune` module) with
  `PruneOptions` (`#[non_exhaustive]`, `Default` + `with_*`: `commands_older_than` 30 days,
  `finished_after` 90 days, `batch_size` 1,000, `max_batches` unbounded) and a bounded
  `PruneReport` (per-table counts, batches, `complete`). Removes `flow_commands` rows older
  than the configured age — **a pruned id can be accepted again**, the documented retention
  tradeoff (keep the age far above any retry window) — and finished instances
  (`completed`/`failed`/`cancelled`) past the audit-retention age together with their history
  and, defensively, any wait row. Each batch is one ctid-bounded `DELETE` statement
  (`flow_prune_commands_step` / `flow_prune_finished_instances_step` in migration 3, callable
  from raw SQL): on a pool every batch commits on its own, inside a transaction the pass is
  atomic; `max_batches` bounds a pass and `complete` reports whether it finished. Pruning
  cannot fight the Worker (finished instances are never claimed; a wait row cannot outlive its
  instance, so no live wait is touched — verified in tests) and a pruned database prunes again
  as a no-op. No built-in scheduler by design: drive it from a job runner; cadence documented
  in the README. New partial index `flow_sagas_finished` (the batch scan) and
  `flow_deadlines_owner` (the erasure's deadline branch). Tests:
  `crates/postgres-es-flow/tests/retention.rs` enumerates every flow table in the "no copy
  left" assertion, exercises erasure-then-recreate through `is_capture_conflict`, mid-workflow
  erasure, prune qualification/batching/no-op/transaction semantics. Semantics recorded in the
  README ("Retention and erasure") and `docs/notes/runtime.md` ("Erasure and retention").
* **Migration 4 (`0004_prune_locking.sql`)** — `flow_prune_finished_instances_step` redefined
  (same name, signature and return) so its batch SELECT takes `FOR NO KEY UPDATE` on the
  candidate rows (held through the deletes) and picks them `ORDER BY updated_at`; see the
  Fixed entry below for the operator-retry race this closes. Applied by `migrate`, shipped in
  `MIGRATIONS`, checksum pinned with 1–3.

* **`cqrs_es_flow::is_capture_conflict`** (new `erasure` module, with
  `CAPTURE_CONFLICT_MARKER` = `flow_capture_conflict:` and `CAPTURE_CONFLICT_SQLSTATE` =
  `FLW02`): recognises the capture trigger's refusal of an event whose
  `(aggregate_type, aggregate_id, sequence)` is still in `flow_log` — the aggregate's events
  were deleted (an erasure) without erasing the `flow_log` copy — in the
  `AggregateError::UnexpectedError` postgres-es returns, the way `is_duplicate_command`
  recognises `FLW01`. The refusal is deliberately not `23505` (which postgres-es turns into a
  retryable `AggregateConflict`): a retry loop cannot fix a stale copy, so an erasure workflow
  can now match the one error whose remedy is `flow_forget_aggregate` and a resend.
  `is_duplicate_command`'s marker prefix is mirrored on the trigger side: the `FLW02` message
  now starts with the stable `flow_capture_conflict:` marker (migration 2; previously
  `flow_log: ... is already in flow_log`). The semantics are documented in the `erasure`
  module docs and a new "The capture trigger's failure modes" section of
  `docs/notes/runtime.md`: the trigger never erases the stale rows itself — at that moment
  they are the last copy of the erased events; the caller erases them explicitly and sends
  again.

* **An instance query API** (`cqrs_es_flow::store`): operator tooling can finally enumerate,
  inspect and count workflow instances. `FlowStore::list_instances(filter)` lists envelopes
  (`InstanceMeta`) filtered by workflow name, status set and half-open created/updated windows,
  ordered `(created_at DESC, id DESC)` — stable, never shifting — and bounded by a mandatory
  server-side `LIMIT` (default 50, hard cap 500) with keyset paging through the page's
  `next_cursor` (`InstanceFilter::after`), never offset paging. `FlowStore::instance_view(id,
  options)` returns one instance's envelope, step state, wake *kind* and bounded recent history;
  `FlowStore::instance_summary(workflow)` returns per-status counts per workflow, ordered by
  workflow name. Privacy stance (strict by default): listings never carry step states or wake
  values, the view reports the wake as its kind string only, and history `detail` — error
  texts, operator reasons, actor names — is omitted (`detail = null`, the column not even read)
  unless `InstanceViewOptions::with_history_detail` is set. The three methods have failing
  defaults on `FlowStore` (like `latest_position`), are implemented by both `MemFlowStore` and
  `PgFlowStore` as plain lock-free reads of committed rows, and are covered by a new
  conformance group `queries` (both backends run it, so the Postgres SQL and the shared filter
  definition `InstanceFilter::matches` are checked against the same expectations). New tests:
  `crates/postgres-es-flow/tests/instance_queries.rs` drives instances through the real
  `Worker` into running, waiting (parked), failed, cancelled and completed states and checks
  the filters, paging, summary and the redaction stance. No schema change: at 10k instances
  every query shape is cheap on the shipped indexes (workflow-filtered pages sub-millisecond
  through `flow_sagas_by_step`; the unfiltered page ~2-3 ms; measured with EXPLAIN ANALYZE),
  and the crossover guidance (an index on `(saga, created_at, id)` past ~100k) is recorded in
  `docs/notes/runtime.md`, "Instance queries".

* **"Already done" rejections** (`cqrs_es_flow::AlreadyDone`, `is_already_done`): an aggregate
  can mark the rejections that mean "the command's effect already happened" — a replayed strict
  command after a crash, a create command for an instance some other send already made — by
  putting the `AlreadyDone` marker in its error's source chain (as the error, or under a variant
  via `#[from]` / `#[source]`; `is_already_done(&AggregateError<E>)` walks the `UserError`
  chain, `is_duplicate_command`'s counterpart on the domain side). Every send stamped with
  `flow.command_id` (`StepCtx::send` / `send_to` / `nth` / `execute` / `execute_for`,
  `execute_command`, `Handle::send_with_id` / `send_to_with_id`, and through them
  `CommandDeadline`) classifies such a rejection as `Executed::Duplicate`, so a ledger duplicate
  and an aggregate "already done" are one outcome to the step author: the step proceeds, records
  no failure, and the workflow completes (nothing is woken or re-delivered — as with a duplicate
  today). `CommandDeadline` reports it as `Outcome::Applied` where it previously answered
  `Stale`. Unmarked rejections are untouched: a genuine rejection ("out of stock") stays
  `StepError::Fatal`. The stamped send paths now require `A::Error: 'static` (every aggregate
  error in practice already is); plain `Handle::send` / `send_to` return domain errors
  unchanged. The decision — classification, not a replay predicate at the call site, and a
  marker value in the error chain rather than a trait (which would have forced an
  `A::Error: AlreadyDone` impl on every aggregate error) — is recorded in the `idempotency`
  module docs and a new "Already-done rejections" section of `docs/notes/runtime.md`. New tests:
  `crates/cqrs-es-flow/tests/already_done.rs` (crash-replay of a strict transition and create
  command, a genuine rejection still fatal, the ledger-duplicate path composing) and
  `crates/postgres-es-flow/tests/already_done.rs` through the real `Worker` on Postgres.

* `#[domain_event(version = ..)]` also accepts a path to a `&'static str` constant
  (`version = schema_version::CANONICAL_EVENT_VERSION`), on the type and on variants. The path is
  emitted verbatim into the generated `let version: &'static str = ..;`, so it resolves in the
  event type's module; literals and paths mix, and variants that share one version still collapse
  to a single `let`. Anything else than a string literal or a path is rejected at the attribute.

* **Command observation at the dispatch boundary** (`cqrs_es_flow::Dispatch`, now re-exported at
  the crate root): the object-safe, store-erased dispatcher a `Handle` sends through is a
  first-class extension point. `CqrsFramework<A, ES>` implements it, and a wrapper around the
  framework (telemetry over every command; the `ObservedCqrs` pattern) implements it and plugs
  in with `Handle::from_dispatch`, so commands sent through a `Handle` are observed without
  touching the event store — observation never moves into a store wrapper. The decision is
  recorded in the `command` module and `Dispatch` docs and in a new "Command routing" section
  of `docs/notes/runtime.md`. A new integration test (`observed_dispatch.rs`) drives an
  observing wrapper through `Handle::send` with a metadata hook and through `StepCtx::send`,
  asserting the wrapper sees the aggregate id, command and metadata and that events carrying
  `flow.write_id` / `flow.command_id` still reach the store, with a step retry still a
  duplicate across the wrapper.

* **Correlation id on the worker's spans.** `flow.react`, `flow.step` and `flow.deadline` carry an
  optional `correlation_id` field, read from the triggering event's metadata (for `flow.react`,
  and for `flow.step` when the instance has no stored correlation id) or from the deadline
  payload's top-level object (`flow.deadline`). The metadata key is configurable with
  `WorkerConfig::with_correlation_key` and defaults to `"correlation_id"`. Only that one value is
  recorded — never payloads or other metadata — and spans without a correlation id leave the field
  unset. The batch span (`flow.subscription_batch`) carries none: it opens before any
  event is read. The same key carries the id through workflows: a `Start::from_event` spawned by
  the worker stores the triggering event's value under it, and `StepCtx` stamps the stored id
  onto commands under it, so a custom key survives every hop (`Start::correlated` still
  overrides). With the default key nothing changes. See `docs/notes/runtime.md`, "Spans".

### Fixed

* Set the workspace repository URL to `https://github.com/mmisik/cqrs-es-flow`.

* **Instance-query time filters mean the same thing on both backends below one microsecond**
  (the 2026-11-30 review's P3-N1). chrono hands timestamps around at nanosecond precision,
  but the Postgres backend binds them as whole microseconds — sqlx truncates sub-microsecond
  nanoseconds before the server sees the value — so a `timestamptz` column stored a slightly
  different instant than the mem store kept, and a caller-supplied bound was compared as the
  raw nanos on mem but as truncated micros on Postgres: a spawn at `T = ..000000900` listed
  for `created_until = T + 50 ns` on mem and did not on Postgres, inside a one-microsecond
  window per bound (the same for the `updated_*` windows and the tie-break of the ordering).
  **Microseconds are now the canonical precision of the instance timestamps**: the mem store
  truncates every timestamp it stores — `created_at`, `updated_at`, `run_at`, the deadlines'
  `due_at`, the log stamps — exactly the way the bind does, and `InstanceFilter::matches` (the
  one definition of the filter semantics) reads stored instants and filter bounds at that
  precision. Both backends now store, order and answer filters identically down to the
  nanosecond of the input, and two instances stamped within the same microsecond tie into
  `(created_at, id)` order on mem exactly as they always did on Postgres. Real bounds
  (database-read timestamps, client input truncated to millis) never sat in the affected
  window, but the documented "the filter semantics have one definition" claim now holds
  everywhere. Conformance check `list_filters_compare_microsecond_instants` pins the semantics
  on both stores; `postgres-es-flow/tests/timestamp_parity.rs` is the cross-store regression
  test, unit tests on `InstanceFilter::matches` pin the truncation. The stance is recorded in
  `docs/notes/runtime.md`, "Instance queries".

* **The finished-instance prune no longer deletes an instance the operator made live again**
  (the 2026-11-30 review's P2-N1). A `failed` instance is not terminal from the operator's
  point of view — `Operation::Retry` (`operate`) moves it back to `ready` — and `operate` takes
  `FOR UPDATE` on the instance row, but the prune picked its batch with a plain `SELECT` (no
  lock) and deleted by id: a retry that committed between the prune's batch SELECT and its
  `DELETE FROM flow_sagas` got its live instance deleted mid-flight, together with the retry's
  own history row (un-spending the operation id), with no error anywhere. New migration 4
  (`0004_prune_locking.sql`, applied by `migrate`, shipped in `MIGRATIONS`, checksum pinned)
  redefines `flow_prune_finished_instances_step` (same name, signature and return): the batch
  SELECT now takes `FOR NO KEY UPDATE` on the candidate rows and holds it through the deletes,
  and picks them `ORDER BY updated_at` so concurrent prune batches lock in the same order
  (oldest first) instead of deadlocking. The prune and the operator serialize: a retry that
  committed before the pick is seen (`ready` is not selected), a retry committing while the
  pick runs is re-checked under the lock (EvalPlanQual) and skipped, and a retry arriving
  behind the pick waits for the row lock and answers `NotFound` with its operation id never
  consumed. Regression tests: `postgres-es-flow/tests/prune_locking.rs` drives both surviving
  orders deterministically (the retry's commit waits for the prune to be observed blocked in
  `pg_stat_activity`); the dead order cannot happen under the lock. The Worker needed none of
  this (it never touches finished rows); `docs/notes/runtime.md` and the crate README now say
  the locking argument covers the operator path, which the old "finished instances are
  terminal" sentence wrongly excluded.

* **A lone surrogate escape no longer makes an aggregate unwritable.** The events table stores
  `payload`/`metadata` as `json`, which keeps text verbatim — including the NUL escape
  `\u0000` (SQLSTATE 22P05) *and* lone surrogate escapes `\ud800`–`\udfff` outside a valid
  pair (SQLSTATE 22P02, what `JSON.stringify` of an ill-formed JavaScript string writes).
  Migration 1 rewrote only the NUL; a lone surrogate reached the plain `::jsonb` cast outside
  the caught error and rolled back the whole write, and every later event of that aggregate
  carrying such an escape failed the same way. Migration 2
  (`0002_capture_unrepresentable_escapes.sql`, applied by `migrate` and shipped in
  `MIGRATIONS`) redefines `flow_json_to_jsonb` to catch both SQLSTATEs and rewrite every
  escape `jsonb` cannot represent to U+FFFD in the `flow_log` copy only, in one left-to-right
  scan that keeps valid surrogate pairs (emoji), escaped-backslash sequences and the backfill
  behaviour unchanged; the events row is still untouched. A json number that overflows
  `numeric` (22003) is not rewritten — any rewrite would change its value — and still fails
  the write, loudly. The capture trigger's failure modes (escapes, delete-and-recreate,
  `session_replication_role = replica`) are now described together in a new section of
  `docs/notes/runtime.md`.

* **A replayed strict command no longer fails the workflow.** A workflow step that crashed after
  its command took effect used to die on the replay: the aggregate rejected the repeat ("already
  confirmed", "already exists"), and `From<AggregateError<E>> for StepError` made that
  `StepError::Fatal` — a crash-recovery replay looked like a real failure, and an operator
  restart (fresh command id, so the command ledger could not recognise the repeat) failed the
  instance the same way. The aggregate now marks such rejections with `AlreadyDone` and the
  stamped sends satisfy them; see the Added entry above. Genuine rejections are still fatal.

* **Panic containment now covers every call into user code.** Event-handler calls (and their
  `filter()`, computed per batch), the wait matcher's `wake_waits`, workflow steps (state decode,
  result encoding and the upcasting of awaited events included) and deadline deliveries all run
  inside a catch-unwind guard bounded by the usual timeout. A panic records the same retryable
  failure an ordinary error would (`handler panicked`, `handler filter panicked`, `step panicked`,
  `delivery panicked`), rolls the batch back, commits the prefix, keeps the lease bookkeeping, and
  never ends the worker or poisons the batch; payloads are dropped unread. Previously a panicking
  `filter()` or a panicking registered upcaster panicked a worker task: a filter panic ended the
  whole `run` (the subscription loop task dies and cancels the rest), and an upcaster panic failed
  its due item without any record until the lease expired. A panicking handler or wait matcher now
  also issues `cancel_in_flight` like a timeout (its dropped future can leave a statement running
  server-side), and a due-item task that still panics (a worker or store bug) is logged with
  `warn!` instead of being silently joined. Worker-loop and store panics still end `run` with
  `FlowError::Invalid`, unchanged: that is a bug in the worker, not user input.

## [0.1.0]

First release. Targets cqrs-es 0.5 and postgres-es 0.5, Rust 1.88, PostgreSQL 13 or later.

### Added

* **`#[derive(DomainEvent)]`** (new crate `cqrs-es-flow-derive`, no flow dependency; re-exported
  as `cqrs_es_flow::DomainEvent` under the `macros` feature): implements `cqrs_es::DomainEvent`.
  `event_type()` is always the variant's identifier (the struct's on a struct; never renamed,
  because flow's name-based filters rely on it). `event_version()` is
  `#[domain_event(version = "..")]` on the variant, else on the type, else `"1.0"`.
  `#[domain_event(crate = path)]` replaces `::cqrs_es` for crates that re-export it. The
  `conformance` feature now depends on the derive crate.
* **Command routing** (`cqrs_es_flow::command`): `Command` (a command that knows its aggregate
  type and id), `Handle<A>` (a cloneable, `Send + Sync` sender that hides the event store type,
  with `send`, `send_to`, `send_with_id`, `send_to_with_id` and a metadata hook that cannot set
  `flow.` keys), `Sent`, and an optional `CommandBus` (one handle per aggregate type; a duplicate
  registration is refused). `Command` and `Handle` are in the prelude.
  `#[derive(Command)]` (in `cqrs-es-flow-macros`, helper attribute `command`) finds the id field
  of each variant; because clap uses the same attribute name, a type cannot derive both this and
  clap's `Parser`/`Subcommand`.
  `StepCtx::send`, `send_to` and `nth(n)` send with exactly the metadata `StepCtx::execute*`
  passes, so moving a step between them changes no command id, and a repeat is
  `Executed::Duplicate`; `From<AggregateError<E>> for StepError` lets a step write
  `ctx.send(..).await?` (a domain rejection is `StepError::Fatal`, as with `from_aggregate`).
  `CommandDeadline<A, D, F>` sends through a `Handle<A>` (`new` still takes a framework,
  `from_handle` takes a handle) instead of naming the event store type. `testing::RecordingDispatch`
  is a fake target for a `Handle`. No stored format changes: command ids, metadata keys and the
  schema are as before.
* **Queries and views** (`cqrs_es_flow::query`): `ReadQuery` (output and error are part of the
  query), `QueryHandler` (with the `sources()` it reads, no default) and `QueryHandle<Q>`, a
  cloneable, store-erased handle: `ask` runs the handler now; `ask_after(query, token | &Sent |
  After::all([..]))` waits through `Consistency` until the handler's sources have handled the
  command's events, and does not call the handler if the wait or the token lookup fails
  (`QueryError`). `Consistency::token(&Sent)` and `Sources::view::<A, V>()` complete the read-your-writes
  wiring. `ProjectedView` marks a cqrs-es `View` that flow keeps up to date, and `ViewHandler` runs
  it through any `ViewRepository` (at least once; a repository error fails the event instead of
  being swallowed like `GenericQuery` does). There is no query bus.
* **`PgViewHandler`** (`postgres-es-flow`): runs a cqrs-es `View` inside the subscription
  transaction on a table with the postgres-es view layout, so each event is applied exactly once
  and `PostgresViewRepository::load` keeps reading the table. One writer per row is checked by
  an ownership ledger, `flow_view_rows`, written in the same transaction: a row
  written by anyone else (a `GenericQuery` still registered on the table, rows already in the
  table, another subscription, an `UPDATE` or `DELETE` by hand) fails the event and eventually
  parks the subscription. An edit of the payload alone that keeps the version is not detected.
  An erasure deletes the row's record with it. A verified projection that matches a subscription's
  checkpoint can be adopted with `PgViewHandler::adopt_existing_rows` (SQL `flow_adopt_view_rows`). The table
  name is validated like `install_capture`'s. README, "Switching a view to a new writer": build
  the new projection in a fresh table, wait for the committed head
  (`PgFlowStore::committed_head`, which covers events still hidden by an older open
  transaction), compare, then switch the readers.
* **Global event log on Postgres** (`postgres-es-flow`): an `AFTER INSERT` trigger on the
  postgres-es events table copies every event into `flow_log` in the writer's transaction
  (`install_capture`, with backfill). Readers take rows in `(tx, position)` order below the
  `pg_snapshot_xmin` horizon, so a transaction that commits late is never skipped. A per-aggregate
  ordering guard parks a subscription instead of delivering out of order. NOTIFY is opt-in.
  A `\u0000` escape in a `json` payload or metadata (jsonb cannot hold NUL) becomes U+FFFD in the
  copy; the events row is untouched. An event whose key is still in `flow_log` (the aggregate's
  events were deleted and its id re-used) is refused with SQLSTATE `FLW02`, not `23505`, so
  postgres-es does not retry it as an `AggregateConflict`. `TRUNCATE` of the events table empties
  `flow_log` (a statement trigger).
* **Logical restores** (`postgres-es-flow`): data copied from another cluster
  (`pg_dump` / `pg_restore`, logical replication) carries that cluster's transaction ids, so new
  events would sort before the restored checkpoints and subscriptions would read nothing, silently.
  While such ids are present, `begin_subscription` fails naming the fix and an `INSERT` into
  `flow_log` fails with SQLSTATE `FLW03`. `rebase_after_logical_restore(&pool)` (SQL:
  `flow_rebase_prepare` / `flow_rebase_step` / `flow_rebase_finish`) rewrites the restored ids into
  this cluster's, in order, and moves checkpoints and workflow boundaries to match, so
  subscriptions resume and waiting workflows wake on the same events; resumable and idempotent.
  `claim_due` is gated the same way (`flow_restore_pending()`), from the restore until the rebase
  has finished, so a worker started early runs no step or delivery against pre-rebase state.
  `restored_from_another_cluster` detects it. README, "Backups and restores": physical backups keep
  everything; what any restore loses.
* **Erasing an aggregate's log copy**: `forget_aggregate(executor, type, id)` (also
  `PgFlowStore::forget_aggregate` and the SQL function `flow_forget_aggregate`) deletes its
  `flow_log` rows, in the caller's transaction if wanted; delete its events in the same
  transaction. It also makes the id reusable.
* **Schema migrations** (`postgres-es-flow`): `migrate(&PgPool)` applies the scripts with its own
  ledger, `flow_schema_migrations` (version, checksum, applied time), under a fixed advisory lock
  (`MIGRATE_LOCK_KEY`), one transaction per script, and refuses a changed checksum. It never
  touches `_sqlx_migrations`, so it coexists with the application's own sqlx migrations in
  either order. `MIGRATIONS` exposes the raw ordered SQL for other migration tools.
* **Event handlers** (`EventHandler`, `TypedEventHandler`, `#[event_handler]`): checkpointed
  subscriptions whose handler runs in the checkpoint transaction. Handlers reach the Postgres
  transaction with `FlowTx::backend::<PgTx>()`, so projection writes are exactly-once. Failed
  events are retried with backoff and then park the subscription; operators resume it.
  `WorkerConfig::handler_timeout` limits each handler call, and `WorkerConfig::batch_budget`
  (soft, default 5 s) ends a batch early: what was handled is committed as progress, and only an
  event that itself times out, errors or panics is charged. On Postgres the subscription
  transaction carries `statement_timeout` and `idle_in_transaction_session_timeout`, and a timed-out
  handler's statement is cancelled with `pg_cancel_backend`, so a handler stalled in the database
  releases its locks and the xmin horizon.
* **Workflows** (`Workflow`, `State`, `#[workflow]`, `WorkflowStarter`): durable state machines
  with sleeps, polling, awaits on aggregate events with an optional timeout, compensating steps,
  retries and operator actions (retry, advance, terminate, restart; idempotent by operation id,
  and an id already used for another instance or another action is refused with `Invalid`).
  A worker claims only the workflows and deadline kinds it registered (`FlowStore::claim_due`
  takes `DueRoutes`, in every claim branch), so an older worker in a rolling deploy cannot spend a
  new workflow's retry budget before its step ever ran. A
  step or deadline delivery claimed more often than its retry policy allows without ever
  reporting back (the process crashed or the lease was lost each time) fails instead of being
  reclaimed forever. The `#[workflow]` macro
  checks the transition graph at compile time and generates the plumbing.
* **Polling steps with an optional early wake-up**: `Next::poll(self, every)` re-enters the same
  state after an interval (a self-transition: the state lists itself among its targets and is
  `#[sleeps]`; each round is a new logical transition). `State::wake_on` (or
  `#[wakes_on(Aggregate: Event | Event, id = ..)]` on the `#[workflow]` variant) names an event
  that only makes the next round run sooner: the store arms it with the timer, under the same
  per-transition boundary and catch-up scan as a wait, and a match makes the instance due now with
  `Wake::Nudged` / `Ticked::Nudged` (the event is not delivered). A round that returns the same
  step with an unchanged state writes no history; `InstanceMeta::polls` counts it. `WorkflowTest`
  gains `expect_poll` and `expect_wake_on`.
* **Deadlines** (`Deadline`, `#[derive(Deadline)]`, `DeadlineOwner`, `CommandDeadline`): "call the
  owner at time T", scheduled and cancelled inside handler transactions, with generations so a
  stale delivery is a recorded no-op.
* **`Worker`**: runs subscriptions and one due queue for steps, wait expiries and deadline
  deliveries; leases, retries, step timeouts, panic isolation, graceful shutdown on a
  `CancellationToken`, and `run_once` for deterministic tests. Metrics through the `metrics`
  facade. The `flow.step` and `flow.react` tracing spans carry the `correlation_id`.
* **Idempotency contract**: commands sent by steps and deadlines carry a deterministic
  `flow.command_id`; the receiving event store refuses a repeat atomically with the effect
  (Postgres: the capture trigger's command ledger `flow_commands`, SQLSTATE `FLW01`, on by default;
  `MemEventStore` likewise). `StepCtx::execute`, `execute_command`, `is_duplicate_command` and
  `CommandDeadline` use it. A command id repeats exactly when the same logical transition re-runs:
  operator `advance` and `restart` bump the instance's `transitions` (operator `retry` keeps it),
  and a deadline delivery after `Outcome::Reschedule` is a new round (`Elapsed::round`) with a new
  id.
* **Read-your-writes** (`cqrs_es_flow::consistency`): every `Handle` send stamps its events with a
  fresh `flow.write_id` (`WRITE_ID_KEY`, returned as `Sent::write_id`), and `Consistency::token`
  resolves a `Sent` to that write's own position with `FlowStore::write_position(type, id,
  write_id)`, falling back to `FlowStore::latest_position(type, id)` for a duplicate (new SPI
  methods; their defaults fail, a conforming store implements them, and the conformance group
  `positions` checks them; `MemFlowStore` and `PgFlowStore` do, the latter with one indexed
  lookup on `flow_log`). On Postgres a missing receipt is told apart from an eventless command
  by looking in the captured events tables themselves (`flow_capture_tables`): when
  capture missed the write's events on their table, the lookup fails with `FLW04` instead of
  answering "nothing to wait for" or an older position.
  `Consistency::wait(&Sources, ConsistencyToken)` polls the checkpoints of the subscriptions a
  read depends on until they pass the token. `wait` never
  succeeds on an empty source list, fails at once on a parked source, reports an unknown source or
  a store error at the deadline, and returns within its timeout plus one poll interval even if a
  store call hangs. `ConsistencyToken` round-trips as `"<tx>.<position>"` and through serde.
  Metric `flow_consistency_wait_seconds`, span `flow.consistency.wait`. The argument is written
  down in `docs/notes/runtime.md`, "Read-your-writes". No migration.
* **Testing without a database**: `MemFlowStore`, `MemEventStore`, `ManualClock`,
  `testing::WorkflowTest`.
* **Backend conformance suite** (feature `conformance`): `conformance::Harness` and
  `conformance_tests!`, 81 store-agnostic checks of the `FlowStore` contract, run against both
  `MemFlowStore` and `PgFlowStore`.
* **`examples/checkout`**: an end-to-end example on Postgres (checkout workflow with a timeout and
  compensation, a projection in the checkpoint transaction, an expiry deadline) with an in-memory
  variant and integration tests.

### Notes

* Public API names are *workflow*, *event handler* and *worker*. Storage keeps the older
  vocabulary on purpose: the table `flow_sagas`, the `saga` keys in instance JSON and command
  metadata, and the metrics `flow_saga_steps_total`, `flow_saga_step_duration_seconds` and
  `flow_react_failures_total`.
* Operator actions live on `Worker::control()` (`Control`: retry, advance, terminate, restart,
  resume a subscription). Storage keeps `operator.*` history kinds, `OperatorAction`,
  `Operation` and `OperationOutcome`.
* Waiting for something others produce is written as a poll: the step checks the current state
  and either moves on or polls again, with `wake_on` as the hint. A missed hint costs latency (at
  most the interval), never correctness. `Next::await_event` is for an event the step's own
  command causes: it only sees events committed after the arming step's first claim, so it would
  miss an earlier one (a payment captured before the workflow's first step ran) and time out.
* Waits match events committed after the first claim of the step that armed them (one boundary
  per logical transition, stored as a `pg_snapshot`).
* The built-in wait matcher (`flow.waits`) starts at the readable head of the log when its
  checkpoint is first created, instead of replaying the backlog; waits catch up on earlier events
  when they are armed.
* Do not combine with postgres-es 0.5's snapshot store under concurrent writers.
* `flow_log` keeps a second, permanent copy of every payload and metadata, and `flow_sagas` /
  `flow_history` keep workflow data. 0.1 has no pruning helpers apart from `forget_aggregate`;
  see "Retention and erasure" in the postgres-es-flow README.
* Triggers do not fire with `session_replication_role = replica` (data-only `pg_restore`,
  logical replication apply): restore `flow_log` together with the events table, and rebase a
  logical restore before starting the workers.
* Stability: from 0.1, adding a field or a variant is not a breaking change. Config structs
  (`WorkerConfig`, `RetryPolicy`, `PgFlowStoreOptions`, `CaptureOptions`) and the record structs
  the library hands out or backends build (`Elapsed`, `LogEvent`, `InstanceMeta`,
  `DeadlineRecord`, `SubscriptionInfo`, ...) are `#[non_exhaustive]`, as are the enums that may
  grow (`Wake`, `Ticked`, `Transition`, `Outcome`, `WorkflowStatus`, `StepRecord`, ...). Build
  configs from `Default` with the `with_*` setters, build records with their `new` constructors,
  and match growing enums with a `_` arm. `Awaiting` (event or expiry), `LogPosition` and
  `RawDeadlineKey` stay exhaustive on purpose. The migration scripts are frozen by a test that
  pins their checksums.

[Unreleased]: https://github.com/OWNER/cqrs-es-flow/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/OWNER/cqrs-es-flow/releases/tag/v0.1.0
