# Design 0004 — Phase 6 — PostgreSQL scaling roadmap

**Status** [ ] Proposed. All tasks and benchmark targets below are prospective.

## Contract

Keep one PostgreSQL primary, one pool and ordered subscriptions as the default.
Start by measuring where a workload saturates. Qualify each scaling technique
independently and keep it optional. A deployment can stop after any stage that
meets its latency, capacity and recovery targets.

| Observed constraint | First experiment | Follow-up work |
| --- | --- | --- |
| Commands replay long streams | Compare full replay and [0003 snapshots](0003-aggregate-snapshots.md) | A |
| Due work runs late | Tune claim batches, concurrency and worker count | A |
| One projection falls behind while other workers are idle | Split independent streams across subscription partitions | B |
| Tables and indexes outgrow maintenance windows | Measure table partitioning, pruning and archive recovery | C |
| Queries contend with commands | Move eligible reads to a replica | D |
| One primary saturates under independent writes | Route groups of related streams to separate primaries | E |
| Work spans databases or a shard becomes unbalanced | Deliver durable messages and move ownership safely | F |

### Implementation plans

Use 6.1–6.4 to establish a baseline. Each plan expands the indicated roadmap
tasks. Track implementation in the linked checklist and mark a roadmap task
complete once its acceptance criteria and the relevant checks in 6.15 pass.

| Design | Priority | Roadmap tasks | Start when |
| --- | --- | --- | --- |
| [0005 — Partitioned subscriptions and parallel projections](0005-partitioned-subscriptions.md) | High | B · 6.5–6.7 | Independent projection work falls behind |
| [0006 — PostgreSQL table partitioning, retention and archival](0006-postgresql-partitioning-retention-archival.md) | High | C · 6.8–6.9 | Storage growth or maintenance exceeds budget |
| [0007 — Read replica routing and consistency guarantees](0007-read-replica-routing.md) | Medium | D · 6.10 | Read traffic limits primary capacity |
| [0008 — Database sharding and shard-aware consistency tokens](0008-database-sharding.md) | Medium | E · 6.11–6.12 | Writes or isolation requirements justify multiple primaries |
| [0009 — Cross-shard workflows and online rebalancing](0009-cross-shard-workflows.md) | Later | F · 6.13–6.14 | Fixed ownership in 0008 is qualified and work must cross or move between shards |

0005–0008 can proceed independently after the baseline. Qualify combinations
before enabling them together. For example, a replica serving a partitioned projection must
check coverage for every partition of its active generation.

### Invariants

- Events remain authoritative. Preserve full replay, snapshot invalidation,
  command deduplication within its retention window and atomic capture into
  `flow_log`. At most one owner may accept writes for an aggregate stream.
- The [log reader](../../crates/postgres-es-flow/src/log.rs) orders a database's
  readable events by `(tx, position)` below its PostgreSQL transaction horizon.
  Keep the late-commit and predecessor checks. Positions from different
  databases are incomparable.
- A handler's transactional writes and checkpoint advance commit together.
  Workflow steps and deadline deliveries retain their at-least-once contract.
  Retries reuse their idempotency keys. External services must deduplicate
  their own effects.
- A successful [consistency wait](../../crates/cqrs-es-flow/src/consistency.rs)
  must cover every required source. Missing ownership, unavailable progress
  or uncertain replica visibility must never yield a false success.
- Preserve existing constructors, ordinary subscription names, stored checkpoints,
  token round trips and shipped migration hashes. Make each new storage format
  detectable by the verifier. Document upgrade and rollback before enabling it.

## A. Capacity, observability and single-primary tuning

- [ ] **6.1 — Build a reproducible workload.** Extend the [delivery gate](../../crates/postgres-es-flow/tests/gate.rs)
  and [snapshot benchmark](../../crates/postgres-es-flow/tests/snapshot_bench.rs).
  Generate deterministic streams, multi-event commands, duplicate submissions,
  a non-idempotent projection, workflow waits and deadlines. Include uniform
  traffic and a skewed run with 50% of writes aimed at one stream. Record the
  seed, payload distribution, stream lengths and expected outcomes.
  **Acceptance** Run the same seed twice on fresh databases. Compare per-stream
  sequence, state, command outcomes and final projection values against ordered
  replay. Every committed event has one capture. Rejections, failed transactions
  and duplicate retries add no events. Bound retries and report exhaustion.

- [ ] **6.2 — Measure capacity and saturation.** Depends on 6.1. Use the matrix
  below. Separate seeding, warm-up, steady load and backlog drain. Increase
  offered load in steps. Before each run declare the command p99, projection
  lag, deadline lateness, error and recovery budgets for that workload.
  **Acceptance** For each scale report the highest sustained live rate meeting
  every budget for ten minutes without growing backlog, the first failing rate and
  limiting resource. If the generator saturates first, report a lower bound.
  Publish three measured runs per comparison, their spread, and the raw data.

  | Dimension | Required comparisons |
  | --- | --- |
  | Stored events | 10,000 for CI correctness, 1M, 10M and 100M for capacity runs |
  | Command path | Event-only, snapshots every 1 and 100, fixed and growing state |
  | Concurrency | 1, 4 and 16 writers, 1 and 4 workers, uniform and skewed traffic |
  | Projection load | Paused, live, catching up after a restart |
  | Measurements | Offered and committed commands/s, events/s, p50/p95/p99 latency, retries and errors |
  | Database cost | CPU, I/O, WAL bytes, table and index bytes, pool waits, lock waits and oldest open transaction |

  Vary one dimension at a time from a recorded baseline. Use the same input
  for paired runs. Measure write capacity separately while projections are
  paused. Resume at a fixed incoming rate and time the drain. Keep large
  datasets out of the default test suite.

- [ ] **6.3 — Make stalled work diagnosable.** Depends on 6.1. Extend existing
  [worker metrics](../../crates/cqrs-es-flow/src/worker.rs) with the measurements
  needed to distinguish a blocked transaction horizon, slow handler, saturated
  pool, hot stream and late due queue. Separate captured, readable and handled
  progress. Keep aggregate IDs, tenant IDs, command IDs and payloads out of labels.
  **Acceptance** Hold an older writer open, delay a handler, exhaust the pool
  and pause due workers in separate tests. Identify each cause from the reported
  signals. Release the fault and verify catch-up without gaps. Increasing the
  number of streams by 100× leaves metric label cardinality unchanged.

- [ ] **6.4 — Publish the single-primary operating limits.** Depends on 6.2–6.3.
  Sweep pool size, subscription batch and time budget, due batch, concurrency,
  polling and optional notifications. Compare multiple workers sharing one
  checkpoint with workers handling distinct subscriptions. Include worker loss
  during a claimed step and restart after a projection outage.
  **Acceptance** Record the best configuration within budget, connections per
  process and across the fleet, lease recovery time and backlog drain rate.
  Verify that one ordered subscription still has one active batch. Identify
  which later stages the measurements justify and which can be deferred.

## B. Parallel projections within one database

- [ ] **6.5 — Define opt-in partitioned subscriptions.** Depends on 6.4.
  Persist the logical subscription name, partition count, routing algorithm
  version and configuration generation. Route a length-framed aggregate type
  and ID deterministically. Require independent projection writes across
  partitions. Keep globally ordered handlers, workflow starters and the
  built-in `flow.waits` matcher on the ordered path initially.
  **Acceptance** Publish routing test vectors covering ambiguous concatenations
  and Unicode. Rust and PostgreSQL agree across restarts. A count of one matches
  ordered delivery. Reject zero, mixed configurations and live count changes.
  Document how to rebuild a projection under a new generation.

- [ ] **6.6 — Read and checkpoint partitions independently.** Depends on 6.5.
  Add indexed partition reads and one checkpoint per generation and partition.
  Adapt [batch locking](../../crates/postgres-es-flow/src/subscription.rs),
  retry, parking, resume and view ownership. Retain the logical subscription
  as the projection owner. Keep the transaction horizon and ordering checks
  on every read. A worker must avoid scanning every other partition's rows.
  **Acceptance** With four partitions and eight workers, demonstrate overlapping
  batches on different partitions and exclusive ownership within each. Race
  first claims, kill a worker before and after commit, and park one partition.
  Others progress. After resume, projection rows and versions match serial
  replay. Capture query plans and compare throughput and lag with 6.4.

- [ ] **6.7 — Preserve read-your-writes across partitions.** Depends on 6.6.
  For each logical source, track how far every partition has examined the
  readable log. An empty partition may advance through a proven safe bound
  only after excluding pending matching rows through that bound. Use the
  minimum covered position for a wait on the whole source.
  **Acceptance** Exercise an empty partition, a filtered batch, a delayed
  commit, a parked partition and a stale worker from a retired generation.
  A wait cannot pass an unprocessed required event. Idle partitions eventually
  pass a reachable target. Preserve timeout, unknown-source and parked errors.

## C. Table growth, retention and recovery

- [ ] **6.8 — Qualify PostgreSQL table partitioning.** Depends on 6.4.
  Compare the existing schema with hash partitioning of consumer-owned
  `events` and `aggregate_snapshots` by stream identity. Evaluate `flow_log`
  separately against its position key, stream uniqueness and ordered range
  index in the [baseline schema](../../crates/postgres-es-flow/migrations/0001_initial.sql).
  **Acceptance** Demonstrate partition pruning with query plans. Race duplicate
  inserts and verify capture, backfill, snapshot replacement, erasure, restore
  and schema verification on each supported layout. Measure migration lock
  time, disk overhead and rollback. Keep the existing layout for any table
  whose constraints or recovery guarantees cannot be preserved.

- [ ] **6.9 — Define safe retention and archive recovery.** Depends on 6.8.
  Measure [existing pruning](../../crates/postgres-es-flow/src/prune.rs)
  separately from event history. Inventory readers, new subscriptions, parked
  checkpoints, predecessor checks, receipt lookups and erasure obligations.
  Prototype a checksummed archive and restore procedure on a disposable copy.
  Keep production history online until every dependent operation is covered.
  **Acceptance** Restore into a clean database, rebuild from the first event
  without snapshots and compare state and projections with 6.1. Reject missing
  or corrupt segments. Test a subscriber behind the proposed cutoff and a
  post-archive erasure. Restoring must preserve the erasure. Record recovery
  time, retained bytes and explicit conditions that block removal.

## D. Read scaling

- [ ] **6.10 — Route reads by consistency requirement.** Depends on 6.4.
  Add an explicit replica option for eventually consistent queries. Keep
  command loads, writes, token resolution, worker claims and checkpoint
  transactions on the primary. Default `ask_after` to the primary. Serve a
  strict read on a replica only when the same database snapshot used for
  the read shows all required checkpoints at or beyond the target.
  **Acceptance** Pause replica replay before a command and again between
  capture and projection commit. A relaxed read may lag. A strict read must
  return a view covering the target or fail within the deadline, including
  on primary fallback. Repeat across disconnection and promotion. Record lag, fallback
  count, read latency and primary load against 6.4.

## E. Independent PostgreSQL shards

- [ ] **6.11 — Route commands and local work to one owner.** Depends on 6.4
  and measured write or isolation pressure. Introduce a routing interface
  backed by a versioned ownership map. Support tenant or domain placement
  when related streams must stay together. Use stream hashing only for
  independent streams. Start with fixed ownership and one [PgFlowStore](../../crates/postgres-es-flow/src/store.rs),
  event store and worker group per shard. Define how tenant-scoped IDs remain
  unique in all persisted keys on a shared shard.
  **Acceptance** Run two independent PostgreSQL clusters. Verify that events,
  snapshots, capture, command IDs, local workflows and deadlines stay together.
  Retry commands across process restarts. Reject unknown routes and stale
  ownership before writing. Disable one cluster and demonstrate continued
  progress on the other. Compare uniform and skewed loads with one primary.

- [ ] **6.12 — Scope receipts and projections to their source.** Depends on
  6.11. Wrap a database-local token with a shard ID and ownership generation.
  Preserve the existing single-store token format. A combined projection
  commits each source shard's progress alongside its local projection writes.
  A combined wait requires every requested source to reach its own target
  within one deadline. This gives no global event order or atomic snapshot
  across shards.
  **Acceptance** Force identical numeric log positions on two shards. Progress
  on one cannot satisfy the other's wait. Reject ambiguous legacy tokens and
  stale generations on routed calls. Test partial outage, a parked source,
  restart and duplicate delivery. Compare a combined read model with the
  union of the independent reference projections.

## F. Cross-shard workflows and moving ownership

- [ ] **6.13 — Deliver cross-shard commands durably.** Depends on 6.12.
  Record an outgoing message atomically with the local decision. Retry
  delivery with a stable identity. Persist destination deduplication with
  the destination effect. Specify reply correlation, expiry, compensation
  and how long deduplication must outlive retries. Keep local workflows on
  their existing path. Do not promise atomic commits across databases.
  **Acceptance** Crash before and after the source commit, destination
  commit and acknowledgement. Duplicate, delay and reorder messages. Verify
  one committed destination effect per retained key, no lost committed intent
  and a recoverable workflow state after either shard restarts. Demonstrate
  timeout and compensation in a two-shard [checkout](../../examples/checkout/).

- [ ] **6.14 — Move ownership with a fenced cutover.** Depends on 6.12 and
  6.13 for in-flight cross-shard work. Start with a paused transfer. Then
  qualify online copying with change catch-up and a bounded write pause.
  Fence old writers and workers, drain claims, reconcile data, publish the
  new generation and resume. Include waits, timers, deduplication, pending
  messages, projection rebuilds and erasures. Rebuild database-local log
  positions and define how outstanding receipts expire or are translated.
  **Acceptance** Inject failure at each transition. Show at most one writable
  owner, rejection of stale clients, no lost events or repeated committed
  effects and no resurrection of erased data. Test rollback before activation
  and forward recovery after the first destination write. Report write pause,
  catch-up time and reconciliation counts.

## G. Qualification and consumer handoff

- [ ] **6.15 — Deliver each enabled stage independently.** Apply at the end
  of each stage. Provide a runnable example, compatibility matrix, capacity
  report, deployment and rollback steps, and alerts for the failure modes
  introduced. Extend [conformance tests](../../crates/cqrs-es-flow/src/conformance/)
  for shared contracts and use real PostgreSQL for locking, replication and
  multi-cluster behavior.
  **Acceptance** Run the [CI matrix](../../.github/workflows/ci.yml), default
  and minimal feature builds, and the unchanged single-store checkout.
  Record which topology tests ran and link the reproducible capacity results.
  Mark a stage complete only with evidence for its acceptance criteria.
  Record deferred work and the measurement that would justify reopening it.

## Verification record

Append an entry for each qualified stage. Keep proposed targets separate from
measurements. No capacity results have been recorded for this design yet.

| Stage and revision | Environment, topology and commands | Workload and budgets | Results and limiting resource | Recovery, rollback and decision |
| --- | --- | --- | --- | --- |
| A — pending | — | — | — | — |
