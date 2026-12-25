# Design 0008 — Phase 10 — Database sharding and shard-aware consistency tokens

**Status** Fixed placement complete. Keep one primary unless independent
writes saturate it or isolation requires separate databases. Defer the
10.8 capacity comparison until then.

Expands [0004, tasks 6.11–6.12](0004-scaling-roadmap.md). Consider sharding
when the deployment's 6.4 baseline shows sustained primary write saturation
or isolation requires it. A brief queue overflow alone does not establish
primary saturation.

## Contract

Place each unit of ownership on exactly one PostgreSQL primary. Start with
fixed routes. Co-locate streams that require a local transaction or workflow.
Use stream hashing only when streams are independent. Keep the existing single
store, constructors and token format available without a routing service.

A routed receipt identifies its origin even before it becomes a token.
Compare positions only within the same source history and ownership generation.
A combined wait covers each required source independently. It provides neither
a global event order nor an atomic snapshot across databases.

| Requested targets | Required coverage |
| --- | --- |
| A at `8.3`, A at `9.1` in one generation | A through `9.1` |
| A at `9.1`, B at `9.1` | Both A and B through their own `9.1` |
| A at `9.1`, B at `2.4` | A through `9.1` and B through `2.4` |
| A from an unknown generation or an ambiguous local token | Explicit resolution error |

## A. Placement and isolation

- [x] **10.1 — Define the ownership map and key space.** Specify stable shard
  IDs, database lineage, placement keys, map revision and per-owner generation.
  Distinguish tenant or domain placement from independent stream routing.
  Define collision-free persisted identities for streams, views, commands,
  workflows, deadlines and operator calls when tenants share a database.
  **Acceptance** Publish routing fixtures across restarts and map reloads.
  Two tenants reuse the same local IDs without reading, mutating or erasing
  each other's rows. Reject duplicate owners, missing routes and malformed
  keys. Adding an empty shard never implicitly moves an existing owner.

- [x] **10.2 — Build a bounded shard registry.** Depends on 10.1. Associate
  a [PgFlowStore](../../crates/postgres-es-flow/src/store.rs), event store,
  optional snapshot adapter and worker group with each verified primary.
  Validate identity, capture options, migrations and feature support at
  connection time. Budget connections across all processes and shards.
  **Acceptance** Boot two independent clusters with the same local schema
  names. Detect swapped endpoints, aliases of the same database, mismatched
  migration versions and missing capture. Saturate or disconnect A and show
  B continues to serve commands and drain work within its declared budget.

- [x] **10.3 — Fence commands at the database.** Depends on 10.2. Resolve
  ownership once per attempt and validate the generation in the write
  transaction under a lock shared with ownership changes. Cover event-only
  and [snapshot](0003-aggregate-snapshots.md) writers, administrative writes
  and erasure. Restrict paths that bypass routing. Preserve command IDs across
  retries and require deduplication for automatic retries of uncertain commits.
  **Acceptance** Reject stale, missing and wrong-shard ownership before a
  write commits, including a cached route racing revocation. Drop a connection
  after commit but before the response. Retry after process restart and
  verify one event batch, one capture per event and correct snapshot state.
  No uncertain outcome triggers a blind retry on another primary.

- [x] **10.4 — Keep local work on its owner.** Depends on 10.3. Bind
  subscription transactions, starters, [claims](../../crates/postgres-es-flow/src/queue.rs),
  waits, deadline delivery, operator actions and workflow history to the
  correct owner. Scope diagnostics and pagination to a shard. Reject remote
  effects until [0009](0009-cross-shard-workflows.md) is available.
  **Acceptance** Run the checkout on both shards with colliding local IDs.
  Race lease expiry and stale completion. Verify each claim, wake, timer,
  command and history entry stays local. A remote command request fails
  explicitly without committing a partial workflow decision.

## B. Receipts and combined projections

- [x] **10.5 — Scope sends before token resolution.** Depends on 10.3.
  Wrap [Sent](../../crates/cqrs-es-flow/src/command.rs) at send time with
  origin shard, lineage and ownership generation. Preserve execution outcome,
  aggregate identity and write ID. Resolve on the issuing primary. Extend the
  [lineage contract in 9.8](0007-read-replica-routing.md) with shard and owner
  identity around the [local token](../../crates/cqrs-es-flow/src/consistency.rs).
  This contract can be implemented without enabling replica routing.
  Keep legacy display, parsing and serde round trips on single-store calls.
  **Acceptance** Round-trip routed and legacy fixtures. Test malformed,
  oversized, unsupported and ambiguous tokens. Resolve a multi-event write
  after a later append, a duplicate, a proven zero-event write and missing
  capture. An unavailable or retired origin can never become an empty result
  merely because a different database has no matching event.

- [x] **10.6 — Commit combined projections with per-source progress.**
  Depends on 10.4–10.5. Read each source through its local gap-safe log
  reader. Store the source identity, generation and cursor alongside the
  materialized projection in the destination transaction. Fence competing
  importers and discard repeated committed input. Require disjoint row
  ownership or a documented order-independent merge.
  **Acceptance** Inject crashes after fetch, during view update and after
  destination commit. Replay duplicates and reverse inter-shard arrival.
  Compare a non-idempotent projection with the union of independent replays.
  A parked or unavailable source cannot advance its cursor. Other sources
  continue. Reject a shared-row handler that depends on global arrival order.

- [x] **10.7 — Wait on a set of scoped targets.** Depends on 10.6. Provide
  a routed counterpart to [After::all](../../crates/cqrs-es-flow/src/query.rs).
  Flatten nested sends and tokens, retaining the maximum only within each
  comparable scope. Map each target to the query's required subscriptions
  and verify every pair within one deadline. Check destination progress for
  combined views. Preserve typed failures and cancellation.
  **Acceptance** Run the table above with overlapping positions on real
  clusters. Include nested targets, duplicates, empty sends, missing sources,
  partial outage, a parked source and a stale generation. Fast progress on
  A cannot mask slow B. On failure the handler never runs. When combined
  with [0007](0007-read-replica-routing.md), verify all required progress
  in the snapshot that serves the combined view.

## C. Qualification and handoff

- **10.8 — Fixed placement and disaster recovery.** Depends on
  10.7 and 10.9. Rehearse initial placement from a stopped single store, validation
  before opening writes and recovery after activation. Document backup,
  promotion and logical restore per shard, stale token handling and combined
  projection rebuilds. Run 0004 tasks 6.2 and 6.15.
  **Acceptance** Compare one and two primaries under uniform traffic, one hot
  tenant and one hot stream. Report total resources, per-shard throughput,
  cold-tenant p99, pool waits, skew, backlog and recovery times. Restore A
  while B progresses. Reject divergent histories even if positions coincide.
  Publish a two-cluster example, compatibility matrix and operating limits.
  Defer live ownership changes to 0009.
  - [x] Rehearse placement, backup recovery, stale histories and replay.
  - [x] Publish the 100k comparisons, example, compatibility and rollout guide.
  - **Deferred** sustained production capacity qualification using 6.2. Reopen
    before deriving production rates from a deployment-specific sweep.

- [x] **10.9 — Propagate erasure and redaction across shards.** Depends on
  10.6. Record a durable change alongside [source erasure or tombstoning](../../crates/postgres-es-flow/src/forget.rs).
  Existing log rows may be deleted or scrubbed behind an importer's cursor.
  Track delivery to each projection, including disconnected consumers and
  rebuilds. Define when erasure is complete, how stale copies are kept out of
  service and how to remove a contribution from a merged row. Scope changes
  to a stream incarnation so a late deletion cannot erase a recreated stream.
  **Acceptance** Disconnect a consumer after it projects sensitive data. Erase
  or redact the source, recreate the same ID and deliver changes twice and out
  of order. Restart the importer and rebuild from an older backup. Verify no
  erased payload returns, the new stream and unrelated contributions survive,
  and pending acknowledgements prevent premature completion or pruning.

See the [PostgreSQL test drivers](../../tests/topology/README.md) and
[benchmark results](../../BENCHMARKS.md).
