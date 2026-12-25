# Design 0007 — Phase 9 — Read replica routing and consistency guarantees

**Status** Core routing complete for one physical standby. Keep primary
reads by default. Relaxed reads allow unbounded staleness. Revisit the
broader criteria below only when read contention affects write budgets
or an application requires a stronger read policy.

Expands [0004, task 6.10](0004-scaling-roadmap.md). Evaluate read offloading
when the deployment's 6.4 baseline shows measurable contention between
queries and command traffic.

## Contract

Keep the primary as the default. Start with physical PostgreSQL standbys of
one primary. A strict read guarantees that the returned projection covers the
requested writes for its declared sources. It may include later writes.
Replication delay estimates cannot prove that a projection has handled an event.

| Operation | Eligible endpoint | Failure policy |
| --- | --- | --- |
| Commands, aggregate loads, token resolution, claims, checkpoint writes | Primary | Fail if unavailable |
| Ordinary query explicitly allowing stale data | Healthy eligible replica | Configured primary fallback or error |
| Existing `ask_after` with a primary-bound handler | Primary | Existing wait and error semantics |
| Opt-in strict query with a transaction-bound handler | Verified serving snapshot on replica or primary | Recheck within one deadline or fail |

## A. Routing and query API

- **9.1 — Define explicit read policies.** Add separate writer and reader
  configuration with stable endpoint identities, bounded pool budgets, roles,
  timeouts and fallback policy. Keep existing constructors and defaults.
  Inventory eligible projection reads and [diagnostic queries](../../crates/postgres-es-flow/src/query.rs).
  Preserve the documented visibility of multi-statement diagnostics.
  **Acceptance** Trace database connections in a primary-plus-standby fixture.
  Verify all command, snapshot, workflow, capture, maintenance and receipt
  operations use the primary. Replica credentials cannot write. Reject a
  wrong database, incompatible schema or unverified upstream before routing.

- **9.2 — Route explicitly relaxed reads.** Depends on 9.1. Select healthy
  replicas within configured freshness and pool limits. Specify treatment of
  unknown lag, idle systems, recovery conflicts and endpoint cooldown. Bound
  fallback concurrency to preserve primary write capacity.
  **Acceptance** Pause replay, disconnect a standby and exhaust its pool.
  A relaxed read may return an older view under its policy. Test each fallback
  policy, including all replicas down and fallback capacity exhausted. Restore
  replay and verify routing recovers without a process restart or retry storm.

- **9.3 — Bind strict queries to a serving transaction.** Depends on 9.1.
  The current [query handle](../../crates/cqrs-es-flow/src/query.rs) waits
  and then calls a generic handler. Introduce a separate read-only handler
  contract receiving the connection used for verification. Run all projection
  statements in one short, read-only repeatable-read transaction. Document
  which handlers are eligible and forbid switching to a separate pool or cache.
  **Acceptance** Include a runnable multi-statement query. Record backend and
  snapshot identity during verification and both reads while a concurrent
  projection commits. Prove a single coherent result. Ordinary handlers
  remain usable on the primary and cannot opt into strict replica routing
  without implementing the new contract.

## B. Consistency and recovery

- **9.4 — Check every source in the serving snapshot.** Depends on 9.3 and 9.8.
  Resolve `Sent` and composite targets on the primary using the existing
  [consistency rules](../../crates/cqrs-es-flow/src/consistency.rs). Validate
  database lineage and projection generation. Require each declared source
  to cover the target, including [idle partitions](0005-partitioned-subscriptions.md)
  when enabled. End an insufficient transaction before polling again.
  **Acceptance** Pause replay before capture, after capture before projection
  commit, and between two required projection commits. No strict handler runs
  early. Verify a duplicate, a proven zero-event command, missing capture,
  empty sources with a target, a parked source and a retired generation.
  A high replay position alone never satisfies the wait.

- **9.5 — Share a single timeout and cancellation budget.** Depends on
  9.2 and 9.4. Cover target resolution, pool acquisition, polling, backoff,
  fallback and query execution with one monotonic deadline. Revalidate on
  every new endpoint. Distinguish stale progress, unavailable source,
  cancellation, timeout and handler failure. Avoid retrying a started handler.
  **Acceptance** Hold a checkpoint back until nearly the deadline and force
  primary fallback. Verify no timeout reset or silent downgrade. Cancel during
  each phase and check for leaked pool slots or open transactions. A failed
  verification invokes no handler. A handler failure is returned once.

- [x] **9.6 — Fence topology changes.** Depends on 9.5. Define a trusted
  cluster identity and topology generation. Quarantine old pools on promotion,
  divergence or logical restore. Use an authoritative routing decision to
  reject stale generations even when a disconnected replica reports itself
  healthy. Require proof the issuing history survives, or reject outstanding
  targets whose lineage can no longer be established.
  **Acceptance** Promote with and without the targeted commit replayed.
  Simulate stale connections, a reachable former primary, reused numeric
  positions and [logical restore](../../crates/postgres-es-flow/src/restore.rs).
  No lost or ambiguous target yields success. Record the observed recovery
  time and any lost acknowledged writes separately from query latency.

## C. Qualification and handoff

- **9.7 — Measure offload and document deployment.** Depends on 9.6.
  Automate a primary and two physical replicas with independent replay control.
  Run 0004 tasks 6.2 and 6.15 for primary-only, relaxed, strict and degraded
  reads. Vary read/write mix and projection delay independently of replay lag.
  **Acceptance** Publish three paired runs showing primary CPU and I/O,
  write p99, read p99, projection delay, replay delay, fallback and timeout
  counts, pool waits and recovery time. Include configuration, grants, alerts,
  a failover exercise and rollback to primary-only routing. Document the
  workloads where replica overhead outweighs the measured benefit.

- [x] **9.8 — Introduce lineage-aware consistency receipts.** Depends on 9.1.
  Capture the issuing database history and generation at send time, before
  resolving [Sent](../../crates/cqrs-es-flow/src/command.rs). Bind resolved
  positions to that history in a versioned envelope shared with
  [0008](0008-database-sharding.md). Define how to prove a write survived
  promotion and distinguish a lost write from a successful zero-event command.
  Preserve local token round trips. Reject ambiguous legacy inputs on strict
  routes unless the caller can establish their issuing history.
  **Acceptance** Promote before and after replaying an acknowledged write,
  then reuse its numeric position on a divergent history. Test both a token
  and an unresolved send. A missing write cannot become a zero-event success.
  Verify a proven surviving receipt still works, while an ambiguous receipt
  fails before the handler runs, including after primary fallback.

See the [PostgreSQL test drivers](../../tests/topology/README.md) and
[benchmark results](../../BENCHMARKS.md).
