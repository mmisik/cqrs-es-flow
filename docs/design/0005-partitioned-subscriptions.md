# Design 0005 — Phase 7 — Partitioned subscriptions and parallel projections

**Status** Core implementation complete. Keep ordered delivery by default.
Revisit 7.9 when an independent projection falls behind with spare workers.
The criteria below describe the design and deployment checks. The [partition tests](../../crates/postgres-es-flow/tests/views/partitions.rs)
exercise delivery, parking and recovery.

Expands [0004, tasks 6.5–6.7](0004-scaling-roadmap.md). Compare partitions
against the deployment's ordered 6.4 baseline only when a projection's
backlog grows while workers are idle.

## Contract

A logical subscription may opt into a fixed number of independently checkpointed
partitions in one database. Each stream has one partition. Each projection row
has one writer partition. Preserve order within a partition and atomic commit of
projection writes with progress. Readers can observe different partitions at
different points until a consistency wait succeeds.

| Projection | Initial mode | Reason |
| --- | --- | --- |
| Order details keyed by order stream | Partitioned | Each stream owns its rows |
| Last order per customer from multiple orders | Ordered | Two streams can overwrite the same customer in the wrong order |
| Workflow starters and `flow.waits` | Ordered | Their decisions can depend on events from multiple streams |

Keep ordinary subscriptions, their names and checkpoints unchanged. Physical
table layout is independent of this feature. A single hot stream stays serial.

## A. Routing and storage

- **7.1 — Define the opt-in API and ownership rules.** Extend the
  [worker builder](../../crates/cqrs-es-flow/src/worker.rs) with explicit
  registration for partition-safe projections. Require a stable mapping from
  stream to owned rows. Limit the first release to supported handlers whose
  ownership can be checked. Keep arbitrary SQL and shared-row updates ordered.
  **Acceptance** Compile the existing checkout unchanged. Register ordered and
  partitioned projections together. Reject zero or excessive counts, conflicting
  registrations and reserved handlers before work starts. Check event-dependent
  mappings before mutating rows. Defer broader preflight validation.
  Compare a one-partition run with ordered replay, including filtered events.

- **7.2 — Specify deterministic routing.** Depends on 7.1. Define a
  versioned hash over length-prefixed UTF-8 bytes of aggregate type and ID.
  Specify byte order, digest extraction and unsigned reduction to a partition.
  Persist the algorithm, count and generation under the logical name.
  **Acceptance** Publish fixed input, digest and partition vectors for counts
  1, 3, 4 and 16. Include Unicode, ambiguous concatenations and high-bit
  values. Rust and PostgreSQL return identical results after restart. Concurrent
  registrations with conflicting parameters cannot both succeed.

- **7.3 — Provision and verify partition progress.** Depends on 7.2.
  Add versioned schema changes alongside the [baseline](../../crates/postgres-es-flow/migrations/0001_initial.sql).
  Key progress by subscription, generation and partition. Include retry state,
  parking and covered log position. Add an indexed routing path and specify
  how existing rows, concurrent capture and backfill become visible together.
  **Acceptance** Upgrade a populated database under writes. Every captured
  event belongs to exactly one partition per configuration before activation.
  The verifier detects missing partitions, incompatible indexes and incomplete
  backfill. Rerunning provisioning preserves progress and shipped migration hashes.

## B. Delivery and consistency

- **7.4 — Read a safe prefix efficiently.** Depends on 7.3. Extend the
  [log reader](../../crates/postgres-es-flow/src/log.rs) and idle probe. Keep
  numeric `(tx, position)` order, the transaction horizon and predecessor checks.
  Establish a readable upper bound and examine matching rows in the same
  database snapshot. Stop before any unhandled row, including a failed guard.
  **Acceptance** Hold the oldest writer open while another commits. Exercise
  rollback gaps, out-of-order predecessors, erased events and a batch ending
  mid-transaction. Check generic and custom plans on sparse and busy partitions.
  Neither polling nor fetching a small batch scans the entire unrelated backlog.

- **7.5 — Claim, retry and resume one partition.** Depends on 7.4.
  Adapt [subscription transactions](../../crates/postgres-es-flow/src/subscription.rs)
  and [worker scheduling](../../crates/cqrs-es-flow/src/worker/exec.rs).
  Lock one checkpoint per batch. Fence progress and failure updates by
  generation and expected cursor. Rotate claims fairly within bounded pool,
  batch and handler budgets. Expose partition status, park and resume operations.
  **Acceptance** With four partitions and eight workers, use barriers to prove
  simultaneous work across partitions and exclusive work within each. Race
  first claims, timeout a handler, kill workers before and after commit and
  deliver a stale failure. Park one partition and show others still drain.
  Resume without replaying committed updates or starving a cold partition.

- **7.6 — Enforce projection row ownership.** Depends on 7.5. Extend
  [PgViewHandler](../../crates/postgres-es-flow/src/view.rs) and its
  `flow_view_rows` checks to distinguish partitions of the same subscription.
  Check ownership before mutating a row. Write the ledger, view and checkpoint
  together. Define adoption and erasure for partitioned views.
  **Acceptance** Force two partitions to target one customer row and race its
  first insert. A conflicting writer rolls back and reports the mismatch.
  For supported mappings, append event labels in order and compare every
  resulting string and version with serial replay after retries and restarts.

- **7.7 — Make logical waits cover idle partitions.** Depends on 7.6.
  Integrate with [consistency waits](../../crates/cqrs-es-flow/src/consistency.rs).
  Track the greatest safely examined prefix, including filtered rows. An empty
  partition may advance to the bound from 7.4 only with proof that no matching
  row remains through it. A full or time-limited batch must respect its actual
  stopping point. Use the minimum coverage of all active partitions.
  **Acceptance** For a target T, hold one partition below T while the others
  pass it. The wait stays pending. Empty and fully filtered partitions eventually
  reach T. Test a delayed commit, missing checkpoint, parked partition, unknown
  source, timeout and generation switch. No failed wait invokes the query.

## C. Rollout and qualification

- [x] **7.8 — Rebuild and switch generations.** Depends on 7.7 and 7.10. Reject live
  count or algorithm changes. Build a fresh view and ledger, replay to a common
  cutover position and switch readers with the active generation. Drain or
  fence older binaries that still use the ordered checkpoint. Define rollback
  and how logical restore rebases or rebuilds every partition.
  **Acceptance** Rebuild from 1 to 4 to 3 partitions under writes. Interrupt
  each switch, restart stale workers and restore into a fresh cluster. Readers
  never combine generations. Rollback serves only a caught-up view. Neither
  old workers nor retired checkpoints can advance active progress.

- **7.9 — Deferred capacity comparison.** Depends on
  7.8. Run 0004 tasks 6.2 and 6.15 with 1, 4 and 16 partitions, fewer and more
  workers than partitions, uniform input and 50% of writes on one stream.
  Separate committed backlog, readable backlog and handler delay. Keep metrics
  bounded by configured partitions and omit stream IDs.
  **Acceptance** Publish three paired runs against 6.4 with throughput,
  commit-to-view p99, drain time, pool waits, CPU, index size and capture cost.
  Include a runnable example and recovery steps. Identify where parallelism
  helps and where skew or overhead favors ordered delivery.

- [x] **7.10 — Version projection definitions and enforce worker compatibility.**
  Depends on 7.3. Bind each generation to an explicit projection revision,
  source types, normalized event filter, view destination and row ownership
  rules. Require a revision change for incompatible handler code. Validate
  registration and claims against the stored definition. Fence stale workers
  before they can skip a newly eligible event or update the wrong view.
  **Acceptance** Run old and new binaries together with identical partition
  counts. Change the [event filter and view mapping](../../crates/cqrs-es-flow/src/query.rs)
  independently. A mismatched worker cannot claim, advance or record failure
  for the active generation. A compatible rolling restart resumes in place.
  Rebuild incompatible definitions under 7.8 and compare rows and versions
  with serial replay, including an event the old filter would have skipped.

See the [PostgreSQL test drivers](../../tests/topology/README.md) and
[benchmark results](../../BENCHMARKS.md).
