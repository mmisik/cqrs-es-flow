# Design 0009 — Phase 11 — Cross-shard workflows and online rebalancing

**Status** [ ] Proposed · **Priority** Later

Expands [0004, tasks 6.13–6.14](0004-scaling-roadmap.md). Requires qualified
[0008 fixed ownership and scoped receipts](0008-database-sharding.md).
Deliver durable messaging first. Qualify a stopped transfer before online copy.

## Contract

A workflow has one home shard. A remote command crosses a transaction boundary.
Commit outgoing intent with the local decision, then deliver at least once.
Deduplicate at the destination for the entire supported redelivery window.
External effects require their own idempotency contract. No distributed commit,
global ordering or automatic balancing is required.

Move one ownership unit at a time. During online copy the source remains the
only writer. Allow a bounded final pause with no writer. If ownership is
uncertain, keep writes fenced until recovery establishes a single owner.

## A. Durable workflow messages

- [ ] **11.1 — Specify the message and workflow contract.** Define a versioned
  envelope carrying a stable message ID, logical destination, originating
  workflow and step, correlation, causation, command ID, expiry and payload
  version. Separate the stable identity from a delivery attempt and route.
  Define authenticated transport, tenant checks, payload limits and redaction.
  **Acceptance** Publish command, reply and compensation fixtures. Replay
  across restarts and route refreshes with the same identity. Reject an
  unauthorized destination, mismatched payload for a reused ID and unsupported
  versions without invoking business code. Local workflow behavior is unchanged.

- [ ] **11.2 — Persist intent with the local decision.** Depends on 11.1.
  Extend the [workflow result](../../crates/cqrs-es-flow/src/workflow/next.rs)
  and [decision transaction](../../crates/postgres-es-flow/src/queue.rs) to
  write an outbox row with the state transition and reply wait. Fence by
  claim token and generation. Keep network delivery outside the transaction.
  **Acceptance** Roll back after each write and crash immediately after
  commit. Observe either the original state with no intent or one committed
  transition with its complete intent and wait. A stale claim cannot send.
  Retrying the same decision cannot allocate a second logical message.

- [ ] **11.3 — Implement bounded delivery and destination deduplication.**
  Depends on 11.2. Claim messages under expiring leases. Retry with jitter,
  concurrency limits and per-destination budgets. Commit an inbox key, the
  destination effect and durable reply together. Provide an append path
  participating in that transaction. Acknowledge only after durable commit.
  **Acceptance** Race two dispatchers. Crash before and after destination
  commit and lose the acknowledgement. Repeated delivery returns the stored
  outcome, including rejection and zero-event success. Verify one committed
  effect per retained key, one capture per event and correct snapshot state.
  A disconnected destination cannot exhaust capacity for healthy routes.

- [ ] **11.4 — Resolve replies, expiry and compensation.** Depends on 11.3.
  Correlate replies to the exact workflow execution and step. Serialize
  reply, timeout and operator intervention at the home shard. Distinguish an
  unknown remote outcome from rejection. Define late-success reconciliation,
  compensation IDs, retry exhaustion, inspection and manual redrive.
  **Acceptance** Split the [checkout](../../examples/checkout/) across two
  shards. Delay, reorder and duplicate commands and replies. Race timeout
  with payment success, restart both clusters and redeliver compensation.
  Verify one winning transition, no duplicate charge or refund, and a visible
  recovery action for every unresolved outcome.

- [ ] **11.5 — Protect pending work during maintenance.** Depends on 11.4.
  Coordinate [retention](0006-postgresql-partitioning-retention-archival.md)
  with retries, expiry, manual redrive, restores and maximum outage. Keep
  deduplication evidence until every permitted replay is excluded. Define
  erasure of payloads, replies and diagnostics without re-enabling delivery.
  **Acceptance** Race pruning with an unacknowledged effect. Block unsafe
  pruning and reject expired redrives after evidence is removed. Restore an
  older source outbox against a newer destination. Demonstrate safe replay
  and refusal to resume if destination deduplication evidence is incomplete.

## B. Fenced ownership transfer

| Transfer state | Permitted writer | Recovery rule |
| --- | --- | --- |
| Planned or copying | Source | Discard isolated copy or resume from recorded progress |
| Source fenced and reconciling | Neither | Resume or prove destination inactive before reopening source |
| Destination active | Destination | Recover forward, including after an uncertain activation response |
| Retired | Destination | Deny stale routes and remove old copies under retention policy |

- [ ] **11.6 — Implement a resumable stopped transfer.** Depends on 11.5 and 11.11.
  Persist a transfer ID, owner, expected generation, phase and reconciliation
  manifest. Serialize transitions in the authoritative ownership map. Fence
  old transactions, direct writers, claims, timers, inbox and outbox delivery,
  operator actions and maintenance. Drain or invalidate outstanding leases.
  Stage a consistent copy in isolation while unrelated owners continue.
  **Acceptance** Start two competing moves. Interrupt every transition and
  restart the coordinator. Race a stale writer and worker completion with
  fencing. At most one owner accepts changes. Confirm no writes during the
  fenced interval and continued progress for unrelated tenants on both shards.

- [ ] **11.7 — Translate database-local state.** Depends on 11.6. Inventory
  events, capture, snapshots, deduplication, projections, workflow lineage,
  history, waits, deadlines, messages and erasures. Preserve stream sequences
  while assigning destination-local log positions. Translate the visibility
  semantics of `flow_sagas.claim_snapshot` and `flow_waits.after_snapshot`.
  Remap `flow_commands.tx` so imported IDs cannot match a new transaction's
  [same-transaction exception](../../crates/postgres-es-flow/migrations/0001_initial.sql).
  The [whole-database restore helper](../../crates/postgres-es-flow/src/restore.rs)
  cannot be applied wholesale to a live destination.
  **Acceptance** Force overlapping transaction IDs and positions on both
  clusters. A previously delivered multi-event command remains deduplicated.
  An armed wait ignores events visible at first claim and observes a qualifying
  late commit exactly once. Preserve deadline generation and due time.
  Untranslatable state blocks activation without changing unrelated work.

- [ ] **11.8 — Reconcile and activate a new generation.** Depends on 11.7 and 11.12.
  Verify per-stream digests, counts, command outcomes, pending work, erasures
  and projection coverage. Prevent imported history from starting workflows
  or reapplying combined projection effects. Rebuild or translate affected
  checkpoints. Translate old receipts only with a proven mapping, otherwise
  return an explicit stale-generation error. Publish the new route durably
  before enabling destination writes. Keep the old owner fenced.
  **Acceptance** Corrupt one staged row and verify activation stops. Retry
  an unresolved send, pending reply, timer and old token on both sides of
  cutover. Check that new writes follow the imported head. Demonstrate rollback
  before activation and forward recovery after a lost activation response
  and after the first destination write. No old receipt silently succeeds.

## C. Online transfer and qualification

- [ ] **11.9 — Add online copy and bounded catch-up.** Depends on 11.8.
  Pair a consistent base copy with a gap-free, ordered record of committed
  changes through the final fence. Include updates and deletes to workflow,
  messaging, projection and privacy state outside the event log. Persist copy
  offsets and bound retained changes, bandwidth, disk and final write pause.
  Abort safely if the copy cannot converge.
  **Acceptance** Run live traffic during copy. Crash and resume the copier,
  commit a transaction spanning the copy boundary, erase a stream, wake a
  workflow and deliver a message mid-move. Compare with a stopped reference.
  Simulate missing changes, disk pressure and a destination slower than the
  source. Enforce the declared pause budget or abort before activation.

- [ ] **11.10 — Exercise combined failures and publish runbooks.** Depends
  on 11.9. Run 0004 task 6.15 and a 24-hour two-cluster soak with bursty
  traffic, skew, worker loss, network interruption, promotion and repeated
  moves in both directions. Document alerts, capacity limits, manual recovery,
  quarantine and eventual cleanup of old copies and transfer artifacts.
  **Acceptance** Publish the failure timeline, oldest pending intent, retries,
  duplicate suppression, transfer bytes, catch-up time, write pause, recovery
  time and per-owner reconciliation. Account for every committed intent.
  Verify no dual writers, lost committed events, repeated retained effects or
  restored erased data. Record separate release decisions for messaging,
  stopped transfer and online transfer.

## D. Ownership and checkpoint prerequisites

- [ ] **11.11 — Qualify ownership authority and fencing under network partitions.**
  Depends on [0008 task 10.3](0008-database-sharding.md). Define where the
  authoritative ownership decision is persisted and how coordinators compare
  generations before transitions. Require durable evidence of source fencing
  before activation. A stale map, expired lease or missing acknowledgement
  alone cannot authorize either side to resume. Specify recovery when the
  authority itself is restored from an older backup.
  **Acceptance** Isolate each coordinator from the authority at every phase
  while both databases remain reachable. Race stale clients, competing moves
  and delayed activation acknowledgements. Restore an outdated ownership map.
  Attempt writes and claims on both sides throughout. At most one accepts
  them, and recovery never reuses or decreases the last granted generation.

- [ ] **11.12 — Migrate one tenant behind a shared subscription checkpoint.**
  Depends on 11.7. The [checkpoint](../../crates/postgres-es-flow/src/subscription.rs)
  belongs to a subscription that may process many tenants. Track the moving
  tenant's processed and outstanding work separately. Preserve local progress
  for unrelated tenants on both shards. Define how replay, parked batches,
  workflow starters, wait matching and combined views distinguish imported
  history from new work, including [partitioned subscriptions](0005-partitioned-subscriptions.md).
  **Acceptance** Interleave events for a moving tenant and a stationary one
  on the same subscription and partition. Keep unrelated destination traffic
  active. Move while the source is behind, parked or mid-batch. Resume after
  a crash at cutover. Compare non-idempotent view counts, versions, workflow
  starts and wakes with an unmoved reference. No unrelated cursor skips ahead
  or rewinds, and each eligible event has one committed projection effect.

## Verification record

Pending. Attach the revision, cluster topology, message fixtures, crash matrix,
ownership transition log, reconciliation reports, rollback drills and soak data.
