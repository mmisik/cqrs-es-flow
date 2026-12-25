# Design 0009 — Phase 11 — Cross-shard workflows and online rebalancing

**Status** Complete. The [accelerated test](../../BENCHMARKS.md#storage-shards-and-recovery) passed. A 24-hour wall-clock soak is optional for deployment qualification.
Online transfers remain experimental. Deployment-specific cutover qualification
belongs to [roadmap task 6.14](0004-scaling-roadmap.md#f-cross-shard-workflows-and-moving-ownership).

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

- [x] **11.1 — Specify the message and workflow contract.** Define a versioned
  envelope carrying a stable message ID, logical destination, originating
  workflow and step, correlation, causation, command ID, expiry and payload
  version. Separate the stable identity from a delivery attempt and route.
  Define authenticated transport, tenant checks, payload limits and redaction.
  **Acceptance** Publish command, reply and compensation fixtures. Replay
  across restarts and route refreshes with the same identity. Reject an
  unauthorized destination, mismatched payload for a reused ID and unsupported
  versions without invoking business code. Local workflow behavior is unchanged.

- [x] **11.2 — Persist intent with the local decision.** Depends on 11.1.
  Extend the [workflow result](../../crates/cqrs-es-flow/src/workflow/next.rs)
  and [decision transaction](../../crates/postgres-es-flow/src/queue.rs) to
  write an outbox row with the state transition and reply wait. Fence by
  claim token and generation. Keep network delivery outside the transaction.
  **Acceptance** Roll back after each write and crash immediately after
  commit. Observe either the original state with no intent or one committed
  transition with its complete intent and wait. A stale claim cannot send.
  Retrying the same decision cannot allocate a second logical message.

- [x] **11.3 — Implement bounded delivery and destination deduplication.**
  Depends on 11.2. Claim messages under expiring leases. Retry with jitter,
  concurrency limits and per-destination budgets. Commit an inbox key, the
  destination effect and durable reply together. Provide an append path
  participating in that transaction. Acknowledge only after durable commit.
  **Acceptance** Race two dispatchers. Crash before and after destination
  commit and lose the acknowledgement. Repeated delivery returns the stored
  outcome, including rejection and zero-event success. Verify one committed
  effect per retained key, one capture per event and correct snapshot state.
  A disconnected destination cannot exhaust capacity for healthy routes.

- [x] **11.4 — Resolve replies, expiry and compensation.** Depends on 11.3.
  Correlate replies to the exact workflow execution and step. Serialize
  reply, timeout and operator intervention at the home shard. Distinguish an
  unknown remote outcome from rejection. Define late-success reconciliation,
  compensation IDs, retry exhaustion, inspection and manual redrive.
  **Acceptance** Split the [checkout](../../examples/checkout/) across two
  shards. Delay, reorder and duplicate commands and replies. Race timeout
  with payment success, restart both clusters and redeliver compensation.
  Verify one winning transition, no duplicate charge or refund, and a visible
  recovery action for every unresolved outcome.

- [x] **11.5 — Protect pending work during maintenance.** Depends on 11.4.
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

- [x] **11.6 — Implement a resumable stopped transfer.** Depends on 11.5 and 11.11.
  Persist a transfer ID, owner, expected generation, phase and reconciliation
  manifest. Serialize transitions in the authoritative ownership map. Fence
  old transactions, direct writers, claims, timers, inbox and outbox delivery,
  operator actions and maintenance. Drain or invalidate outstanding leases.
  Stage a consistent copy in isolation while unrelated owners continue.
  **Acceptance** Start two competing moves. Interrupt every transition and
  restart the coordinator. Race a stale writer and worker completion with
  fencing. At most one owner accepts changes. Confirm no writes during the
  fenced interval and continued progress for unrelated tenants on both shards.

- [x] **11.7 — Translate database-local state.** Depends on 11.6. Inventory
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

- [x] **11.8 — Reconcile and activate a new generation.** Depends on 11.7 and 11.12.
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

- [x] **11.9 — Add online copy and bounded catch-up.** Depends on 11.8.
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

- [x] **11.10 — Exercise combined failures and publish runbooks.** Depends
  on 11.9. Run 0004 task 6.15 and accelerate a nominal day of bursty
  traffic, skew, worker loss, network interruption, promotion and repeated
  moves in both directions. Document alerts, capacity limits, manual recovery,
  quarantine and eventual cleanup of old copies and transfer artifacts.
  **Acceptance** Publish the failure timeline, oldest pending intent, retries,
  duplicate suppression, transfer bytes, catch-up time, write pause, recovery
  time and per-owner reconciliation. Account for every committed intent.
  Verify no dual writers, lost committed events, repeated retained effects or
  restored erased data. Record separate release decisions for messaging,
  stopped transfer and online transfer.

  - [x] Run 6.15 and publish the
    [operator runbook](#operator-runbook).
  - [x] Complete 8,640 producer ticks and 24 moves within two hours.
    Sample pending intents on both primaries and reconcile each command
    with one effect. Check that retries have no extra effects and the backlog drains.

## D. Ownership and checkpoint prerequisites

- [x] **11.11 — Qualify ownership authority and fencing under network partitions.**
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

- [x] **11.12 — Migrate one tenant behind a shared subscription checkpoint.**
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

## E. Repeated transfers and release readiness

- [x] **11.13 — Run real workflows across repeated transfers.** Depends on
  11.4, 11.8 and 11.9. Start workflows from captured events and issue
  commands through `Next::remote`. Resume with fresh workers and routing
  after each move. Keep logical identity independent of physical placement.
  **Acceptance** Alternate stopped and online moves with pending sends,
  committed effects and missing acknowledgements. Exercise local and remote
  delivery, timely success and timeout followed by late success. Verify
  stable instance and command IDs, one effect per retained key, one linked
  compensation for the late success, terminal workflows and no pending work.
  Do not seed workflow, outbox, inbox or reply rows directly.

- [x] **11.14 — Measure online transfers under continuous load.** Depends on
  11.13. Drive moving workflows and unrelated owners independently of copy
  and delivery. Vary write rate, skew, group size and copier bandwidth.
  **Acceptance** Publish reproducible rates, lag, oldest intent age, journal
  growth, disk use, preparation time and end-to-end pause. Demonstrate both
  convergence and safe abort under excess load. Reconcile acknowledged
  writes and effects after recovery and measure unrelated owner progress.

- [x] **11.15 — Retire transfer artifacts safely.** Depends on 11.8 and
  11.9. Inventory retired generations, archives, stages and online spools.
  Provide a scoped, resumable cleanup procedure with a dry run, retention
  checks, erasure handling and operator evidence.
  **Acceptance** Refuse cleanup with uncertain authority or live recovery
  dependencies. Interrupt and repeat cleanup across return moves. Preserve
  active rows, fencing, subscription coverage and permanent message keys.
  Verify that restore cannot resurrect erased data or reopen a retired owner.

- [x] **11.16 — Repeat accelerated qualification and review release gates.**
  Depends on 11.13–11.15. Repeat 6.15 and the accelerated moving workflow
  run with cross-shard pending-age sampling. Reconcile the 6.13 and 6.14
  roadmap entries with the results.
  **Acceptance** Publish the raw timeline, per-owner reconciliation and
  capacity limits. Record independent rollout decisions for messaging,
  stopped transfers and online transfers. Report any optional deployment
  endurance results separately from accelerated evidence.

## F. Retry and recovery

- [x] **11.17 — Start another move after rollback.** Reuse the existing
  stopped and online entry points with an agreed Cancelled decision.
  Keep the writer and generation unchanged until a new grant. Allocate
  a fresh transfer ID and retain each cancellation's evidence.
  **Acceptance** Interrupt a new plan after the source commit, recover
  it and reject stale operations from the cancelled move. Complete both
  stopped and online retries. Retiring a prior cancelled stage must
  leave the successful transfer and live data intact.

- [x] **11.18 — Reconcile retirement history after control restore.**
  Before relying on independent control backups, restore C behind several
  moves including interrupted cleanup. Compare the recovered inventory
  with independently retained decisions and receipts.
  **Acceptance** Identify missing history even if current ownership agrees.
  Demonstrate safe reconciliation or block affected cleanup and restore
  approval with explicit repair instructions. Never infer deletion rights
  from an orphaned stage.
  Both transfer drills simulate a stale C and restore the matching ledger.
  [Reconciliation](#recovering-an-older-control-database-1118)
  remains an offline operator check using independent evidence.

### Scope decisions

Cutover timing and admission limits (formerly 11.19) are part of
[6.14](0004-scaling-roadmap.md#f-cross-shard-workflows-and-moving-ownership), where the deployment
defines its outage budget. We dropped the proposed combined workload
(11.20). The real workflow drills in 11.13 and 11.14 cover transfers,
compensation and load. The synthetic drill in 11.16 covers promotion
and repeated failures separately.

## Release decisions

| Capability | Decision | Evidence still required |
| --- | --- | --- |
| Fixed-owner messaging | Hold production rollout. Allow controlled trials with permanent inbox keys. | Reconcile every intent under representative load and meet the application's oldest-intent objective. |
| Stopped transfer | Rehearsal only, one shared group per installation. | Rehearse the largest owner, rollback, restore and quarantine on deployment hardware within its outage and storage budgets. |
| Online transfer | Experimental. Keep the stopped procedure as the fallback before grant. | Demonstrate convergent lag and an acceptable full outage under sustained skew, including commit failure and recovery on the largest group. |

## Operator runbook

### Before admission

* Follow [shared preparation](../../crates/postgres-es-flow/README.md#prepare-once).
  Use `install_event_moves` once **instead of** `install_stopped` only for
  the event-only rehearsal. Keep A, B and C endpoint order fixed. Verify
  all three decisions and the active owner's generation. With `install_stopped`,
  [repeat moves](../../crates/postgres-es-flow/README.md#repeated-transfers)
  can use either transfer procedure. Purge the completed online spool
  before the next start. With `install_event_moves` use only the online API.
  The event-only mode refuses to grant with moving workflow, deadline,
  message, view or snapshot rows. Do not mix modes on a pair.
* Reserve two operator connections on each possible destination in addition
  to runtime pools. The fixture allows 64 MiB of base, 32 MiB of cumulative
  journal, 1 MiB batches, 4 MiB/s logical images and 120 s of preparation.
  These are test ceilings. Measure the largest image pair and growth over
  the whole move. Budget separately for the full import, source quarantine,
  retained old generations, indexes, dead tuples, WAL, replication and
  backups. Stop if storage reserve cannot absorb a failed attempt.
* Record owner, transfer ID, endpoint pins, expected inventory, last
  acknowledged command IDs, inbox seals and the approved pause and age
  objectives. Rehearse recovery on copies. Keep applications away from
  staging and block administrative writes during the move.

### Alert and intervene

| Signal | Action |
| --- | --- |
| Oldest pending exceeds the delivery objective, retries rise or no forward progress over two 10 s leases | Check destination health, worker slots, clock skew and inbox integrity. Inspect pending records by destination. After twelve attempts require operator review before redriving the same ID. |
| Lag grows over successive samples, quota approaches exhaustion or standby replay falls behind | Stop new moves. Check rates, disk and WAL reserve. Discard the private copy before grant if the remaining budget cannot cover the measured tail and final coverage. |
| Owner disagreement, corrupt stage, missing journal row, mismatched inbox evidence, unexpected effect or erased payload | Page immediately. Fence affected access and delivery. Preserve evidence and resolve the discrepancy before reopening. Never bypass triggers, replace a command ID or force a generation. |
| Lost reply to cutover, pause overrun or failed promotion | Keep affected traffic closed. Compare pinned witnesses with `recover()`. Escalate a missing witness or uncertain physical history. Time alone conveys no grant. |

### Manual recovery and retirement

1. Stop the affected dispatcher or router. Save the failure timeline,
   exact IDs, per-stream heads and hashes, checkpoint coverage and WAL
   positions. For promotion, prove replay through all acknowledged commits
   and externally fence the former primary before admitting its replacement.
   If that proof is missing, remain fenced. Never run two writable clones.
2. On the original pinned endpoints call `recover()`. Before grant, use
   [stopped rollback](../../crates/postgres-es-flow/README.md#execute-and-resume)
   or discard and restart the online copy after confirming A still owns
   the original generation (B on a reverse move). After rollback use the
   agreed Cancelled decision for a new plan or online copy. Keep the
   cancelled UUID for retirement and record the fresh UUID for recovery.
   After grant repair the
   target and recover forward. Publish a fresh routing revision, invalidate
   old receipts and rebuild combined views under a fresh identity.
3. Reconcile IDs, outcomes, effects, event counts, stream heads, tombstones,
   waits, timers and view coverage. Refresh inbox seals. Redrive only the
   original unresolved IDs. If a retained effect lacks its inbox record,
   quarantine the pair and restore consistent evidence before retrying.
4. Isolate old data, `flow_transfer_archive` and staging from application roles, exports and restore
   candidates. Keep the active witnesses, permanent inbox keys and
   deduplication evidence. Apply erasure requests to retained copies and
   restore procedures. Once all witnesses agree and reconciliation is
   archived, use `discard_online(&active, id)` for that specific spool.
5. Follow the [scoped retirement procedure](#retiring-one-transfer).
   Never truncate a shared primary or remove subscription coverage.

### Retiring one transfer

Use the [operator API](../../crates/postgres-es-flow/README.md#retiring-transfer-artifacts)
on fresh shared installations. Keep the control ledger, transfer tables and
`flow_retirement_gate` private. Application roles must have no privileges
on these tables or ownership of the guard functions.

1. Reconcile all three witnesses with `current()`. Recover disagreements
   before proceeding. Pause maintenance, projection rebuilds and schema
   changes. Drain readers of the old generation, including exported
   snapshots. Confirm independent recovery evidence, retention deadlines
   and any holds with the operator responsible for the data.
2. Save `retirement_inventory(&current)` with the installation decision,
   time, operator and ticket outside the pair. It reports private stage
   counts, spool UUID, seal state, logical bytes and rows, and work remaining
   per completed transfer. Resolve an outstanding spool separately.
   Resume or deliberately abandon a live copy. Only use `discard_online`
   for that UUID after checking the decision and applicable retention.
   Quarantine any unaccounted artifacts.
3. Use `retire_transfer(&current, id, minimum_age)` once per approved UUID.
   The minimum is supplied by policy and checked against the control
   clock since publication, rounding up to whole seconds. A zero window
   is appropriate only for immediate disposal. The API cannot discover
   external holds. A cancelled plan has no retired generation.
4. On interruption, repeat the inventory and retry the same UUID under
   the latest agreed decision. A may have committed while B rolled back.
   Keep the initial inventory and each receipt. The control ledger records
   completion and counts for the final attempt only. Verify zero remaining
   rows, intact coverage and permanent keys, and refresh combined projections
   affected by the erasure revision. Reappearing data after completion
   requires quarantine.
5. For erasure, complete the live aggregate, view, workflow and message
   erasure procedures as applicable. Retire **every** historical copy that
   could contain the subject. Apply the same erasure to exports, replicas,
   backups and WAL under the governing policy. Retained keys and tombstones
   still contain identifiers. Keep identifiers opaque. SQL deletion alone
   cannot securely erase backup media or old MVCC tuples.

### Checking a retirement restore

Stop all writes and workers on both primaries. Finish retirement and take
an exact physical backup of the quiescent installation. Save the agreed
decision and `retirement_seal(&current)` independently of all three
databases while still quiescent. Invalidate previous restore approvals
after a move or erasure. Only the latest approved external evidence may
authorize a restore check.

Before admitting traffic, isolate the restored primaries from the original
writers and invoke `verify_retirement_restore(&saved_decision, saved_seal)`.
Never derive the expected evidence from the restore. The check requires
the pinned systems, databases, guards, owners and decision, no unfinished
retirements or private copies, and matching contents of the transfer ledger,
coverage, erasure revision, streams, command keys, snapshots, registered
views, workflows and messages. It reads and sorts row hashes across these
tables. Budget temporary space and keep the databases offline throughout.
Reject any mismatch. An older image, a different recovery point or logical
rebase needs separate reconciliation and erasure replay in quarantine.
Check application-owned tables, external effects, inbox seals and replication
history separately. This check grants no write access.

### Recovering an older control database (11.18)

Keep an independent copy of the agreed decision and complete
`flow_retirements` rows, including timestamps and receipt evidence, at
each approved recovery point. After restoring C alone, keep the installation
offline and suspend cleanup. Even when `recover()` and `current()` agree,
recovery can republish only the current decision.

Compare `retirement_inventory` by transfer UUID with the saved history.
Check the full ledger too, including decisions, retention start times and
receipts. A missing receipt can look like unfinished work. A stage without
a matching decision gives no authority to delete it. On any discrepancy,
restore C from a complete backup with WAL replay to the matching point
and repeat the comparison. If that point is unavailable, keep the installation
quarantined. Never reconstruct rows from stages or issue a replacement
seal to approve the restore. For a sealed backup, repeat the independent
restore check above before admitting traffic.

The stopped and online drills simulate a row-level restore of C from
generation 12 to 9 during interrupted cleanup. After ownership recovery,
two move records, a cancellation and the receipt for retired generation 8
are still missing. Restoring
the matching C image allows cleanup to finish. Removing just the cancellation
after cleanup also fails verification against the saved seal. These drills
exercise the reconciliation procedure, without testing physical backup tooling.

See the [PostgreSQL test drivers](../../tests/topology/README.md) and
[benchmark results](../../BENCHMARKS.md).
