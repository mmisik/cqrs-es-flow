# Design 0006 — Phase 8 — PostgreSQL table partitioning, retention and archival

**Status** Layout evaluation complete. Keep ordinary tables and retain event
and log history online. The remaining production checks below are deferred
until storage, maintenance or recovery exceeds a measured budget. The
archive rehearsal does not authorize removal.

Expands [0004, tasks 6.8–6.9](0004-scaling-roadmap.md). Use the deployment's
6.4 baseline to identify which relations exceed storage, vacuum, backup or
restore budgets.

## Contract

Evaluate each relation independently. Preserve the existing schema by default,
the [baseline migration](../../crates/postgres-es-flow/migrations/0001_initial.sql)
checksum and the consumer's ownership of event and snapshot tables. Qualifying
a partition layout does not authorize deletion. Prototype archival and removal
on disposable copies only. Keep production event and log history online.

| Relation | Candidate or existing operation | Invariant |
| --- | --- | --- |
| `events` | Hash by aggregate type and ID | Unique sequence within a stream and full replay |
| `aggregate_snapshots` | Hash by the same fields | One disposable row per stream |
| `flow_log` | Evaluate separately, retain ordinary table by default | Unique position, unique stream sequence and ordered scans |
| `flow_commands` | Bounded age-based pruning | Reject redelivery throughout the promised retry window |
| `flow_sagas`, `flow_history`, `flow_waits` | Prune eligible finished instances together | Preserve active work and required audit history |

## A. Layout and maintenance

- **8.1 — Account for growth and set budgets.** Measure heap, large
  values, indexes, dead tuples, WAL, replicas, backups and temporary migration
  space separately. Include the payload copy in `flow_log`, view ledgers,
  snapshots and workflow history. Record retention requirements by relation.
  **Acceptance** Publish bytes per million events, peak disk usage, vacuum
  duration, backup and restore times for fixed and growing payloads. Compare
  projected monthly growth with measured growth at two scales. Identify the
  first exceeded budget and the competing unpartitioned tuning option.

- **8.2 — Prototype stream-local layouts.** Depends on 8.1. Provide
  optional consumer DDL for hash-partitioned events and snapshots. Preserve
  primary keys and parent-table access. Test each independently and together
  with [0003](0003-aggregate-snapshots.md), including the optional event guard.
  **Acceptance** Compare plain tables with 4 and 16 partitions. Capture
  `EXPLAIN (ANALYZE, BUFFERS)` for a head lookup, tail read, full stream,
  snapshot replacement and erasure. Show pruning to the expected child.
  Race duplicate sequences and concurrent replacements. Verify identical
  state, conflicts and committed row counts after rollback and restart.

- **8.3 — Verify capture across the partition tree.** Depends on 8.2.
  Extend the [installer](../../crates/postgres-es-flow/src/install.rs),
  [schema checks](../../crates/postgres-es-flow/src/verify.rs) and
  [snapshot checks](../../crates/postgres-es-flow/src/snapshot.rs). Inventory
  parent and child constraints, grants, triggers and capture registration.
  Block direct child mutations and partition maintenance that bypass guards.
  **Acceptance** Exercise parent insert, skipped insert, update, delete,
  truncate, attach, detach and backfill. Verify one capture per committed
  event, command deduplication and correct invalidation. Attempt direct child
  writes with the runtime role. Missing children, disabled triggers and unsafe
  grants prevent activation. Reinstalling capture never duplicates a row.

- **8.4 — Decide whether to partition the log.** Depends on 8.1. Compare
  range and hash candidates against both unique keys, the `(tx, position)`
  index, [predecessor probes](../../crates/postgres-es-flow/src/log.rs),
  receipt lookup, erasure and restore. Document how each candidate would
  enforce uniqueness across children and the cost of any auxiliary ledger.
  **Acceptance** Attempt equal positions on distinct streams and duplicate
  stream sequences at distinct positions across boundaries. Exercise late
  commits and generic query plans. Reject layouts that weaken either key,
  ordering or recovery. A documented decision to keep the current table
  satisfies this task when no candidate meets the budgets and invariants.

- **8.5 — Rehearse migration and rollback.** Depends on 8.3–8.4. Start
  with a maintenance window, a consistent copy, stopped writers and workers,
  and a verified rollback point. Preserve sequence generators, indexes, grants,
  dependencies and trigger configuration. Prevent recapture of copied rows.
  Define recovery after writes resume, including reconciliation of new writes.
  **Acceptance** Interrupt the copy and each switch on a populated database.
  Check stream digests, log keys, receipts, pending work and snapshots against
  the source. Append immediately after switching. Record lock duration, WAL,
  spare disk and downtime. Exceeding a declared limit stops activation safely.

## B. Retention and recovery

- **8.6 — Bound routine pruning.** Depends on 8.1. Extend the
  [pruning guide and APIs](../../crates/postgres-es-flow/src/prune.rs) with a
  dry run, separate cutoffs and batch limits. Include manual redelivery,
  operator retry, outage and any outstanding message lifetime in the policy.
  Document when a forgotten command ID can execute again.
  **Acceptance** Race pruning with operator retry and duplicate delivery on
  both sides of each cutoff. Interrupt and resume a pass. Preserve live waits,
  deadlines, retained IDs and their history. Repeating a completed pass at the
  same cutoff removes nothing further. Event and log row counts stay constant.

- **8.7 — Build a history removal preflight.** Depends on 8.4 and 8.6.
  Evaluate event history and log history separately. Inventory full replay,
  new subscriptions, every active and parked checkpoint, predecessor reads,
  pending wait scans, receipts, backfill, lineage and erasure. Account for
  [partitioned progress](0005-partitioned-subscriptions.md) when enabled.
  Detect new readers or an ownership change between planning and execution.
  **Acceptance** Return explicit blockers for a lagging or missing reader,
  an unresolved receipt, an open transaction, an unverified archive and a
  required predecessor. Demonstrate that a snapshot or a high checkpoint
  alone never permits deletion. Recheck a stale plan and refuse it.

- **8.8 — Export verifiable archives and track erasure.** Depends on 8.7.
  Define a versioned manifest with database lineage, consistent export boundary,
  source schema, ordered segment IDs, counts, checksums and stream coverage.
  Preserve transaction grouping, metadata and erased markers. Publish the
  manifest only after verification. Specify access, encryption, key rotation
  and how later erasures reach every retained copy before it can be served.
  **Acceptance** Resume an interrupted export while appends continue. Reconcile
  every included row against the export snapshot. Detect missing, overlapping,
  reordered or corrupted segments and unavailable keys. Race export with
  erasure. Refuse recovery if the latest erasure record cannot be verified.

- **8.9 — Prove restore and publish the decision.** Depends on 8.5, 8.8
  and 8.10–8.11. Restore archive plus online remainder into an isolated cluster. Apply
  [logical restore rules](../../crates/postgres-es-flow/src/restore.rs),
  reconcile erasures, expire invalid receipts and replay from the first
  retained stream event without snapshots. Run 0004 task 6.15 per layout.
  **Acceptance** Compare with a never-archived reference after the same
  erasures. Verify full surviving streams from sequence 1, new and resumed
  projections, workflow wakes, duplicate rejection and the next append.
  A post-export erasure must survive restoration. Record recovery time,
  data loss, retained bytes, restore cost and unsupported layouts. Require
  a separate production rollout decision before any history removal.

- [x] **8.10 — Preserve command deduplication across logical restores.**
  Protect the [capture trigger's same-transaction exception](../../crates/postgres-es-flow/migrations/0001_initial.sql)
  from imported transaction IDs. Repair earlier restores during upgrade and
  repair subsequent restores in the final rebase transaction, including
  restores with no log work. Preserve command keys and retention timestamps.
  **Acceptance** Force a retained command's imported transaction ID to match
  a retry. Require `FLW01` and no new events or captures. A fresh multi-event
  command succeeds. Test a future ID, an upgrade from the unchanged baseline
  and repeated restore completion without rewriting already repaired rows.

- **8.11 — Resume an archive after losing the export snapshot.** Depends
  on 8.8. Persist the export identity, source lineage, snapshot boundary,
  verified segments and continuation point. Distinguish a worker restart
  with a live snapshot from loss of the exporting session. If the original
  snapshot cannot be recovered or reconstructed, restart with a fresh
  manifest and quarantine partial segments from the previous attempt.
  **Acceptance** Kill the exporting session mid-segment and immediately after
  segment publication. Continue appends, commit a previously open transaction
  and erase a stream. Restore the published result plus the online remainder.
  Compare with a consistent reference at the declared boundary, accounting
  for subsequent erasure. Reject mixed snapshots, gaps and overlapping rows.

## Optional consumer DDL

For a new empty consumer schema, append the following clause to the
ordinary events or snapshot table definition after its closing parenthesis.
Retain the primary key `(aggregate_type, aggregate_id, sequence)` for events
or `(aggregate_type, aggregate_id)` for snapshots.

```sql
PARTITION BY HASH (aggregate_type, aggregate_id);
```

Create all leaves before installing triggers or allowing writes. This
example uses four partitions for both tables. Remove an entry from the
array for an ordinary table. Set the modulus to 16 for the larger layout.

```sql
DO $$
DECLARE
    parent_name text;
    parts constant integer := 4;
BEGIN
    FOREACH parent_name IN ARRAY ARRAY['events', 'aggregate_snapshots'] LOOP
        FOR i IN 0..parts-1 LOOP
            EXECUTE format(
                'CREATE TABLE %I PARTITION OF %I FOR VALUES WITH (MODULUS %s, REMAINDER %s)',
                parent_name || '_p' || i, parent_name, parts, i);
        END LOOP;
    END LOOP;
END $$;
```

Use a dedicated DDL owner and a trusted schema. Grant the runtime role its
normal parent and Flow permissions. Do not grant leaf writes, ownership,
trigger management, table maintenance or schema creation. Install capture
and the optional snapshot guard on the parent. Partition management
requires a new offline rehearsal. Never treat a detached child as an archive.

## Offline cutover and recovery

1. Follow the [migration procedure](../../crates/postgres-es-flow/README.md#migrations)
   for the current baseline. Inventory grants, dependent views, foreign
   keys, policies, indexes, defaults, sequences, triggers and owner roles.
   The fixture uses plain consumer tables with no external dependencies.
   `LIKE INCLUDING ALL` and renaming alone cannot transfer all of these.
2. Stop writers, workers and snapshot maintenance. Take a consistent backup
   of all application and Flow relations and test recovery. Set site-specific
   disk and outage limits. Abort before switching if the copy will not fit.
3. In one transaction set lock and statement timeouts, lock the source
   tables in a fixed order, create the destination and copy via its parent
   without capture. Compare the entire source and copy, including stream
   sequences and snapshot contents. Keep the existing log and generators.
4. Switch names, rebuild dependencies and grants, reinstall capture with
   backfill and the same options, and reinstate the intended guards. Expect
   zero newly copied log rows for a previously complete log. Backfill can
   consume sequence numbers even on conflicts. Accept gaps and never rewind
   sequences. Roll back on any mismatch or budget overrun.
5. Before reopening traffic, verify both schemas and reconcile event keys,
   log payloads, receipts, pending work, snapshot state and erasures.
   Monitor lock waits, WAL, free disk, dead tuples, capture failures and
   replica lag. Test a new append through the runtime role.
6. Before commit, roll back the transaction. After commit, pause again
   and reverse-copy the **current** parents into ordinary tables with the
   same checks. A stale pre-switch backup alone would lose later commands
   and revive erasures. For logical recovery follow the [restore guide](../../crates/postgres-es-flow/README.md)
   and rebase before resuming. Keep the parent-only receipt checks in place.

See the [PostgreSQL test drivers](../../tests/topology/README.md) and
[benchmark results](../../BENCHMARKS.md).
