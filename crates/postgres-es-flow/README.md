# postgres-es-flow

Postgres backend for [`cqrs-es-flow`](https://crates.io/crates/cqrs-es-flow), next to stock
[`postgres-es`](https://crates.io/crates/postgres-es) 0.5 (no fork, no change to its tables).
It gives cqrs-es a gap-safe global event log, checkpointed event handlers whose writes commit with
the checkpoint, and storage for workflows, waits and deadlines.

Requires **PostgreSQL 13 or later** (`xid8`, `pg_current_xact_id()`, `pg_current_snapshot()`,
`pg_snapshot_xmin()`). MSRV is Rust 1.88. CI runs on PostgreSQL 13 through 17.

Table and column names keep the older vocabulary on purpose (`flow_sagas`, a `saga` column,
`flow.saga` metadata keys, `flow_saga_steps_total` metrics): the API says *workflow*, the stored
data says *saga*, so existing databases and dashboards need no migration.

## How it works

* An `AFTER INSERT` trigger on the postgres-es `events` table copies every event into `flow_log`
  in the writer's transaction (payload and metadata as `jsonb`).
* Subscriptions read `flow_log` in `(tx, position)` order and only rows with
  `tx < pg_snapshot_xmin(pg_current_snapshot())`, i.e. from transactions older than the oldest
  one still running. A transaction that commits late can therefore never be skipped.
* One batch is one transaction: the subscription's `flow_checkpoints` row is locked
  (`FOR UPDATE SKIP LOCKED`), the batch is read, the event handler's writes and the checkpoint advance
  commit together. Two processes running the same subscription never overlap; the loser gets
  "contended" (counter `flow_subscription_contended_total`) and tries again later.
* Idle polling uses a lock-free `ORDER BY tx, position LIMIT 1` peek (an index-only scan, ~30 µs)
  so an idle subscription burns no xid and takes no lock.
* A per-aggregate ordering guard checks, in the read query, that each event's predecessor
  (`sequence - 1`) sorts strictly before it. On a violation the safe prefix is delivered and the
  subscription **parks immediately** (`FlowError::OrderingViolation`), with its checkpoint just
  before the offending row. Fix the cause, then resume it.

## Install

Add `cqrs-es-flow`, `postgres-es-flow` and `postgres-es` (plus `sqlx`, which the pool comes from). A
handler-only worker (no workflows, no deadline owners) is the smallest setup. `Worker::run` also
runs the due queue and the built-in `flow.waits` subscription, which simply find nothing to do.

```rust,no_run
use cqrs_es_flow::prelude::*;
use postgres_es_flow::{CaptureOptions, PgFlowStore, PgTx, install_capture, migrate};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

/// Writes one audit row per event, in the transaction that advances the checkpoint.
/// (Create the `audit` table in your own migrations.)
struct Audit;

impl EventHandler for Audit {
    // Stable: it names the subscription's checkpoint. Renaming it replays the log.
    const NAME: &'static str = "audit";

    fn filter(&self) -> Filter {
        Filter::all()
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let pg = tx.backend::<PgTx>().expect("running on Postgres");
        sqlx::query("INSERT INTO audit (aggregate_type, aggregate_id, sequence) VALUES ($1, $2, $3)")
            .bind(&event.aggregate_type)
            .bind(&event.aggregate_id)
            .bind(i64::try_from(event.sequence).unwrap_or(i64::MAX))
            .execute(pg.sqlx())
            .await
            .map_err(EventHandlerError::other)?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;

    // 1. Create flow_log, flow_checkpoints, the trigger function and the workflow/deadline
    //    tables. (Or apply `postgres_es_flow::MIGRATIONS` with your own tool; see "Migrations".)
    migrate(&pool).await?;

    // 2. Attach the capture trigger to the events table you gave postgres-es. Existing events
    //    are backfilled in the same transaction as CREATE TRIGGER.
    install_capture(&pool, "events", CaptureOptions::default()).await?;

    // 3. Build the store and the worker, and run until the token is cancelled.
    let worker = Worker::builder(PgFlowStore::new(pool)).event_handler(Audit).build()?;
    let shutdown = CancellationToken::new();
    worker.run(shutdown).await?;
    Ok(())
}
```

The [checkout example](https://github.com/OWNER/cqrs-es-flow/tree/main/examples/checkout) runs a
workflow, a projection and a deadline end to end on this backend.

`install_capture(pool, events_table, options)`:

| Option | Default | |
|---|---|---|
| `backfill` | `true` | Copy existing events into `flow_log`. A first install on a non-empty table **without** backfill is refused (`FlowError::Invalid`): the guard would park on the first new event of every existing aggregate. |
| `notify` | `false` | `pg_notify('flow_log', '')` per transaction. See below. |
| `strict_order` | `false` | Reject (SQLSTATE `40001`, retryable) an event whose predecessor was logged by a later xid. |
| `dedupe_commands` | `true` | Command ledger: refuse (SQLSTATE `FLW01`) a second commit of the same `flow.command_id` on an aggregate. See [Command ledger](#command-ledger-idempotency). |

The table name is spliced **unquoted** by postgres-es (`with_tables("Domain_Events")` writes to
`domain_events`), so it must be `name` or `schema.name` of plain identifiers
(`[A-Za-z_][A-Za-z0-9_$]*`, at most 63 bytes); it is folded to lower case. Anything else is
rejected. Installing again replaces the trigger (use it to change options); it never captures an
event twice. Run `install_capture` with a `search_path` that contains the schema holding `flow_log`.

Event handlers reach their transaction through `tx.backend::<PgTx>()` and write projection rows with
`pg.sqlx()`; those writes commit atomically with the checkpoint (exactly-once into a
transactional sink).

### Read-your-writes needs the capture

A read-your-writes token is looked up in `flow_log`. If a command's events are not there, the
command either produced none (nothing to wait for) or capture missed them, and an empty answer
would let `ask_after` read stale data. The events table can tell the two apart, so flow remembers
the tables it captures in `flow_capture_tables`. The Rust and SQL installers register each table
in the same transaction as trigger creation. Lookups also include tables with a trigger that calls
this log's `flow_log_capture` function.

* `write_position` (a `Sent` from a `Handle`): when `flow_log` has no event of the write, every
  captured events table is searched for one (its metadata carries the same `flow.write_id`, on the
  postgres-es primary key). Found there: the lookup fails with **SQLSTATE `FLW04`**, naming the
  table whose capture is disabled or missing (`FlowError::Invalid` in Rust). Found nowhere: the
  command emitted no events, and the token is `None`.
* `latest_position` (a duplicate, `token_for`): if a captured table holds a later sequence of the
  aggregate than `flow_log` does, `FLW04`.
* With no captured table at all, both fail with `FLW04`.

For an events table you manage without the installer, add its `schema.table` name to
`flow_capture_tables` so receipt checks can find it even after the trigger is dropped.

### Command ledger (idempotency)

With `dedupe_commands` on (`CaptureOptions`, the default) the capture trigger also records
`(aggregate_type, aggregate_id, command_id)` of every inserted event whose metadata carries
`flow.command_id` in `flow_commands`. If another transaction already recorded
the triple, the trigger raises **SQLSTATE `FLW01`** with a message starting
`flow_duplicate_command:`; the whole commit rolls back, so the redelivered command has no
effect. The code is deliberately not `23505`, which postgres-es turns into a retryable
`AggregateConflict`. postgres-es surfaces it as `AggregateError::UnexpectedError(sqlx::Error)`;
`cqrs_es_flow::is_duplicate_command(&err)` recognises it, and `CommandDeadline` and
`StepCtx::execute` already use it.

* Cheap: events without the key cost a JSON lookup; with it, one indexed insert in the same
  transaction. That is why it is on by default; set `dedupe_commands: false` and re-install to
  turn it off.
* Several events of one command share a transaction and the key: fine.
* Races: two transactions with the same key serialize on the ledger's unique index (the second
  waits, then fails if the first committed, or proceeds if it rolled back). In practice
  postgres-es's own `(aggregate, sequence)` primary key already serializes writers of one
  aggregate (the loser sees `AggregateConflict`, retries, and then hits `FLW01`).
* Existing events are **not** backfilled into the ledger; a redelivery of a command committed
  before installation is not detected. Only a re-install with the option takes effect: the
  option is a trigger argument (raw `flow_install_capture` calls pass `'dedupe_commands'` in
  their options array).
* Rows are kept until pruned: `postgres_es_flow::prune` (or the SQL
  `flow_prune_commands_step`) deletes rows older than the configured age, default 30 days — far
  above any retry window — once no delivery can still be retried. **A pruned id can be accepted
  again**: that is the documented tradeoff of retention (see "Retention and erasure" below).
* See the "Idempotency contract" in the [cqrs-es-flow README](https://crates.io/crates/cqrs-es-flow) for what is and
  is not covered.

### `strict_order`

Stock postgres-es never needs it: its first statement in a transaction is the event insert, so
the xid is assigned after the aggregate was read. It matters when something writes events
**after already holding an xid in the same transaction** (a consumer appending events inside its
checkpoint transaction, or app code that writes before calling postgres-es). Without it the guard
parks the subscription; with it the writer gets `40001` and retries with a fresh xid.

### NOTIFY is opt-in

`CaptureOptions::with_notify(true)` plus `PgFlowStoreOptions::with_listen(true)` wakes consumers on commit. It costs a
lot: every notifying transaction takes one cluster-wide lock at commit, so commits serialize and
group commit is defeated (30-75 % lower write throughput in the design-phase benchmarks). The default is to
poll with the peek every `peek_interval` (default 50 ms). In the design-phase spike (not
this code) at about 2,800 tx/s that gave p50 delivery latency of 12-23 ms and p99 of 70-84 ms, and
under write contention p99 reached 133-193 ms; treat these as indicative, not a guarantee. Polling stays on as a fallback even with `listen`, because a notification usually
arrives before its row is below the xmin horizon. With `listen`, the store keeps **one**
`LISTEN` connection (taken from the pool); a listener that stops reading can fill the cluster's
notify queue and make every NOTIFY fail, so only enable it where you need the latency.

### What the capture trigger does to your events

The trigger is the only writer of `flow_log`, and it runs inside the transaction that inserts
the event. Three situations need to be known.

* **Unrepresentable Unicode escapes in a payload.** The postgres-es events table stores `payload`
  and `metadata` as `json`, which keeps the text as it was written. `flow_log` stores `jsonb`,
  which cannot represent two kinds of escape the `json` type accepts verbatim: the NUL escape
  `\u0000` (what `serde_json` writes for a NUL character) and a **lone surrogate escape**
  (`\ud800`–`\udfff` outside a `\udXXX\udYYY` pair — what `JSON.stringify` of an ill-formed
  JavaScript string writes; a valid pair, e.g. an emoji, is fine). Instead of failing the
  writer's transaction, the trigger (and the backfill of `install_capture`) replaces each such
  escape by `\ufffd`, U+FFFD, the replacement character, in the `flow_log` copy, in payload and
  metadata, object keys included. The row in `events` is not touched, so **what a subscriber
  receives differs from the stored event only in unrepresentable escapes turned into U+FFFD**.
  A literal backslash sequence (the JSON text `"\\u0000"`, the six characters `\u0000`) is not
  an escape and stays as it is. Payloads without such an escape pay one regex scan. A json
  *number* that overflows `numeric` (e.g. `1e100000000000`, SQLSTATE 22003) is not rewritten —
  any rewrite would change its value — so it still fails the write, loudly.
  (Stock postgres-es 0.5 sends the payload as binary `jsonb`, so Postgres rejects these escapes
  before any trigger runs; this affects writers that send json as text: raw SQL, `COPY`,
  `pg_restore`, other clients.)
* **Deleting events and writing the same aggregate id again.** `flow_log` still holds the old
  copy of the aggregate, and its key `(aggregate_type, aggregate_id, sequence)` is unique. The
  trigger refuses the new event with **SQLSTATE `FLW02`** (message
  `flow_capture_conflict: <type>/<id> sequence <n> is already in flow_log; ...`, with a hint),
  and the commit rolls back. Like `FLW01` it is deliberately not `23505`, which postgres-es
  turns into the retryable `AggregateConflict`: callers would retry forever, and the stale copy
  never goes away on its own. postgres-es surfaces it as `AggregateError::UnexpectedError`;
  [`cqrs_es_flow::is_capture_conflict`](https://docs.rs/cqrs-es-flow) recognises it (the stable
  `flow_capture_conflict:` marker in the error chain), so an erasure workflow can react
  precisely: erase the stale copy, then send again. The trigger does not erase the stale rows
  itself — at that moment they are the last copy of the erased events. To re-create an
  aggregate id in an **event-only** deployment (or in a snapshot-enabled deployment only while
  all concurrent snapshot writers and rebuilders are stopped), delete its events **and** forget
  its log copy — and, when snapshots exist offline, also delete its `aggregate_snapshots` row —
  in one transaction:

  ```sql
  BEGIN;
  -- Event-only deployments (no snapshots), or offline maintenance with snapshot writers stopped:
  -- DELETE FROM aggregate_snapshots WHERE aggregate_type = 'Customer' AND aggregate_id = 'c-42';
  DELETE FROM events WHERE aggregate_type = 'Customer' AND aggregate_id = 'c-42';
  SELECT flow_forget_aggregate('Customer', 'c-42');   -- rows deleted from flow_log
  COMMIT;
  ```

  In a **concurrent snapshot-enabled deployment**, standalone SQL `DELETE FROM aggregate_snapshots`
  is **unsafe**: even if no snapshot row exists yet (for example, below the snapshot interval), a
  row deletion takes no lock, so a concurrent `force_replace_snapshot` or command commit can still
  write a snapshot before `DELETE FROM events` runs, and ID recreation would later replay the
  erased state. Always erase from Rust inside a `READ COMMITTED` transaction using
  `postgres_es_flow::snapshot::discard_snapshot_in_transaction(&mut tx, ...)` (or
  `lock_snapshot_stream_in_transaction(&mut tx, ...)` plus an explicit `DELETE` for custom tables)
  **before** deleting from `events` and calling `postgres_es_flow::forget_aggregate` (or
  `erase_aggregate`, the same erasure with the per-table report) with `&mut *tx` as the executor.
  Using `PgFlowStore::forget_aggregate` alone or omitting `aggregate_snapshots` cleanup in a
  snapshot-enabled database leaves any cached snapshot intact, so recreating the same aggregate ID
  (even via the event-only store) would otherwise replay stale state on the next snapshot-store load. `flow_forget_aggregate` erases the
  aggregate's rows in **every** flow table (`flow_log`, `flow_waits`, `flow_commands`, its
  `flow_deadlines` and their history — see "Retention and erasure" below), not only the log
  copy: the re-created aggregate's id is writable, its ledger accepts its command ids again, and
  no command id of the erased aggregate can raise `FLW01` any more. Events of that aggregate
  that a subscription has not yet consumed are never delivered afterwards.
  Forget an aggregate only together with its events (and any cached snapshot): if its events
  stay and it gets new ones, the next one has no predecessor in `flow_log` and the ordering guard
  parks the subscription.
* **`TRUNCATE` of the events table.** `install_capture` also installs an `AFTER TRUNCATE`
  trigger that empties `flow_log` (a `DELETE`, not a `TRUNCATE`: it takes no `ACCESS EXCLUSIVE`
  lock on `flow_log`, so running subscriptions are not stalled). `position` and `tx` keep
  increasing, so checkpoints stay valid: a subscription simply sees the events written after the
  `TRUNCATE`. If aggregate snapshots are enabled, `TRUNCATE` on `events` does **not** clear
  consumer-owned `aggregate_snapshots`: stop concurrent snapshot writers and truncate
  `aggregate_snapshots` together with `events` (`TRUNCATE events, aggregate_snapshots;`). If
  several events tables feed one `flow_log`, truncating any of them empties the copy of all of
  them. `TRUNCATE` of `flow_log` itself, or `DELETE` of rows from it, is on you (it parks
  subscriptions whose events lose their predecessor, see below).

## Backups and restores

`flow_log` orders events by `(tx, position)`, `tx` being the writer's transaction id, and the same
ids are stored in the checkpoints (`flow_checkpoints.tx`) and in the workflows' event boundaries
(`flow_sagas.claim_snapshot`, `flow_waits.after_snapshot`). Whether a restore keeps them valid
depends on how it copies the cluster.

### Physical backups keep everything

A physical copy (`pg_basebackup`, point-in-time recovery from a base backup and WAL, a promoted
streaming replica, a storage snapshot of the whole cluster) keeps the transaction counter.
Checkpoints, boundaries, `flow_log` and the projections in the same database stay consistent with
each other, and the worker carries on where the copy was taken. This is the recommended way to back
up a database that flow runs in. What it cannot bring back:

* **Work after the recovery point is gone**: its events, its checkpoint moves and its workflow
  steps. Steps run again from their state at that point, so their commands are sent again; the
  command ledger (`flow_commands`) was restored to the same point and does not know them. Side
  effects outside the database (emails, payments) repeat unless the receiving service deduplicates
  (pass it `ctx.command_id()` as its idempotency key).
* **Projections outside this database** (another database, a search index, a cache) may be ahead of
  the restored log. Rebuild them: empty them and delete their subscription's checkpoint
  (`DELETE FROM flow_checkpoints WHERE name = '<subscription>'`, with the workers stopped), so the
  subscription replays the log from the start.
* **Read-your-writes tokens** handed to clients after the recovery point name positions that no
  longer exist, or that a different event now holds. Clients should not keep tokens across a
  restore.

### Logical restores need a rebase

A logical copy (`pg_dump` / `pg_restore` into another cluster, logical replication of the flow
tables) brings the old cluster's transaction ids into a cluster that hands out its own, usually far
lower ones. Left alone, a new event would sort *before* every restored checkpoint, the restored rows
would stay above the xmin horizon (never readable), and the subscriptions would read nothing, without
an error. So flow refuses to run on such data:

* `begin_subscription` and `claim_due` fail with `FlowError::Invalid` naming
  `rebase_after_logical_restore`, so a worker started too early logs it on every pass and runs
  nothing: no handler, no workflow step, no wait expiry, no deadline delivery. The gate
  (`flow_restore_pending()`) stays closed while a rebase is under way, until it has finished;
* an `INSERT` into `flow_log` (the capture trigger's copy of a new event, a backfill) fails with
  **SQLSTATE `FLW03`**, so a command whose events would be captured fails instead of being ordered
  wrongly;
* `postgres_es_flow::restored_from_another_cluster(&pool)` (SQL: `flow_log_from_future()`) tells you
  in advance.

The procedure:

1. Restore everything flow owns from the **same dump**: the events table, `flow_log`,
   `flow_checkpoints`, `flow_sagas`, `flow_waits`, `flow_deadlines`, `flow_history`,
   `flow_commands`, `flow_view_rows`, `flow_capture_tables` and your projection tables. A plain
   `pg_dump` of the database does that in one snapshot.
2. Keep workers and event writers stopped. Apply pending Flow migrations through at least
   `0002_restore_command_ids.sql` using your usual migration tool. Always finish the restore
   even when `restored_from_another_cluster` returns false. The guard checks log progress
   and does not detect a command ledger restored on its own.
3. Run `postgres_es_flow::rebase_after_logical_restore(&pool)` (or `store.rebase_after_logical_restore()`),
   or in SQL, in autocommit mode:

   ```sql
   DO $$ BEGIN
     PERFORM flow_rebase_prepare();
     WHILE flow_rebase_step() LOOP COMMIT; END LOOP;
     PERFORM flow_rebase_finish();
   END $$;
   ```

   It gives every restored `flow_log` row a transaction id of this cluster and a new position, in the
   old order, and moves every checkpoint and every workflow boundary to match. Rows that no stored
   boundary tells apart share one new transaction; rows that a boundary does tell apart get their own,
   in order, so every boundary keeps seeing exactly the events it saw. An interrupted run continues
   where it stopped when called again.

   The final step scans `flow_commands` even if there is no log work. It sets imported
   transaction IDs that could match active or future local writers to zero, preserving
   command keys and retention timestamps. This prevents a retry from being mistaken for
   another event in the original transaction. Repeating the operation is safe.
4. Restart workers and event writers. Subscriptions resume where the dump left them.
   Waiting workflows wake on the same events they would have before the restore.

Work after the dump is lost, as with a physical restore. Projections in this database were
dumped with their checkpoints and stay consistent. Rebuild projections stored elsewhere.
Discard tokens issued before the restore because numeric positions can be reused.

Alternatively, if you do not need the in-flight workflows, restore only the events table, install
capture with `backfill` on an empty `flow_log` (new positions, new ids), and rebuild every projection
from the start: each subscription replays the whole log.

### Data-only restores and replication: `session_replication_role = replica`

Triggers do not fire in a session with `session_replication_role = replica`. That is what a data-only
`pg_restore --disable-triggers` and logical-replication apply workers use. Events inserted that way
are in `events` but **silently missing from `flow_log`**. Later events of those aggregates, written
normally, then have no predecessor in `flow_log`, and the ordering guard parks the subscription with
`... has no predecessor in flow_log ...`. Nothing is wrong with the events; the log copy is missing.

What to do:

* Restore `flow_log` together with `events` (same dump, same point in time), together with
  `flow_checkpoints` and the workflow tables, so the subscriptions resume where they were; into
  another cluster that is a logical restore, so run the rebase above before starting the workers; or
* on a restored `events` table with a fresh (empty) `flow_log`, run `install_capture` with
  `backfill` (the default). It copies every event again, with new positions, so every subscription
  replays the whole log unless you reset or recreate its checkpoint (`flow_checkpoints`).
* Do not just `ALTER TABLE events ENABLE ALWAYS TRIGGER flow_log_capture`: on a logical replica
  that also receives `flow_log` the trigger would insert rows the replicated `flow_log` already has
  and fail with `FLW02`. Enable it only where `flow_log` is *not* replicated.
* Backfilling afterwards on a live `flow_log` is not safe either (see Operations: backfill gives old
  events a newer xid, and the guard parks on them).

## Retention and erasure

**The flow tables hold second, permanent copies of your data**, personal data included:
`flow_log` copies every event's payload and metadata; `flow_sagas` holds each instance's state
and its `wake` (the whole event that woke it); `flow_history` keeps the step history with their
details; `flow_waits` arms the waits; `flow_deadlines` carries deadline payloads;
`flow_commands` keeps the command ledger's ids (no payloads — but the aggregate id itself may be
personal data). Deleting an event from the postgres-es `events` table deletes none of these.
The initial schema includes the erasure and pruning helpers. Call the prune helpers from a
scheduled job to enforce retention.

### Erasing an aggregate

`flow_erase_aggregate(aggregate_type, aggregate_id)` deletes **every row one aggregate has in
any flow table**, in the caller's transaction, and reports the per-table counts. From Rust:
`postgres_es_flow::erase_aggregate(executor, type, id)` (or
`PgFlowStore::erase_aggregate`), which returns an `AggregateErasure` with the counts. The
coverage:

| table           | what it holds for the aggregate              |
|-----------------|----------------------------------------------|
| `flow_log`      | the payload/metadata copy of every event     |
| `flow_waits`    | armed waits and hints waiting ON the aggregate |
| `flow_commands` | the ledger's command ids for it              |
| `flow_deadlines`| the deadlines the aggregate owns, with payloads |
| `flow_history`  | the history rows of those deadlines          |

The SQL function deliberately does **not** touch the postgres-es `events` table (delete those
rows yourself, in the same transaction), any consumer-owned `aggregate_snapshots` table (if
snapshots are enabled, acquire the stream lock and delete the snapshot row in the same
transaction — e.g. `postgres_es_flow::snapshot::discard_snapshot_in_transaction(&mut tx, ...)` —
**before** deleting `events`, otherwise recreating the aggregate ID even through the event-only
store will serve the old cached state on future snapshot loads), the workflow instances that may
carry the subject's data (below), `flow_view_rows`-owned projection rows ("Views" above),
`flow_checkpoints` (positions, no aggregate data) or anything outside the flow schema (your
projections, search indexes, backups). Two per-aggregate slices the tables do not have, for the
record: the checkpoints' `last_error` texts and history `detail` texts are app-supplied — review
what your own errors put there.

The full erasure of a subject in an **event-only** deployment (or offline with snapshot writers and
rebuilders stopped), in one transaction:

```sql
BEGIN;
-- Event-only deployments (no snapshots), or offline maintenance with snapshot writers stopped:
-- DELETE FROM aggregate_snapshots WHERE aggregate_type = 'Customer' AND aggregate_id = 'c-42';
DELETE FROM events WHERE aggregate_type = 'Customer' AND aggregate_id = 'c-42';
SELECT * FROM flow_erase_aggregate('Customer', 'c-42');
COMMIT;
```

In a **concurrent snapshot-enabled deployment**, standalone SQL erasure is **unsafe** because
`DELETE FROM aggregate_snapshots` does not acquire the per-stream advisory lock (even when no row
exists yet, e.g. below the snapshot threshold), allowing a concurrent `force_replace_snapshot` or
append to materialize erased state before `DELETE FROM events` executes. Use a Rust `READ COMMITTED`
transaction calling `postgres_es_flow::snapshot::discard_snapshot_in_transaction(&mut tx, ...)` (or
`lock_snapshot_stream_in_transaction` plus `DELETE` on custom tables) first, then `DELETE FROM events`,
then `postgres_es_flow::erase_aggregate(&mut *tx, ...)` in the same transaction.

If the erasure is missed, the aggregate's id is unwritable until the copy is erased: the
re-creation fails with the capture conflict (SQLSTATE `FLW02`, marker
`flow_capture_conflict:`) that
[`cqrs_es_flow::is_capture_conflict`](https://docs.rs/cqrs-es-flow) recognises, and the remedy
is exactly `flow_erase_aggregate` (see "What the capture trigger does to your events" above).
`flow_forget_aggregate(type, id)` / `forget_aggregate` keep their old name and signature (the
number of `flow_log` rows erased) but run the same full erasure.

### Tombstoning retained log rows

Use `postgres_es_flow::tombstone_aggregate(executor, type, id, through_sequence)` when the
event rows stay in the event store and their sequence continues. It clears matching `flow_log`
payloads and metadata in place, marks the rows erased, and keeps their positions so subscriptions
can advance without decoding or delivering those events. `through_sequence: None` covers the
whole stream. This changes only `flow_log`; aggregate identifiers, event types, and sequence
positions remain, and waits, command IDs, workflow instances, deadlines, and projections are not
removed. Use the full erasure APIs above when those copies must be handled too.

### Erasing workflow instances (erase vs anonymise)

Whether an erasure includes workflow instances is the caller's call — this library cannot know
which instances carry the subject's data. An instance's data sits in `flow_sagas.state`,
`initial_state` and `wake`, `flow_sagas.correlation_id` and `last_error`, its `flow_history`
rows (error texts, operator reasons) and its `flow_waits` row.
`flow_erase_instance(instance_id)` (`postgres_es_flow::erase_instance`) deletes all of them in
the caller's transaction and reports the per-table counts. That removes the whole instance —
the erase end of erase-vs-anonymise. To anonymise instead (keep the instance shell for the
audit trail), update what you keep yourself, and delete the history rows
(`DELETE FROM flow_history WHERE subject_id = $1`) — history detail is app data this library
cannot rewrite for you.

Two instance-side erasure semantics worth knowing:

* An instance **waiting on the erased aggregate** loses its wait row: it can never be woken by
  the erased aggregate's events again. Its own expiry still fires (`flow_sagas.run_at`), waking
  it with `WaitExpired` — a consistent "the awaited event never happened" state. A wait without
  an expiry never wakes; erase or terminate such instances in the erasure workflow.
* Erasing a **live** (ready/running/waiting) instance drops it mid-flight: its claimed step
  loses its row (`ClaimLost`) and commands it already sent may still land. Prefer finishing,
  cancelling or restarting such an instance first.

The erasure of the aggregate's deadlines above covers deadline rows whose owner is the
aggregate; deadlines owned by other aggregates (or other owner types) are not touched.

### Pruning

Two jobs keep the tables that grow without erasure in check. There is **no built-in scheduler**:
call `postgres_es_flow::prune(pool, &options)` from your job runner (a daily cadence is ample at
the default ages) — every batch commits on its own, so an interrupted pass keeps its finished
batches. `postgres_es_flow::prune_in_transaction(&mut *tx, &options)` runs the whole pass inside
your transaction instead. The options (`PruneOptions`, defaults shown):

* `commands_older_than: Some(30 days)` — deletes `flow_commands` rows recorded at least this
  long ago. The ledger refuses a redelivered command id while its row is kept; **a pruned id
  can be accepted again** — that is what retention means for the ledger, so keep the age far
  above any retry window (the worker's backoff is capped and a step's attempts are bounded, so
  30 days is far above it).
* `finished_after: Some(90 days)` — deletes finished instances (`completed`, `failed`,
  `cancelled`) whose `updated_at` is at least this old, with their `flow_history` rows and —
  defensively — any `flow_waits` row. Finished instances are terminal for the Worker (the due
  queue never claims them), so a prune cannot fight it; they are **not** terminal for the
  operator (`Retry` reanimates a `failed` instance), so the prune locks its batch: the batch
  SELECT takes `FOR NO KEY UPDATE` on the candidate rows, which serializes it
  against `operate`'s `FOR UPDATE` — a retry that committed before the pick is seen (`ready`
  is not selected), a retry committing while the pick runs is re-checked under the lock and
  skipped, and a retry arriving behind the pick waits for the row lock and answers `NotFound`.
  A wait row cannot outlive its instance (every path out of `waiting`/timer-`ready` spends the
  row), so no live wait is ever touched. Deleting a finished parent may leave a child's
  `parent_id`/`root_id` pointing at a deleted id (informational columns, no foreign key).
* `batch_size: 1_000` — rows deleted per batch statement (a ctid-bounded `DELETE`; the SQL
  surface is `flow_prune_commands_step(cutoff, batch)` and
  `flow_prune_finished_instances_step(cutoff, batch)` (the batch is picked under
  `FOR NO KEY UPDATE`, oldest first), one batch per call, for raw-SQL jobs).
* `max_batches: None` — bound on batch statements per call (counted across both jobs); `None`
  runs until both jobs are done. The report (`PruneReport`) carries the per-table counts, the
  number of batches and `complete` — `false` means the budget stopped the pass early; call
  again to continue.

Pruning a pruned database again is a no-op (all zeros). Ages are measured against the wall
clock at the call. What pruning does **not** cover: `flow_log` (permanent by design — it is
erased per aggregate, above), running/waiting/ready instances, deadlines, checkpoints,
`flow_view_rows`. Remember that backups contain everything pruning removed.

## Views: `PgViewHandler`

A cqrs-es `View` normally runs as a `GenericQuery` that is dispatched after the commit, best
effort. `PgViewHandler<A, V>` runs the same `View` as a flow subscription instead, and writes its
row **inside the subscription transaction**: each event is applied exactly once, and a crash
between the write and the commit leaves no row. The table has the postgres-es view layout
(`view_id text PRIMARY KEY`, `version bigint`, `payload json` or `jsonb`), created by you, so
`PostgresViewRepository::load` and `GenericQuery::load` keep reading it. The `version` column
counts the applied events, as postgres-es does.

```rust,ignore
impl ProjectedView<Order> for OrderView {
    const SUBSCRIPTION: &'static str = "order_view"; // stable: renaming replays the log
}

let worker = Worker::builder(store)
    .typed_event_handler::<Order, _>(PgViewHandler::<Order, OrderView>::new("order_view")?)
    .build()?;
// Readers: `Sources::new().view::<Order, OrderView>()` names the subscription for `ask_after`.
```

The table name is spliced into SQL, so it must be a plain `name` or `schema.name`, as for
`install_capture`; anything else is `FlowError::Invalid`.

* **One writer per row, checked.** A view table cannot tell who wrote a row, so the handler keeps
  an ownership ledger, `flow_view_rows`: which subscription wrote each row, and at
  which version, written in the same transaction as the row. Before it writes, it checks it. A
  row that exists without a record (a `GenericQuery` still registered on the table, a table that
  already held rows), a row recorded for another subscription, a version the record does not match
  (someone updated the row), or a record whose row is gone (someone deleted it) is another writer's:
  the event fails with an error naming the table and the row, it is retried, and the subscription
  eventually parks, with nothing written. That catches every writer that inserts or deletes rows
  or moves their version, which every postgres-es writer does. It does **not** catch an edit of
  the payload alone that keeps the version (a hand-written `UPDATE .. SET payload`): the handler
  applies the next event on top of it. Remove the `GenericQuery` once the readers have switched
  (below).
* **Adopting existing rows.** If you have verified that a projection's rows match the
  subscription's checkpoint, stop the workers and call `handler.adopt_existing_rows(&pool)`.
  The SQL equivalent is `SELECT flow_adopt_view_rows('order_view', 'order_view')`, using the table
  name given to `PgViewHandler::new` and the subscription name. The operation records each row's
  current version. To rebuild from the event log, follow "Switching a view to a new writer" below.
* **Deleting a row yourself** (an erasure) deletes its record too, in the same transaction:
  `DELETE FROM flow_view_rows WHERE view_table = 'order_view' AND view_id = $1`. The `view_table`
  is the name given to `PgViewHandler::new`, case-folded. To rebuild a view from scratch, stop the
  workers, empty the table, delete its records and its subscription's checkpoint.
* Per event: one `SELECT .. FOR UPDATE` of the row, one ledger write, one row write (no batching).

### Switching a view to a new writer

Moving a view from a `GenericQuery` onto flow, or replacing a projection with a new version of it,
never reuses the old table: a new subscription starts at the beginning of the log, and the old
table already holds the result of those events (the ownership check refuses it at the first such
row). Build the new projection beside the old one, then switch the readers:

1. **Fresh table.** Create a new table in the view layout (`order_view_v2`) and register
   `PgViewHandler::new("order_view_v2")` in the worker. If the old writer was a flow subscription
   too, give the new `ProjectedView` a new `SUBSCRIPTION` name. The old writer keeps serving the
   old table meanwhile.
2. **Catch up.** Take the *committed* head of the log and wait until the new subscription has
   passed it:

   ```rust,ignore
   let head = store.committed_head().await?.expect("the log has events");
   Consistency::new(store.clone())
       .with_timeout(Duration::from_secs(600))
       .wait(&Sources::new().view::<Order, OrderViewV2>(), ConsistencyToken::new(head))
       .await?;
   ```

   `committed_head` is the newest committed event, readable or not: an event committed while an
   older transaction is still open is hidden from readers until that transaction ends, and a wait
   for what is readable now would pass without it. The wait for the committed head lasts until
   every transaction open at the call has finished and the worker has caught up. Everything
   committed after the call is not covered; for an exact comparison, take the head while writes
   to the aggregate are paused (or compare only rows at the same version, as below).
3. **Compare.** Rows at the same version must hold the same view, and none may be missing (rows
   whose versions differ are being updated right now; compare them again):

   ```sql
   SELECT coalesce(o.view_id, n.view_id) AS view_id
     FROM order_view o FULL JOIN order_view_v2 n USING (view_id)
    WHERE o.view_id IS NULL OR n.view_id IS NULL
       OR (o.version = n.version AND o.payload::jsonb IS DISTINCT FROM n.payload::jsonb);
   ```

   For a new projection *version* the payloads are expected to differ; compare what should be
   equal (the row count, the keys, a few fields) instead.
4. **Switch the readers** to the new table (`PostgresViewRepository::new("order_view_v2", pool)`),
   and `Sources::view` to the new subscription.
5. **Retire the old writer**: remove the `GenericQuery` (or the old subscription), then drop the old
   table and, for an old flow subscription, its checkpoint and its `flow_view_rows` records.

There is no "start at the head" option: a projection that skipped history would be wrong for every
row that history touched.

## Operations

* **Delivery latency is bounded below by the oldest transaction holding an xid anywhere in the
  Postgres cluster**, not just in your database: `xmin` is cluster-wide. A forgotten
  idle-in-transaction session, a long migration, another tenant's batch job or a prepared (2PC)
  transaction hides every newer event until it ends. Monitor
  `max(age(backend_xid)) FROM pg_stat_activity` and `pg_prepared_xacts`, and set
  `idle_in_transaction_session_timeout`.
* **Pool sizing**: each running subscription holds one connection for the duration of a batch
  (plus a short-lived one for the peek). With `listen`, add one permanent connection per store.
  Size the pool for `subscriptions + writers + 1`.
* **Handler time budget.** A handler runs inside the checkpoint transaction, so a stalled one holds
  that transaction's xid and, with it, the xmin horizon for every subscription. `WorkerConfig::
  handler_timeout` (default 30 s) is a hard limit per event: on expiry the events before it are
  committed, the transaction is rolled back and the attempt is recorded against that event as
  `handler timed out after ...`, so the subscription backs off per `subscription_retry` (parking when
  it is exhausted). `WorkerConfig::batch_budget` (default 5 s) is a soft limit per batch: when it is
  used up between two events the worker commits what it handled and continues, which is progress and
  no failure. Dropping a future does not stop a statement the server is running, so each batch
  transaction also gets `SET LOCAL statement_timeout` and `idle_in_transaction_session_timeout` of
  `handler_timeout` + 5 s (a single statement is bounded by one call's limit, whatever the batch size;
  the statement timeout is lifted again before the checkpoint update and the commit), and on a
  client-side timeout the worker issues `pg_cancel_backend` for the transaction's backend from another
  pool connection before it rolls back. Keep one spare pool connection for that (see pool sizing).
  Keep handlers short; for slow work start a workflow instead.
* **Failure recording is fenced.** A failed attempt is recorded only if the checkpoint is still where
  the worker saw it (`FOR UPDATE` on the row, with a 2 s `lock_timeout`: if another session still holds
  it, the failure counts as stale and the subscription is retried), so a slow worker cannot delay or park a subscription
  another worker has advanced (`flow_subscription_stale_failures_total` counts these).
* Every non-idle batch burns an xid (the row lock assigns one). Keep `subscription_batch` large
  (hundreds) rather than tiny.
* A parked subscription shows in `flow_checkpoints` (`parked`, `parked_at`, `last_error`,
  `attempts`) and in the `flow_subscription_parked` gauge. `resume_subscription` unparks it.
  Resuming an ordering violation without fixing its cause parks it again at once.
* Backfill at install time only. Backfilling later gives old events a newer xid than events
  already captured, and the guard parks on them (correctly).
* `retry_at` is compared against the database clock by default; set
  `PgFlowStoreOptions::use_worker_clock` only for tests driven by a `ManualClock`.

## Do not use postgres-es 0.5's snapshot store under concurrent writers

`postgres_snapshot_cqrs` / `new_snapshot_store` is broken when commands run concurrently (found
in the design-phase benchmarks, independent of this crate): its `snapshots` primary key is
`(aggregate_type, aggregate_id, last_sequence)`, so two first snapshots both succeed and the
aggregate loads diverging state; `update()` commits the events *before* checking the snapshot
row count and then returns `AggregateConflict` for a command that did commit (a retry applies it
twice); and once duplicate snapshot rows exist the update fails permanently. The event log in
`flow_log` stays correct regardless. Use the plain event store (`postgres_cqrs`), the aggregate
store (`postgres_aggregate_cqrs`), or `postgres-es-flow`'s opt-in `snapshot` feature below.

## Opt-in aggregate snapshots (`snapshot` feature)

Enable the `snapshot` feature on `postgres-es-flow` (and `cqrs-es-flow-snapshot` for `#[derive(Snapshot)]`)
to accelerate aggregates with long histories without changing event-only tables or `0001_initial.sql`.

For a local consumer, copy the workspace `Cargo.toml` and `crates/` into `flow/` alongside
the application's manifest. Keep Flow in its own workspace so its crates inherit the correct
package metadata and dependencies. For a standalone application, use the following manifest entries.

```toml
[workspace]
exclude = ["flow"]

[dependencies]
cqrs-es-flow-snapshot = { path = "flow/crates/cqrs-es-flow-snapshot" }
postgres-es-flow = { path = "flow/crates/postgres-es-flow", features = ["snapshot"] }
```

From a full Flow checkout, set `DATABASE_URL` to a disposable PostgreSQL database and run
`cargo run --locked -p postgres-es-flow --all-features --example snapshots`. The example
creates the event and snapshot tables, applies Flow migrations and installs capture.

* **Opt in per aggregate:** derive `#[derive(Snapshot)]` with `#[snapshot(every = 100, version = 1)]`
  (both default to `1`). `version` tracks serialized aggregate schema independently of domain event versions.
* **Consumer-owned DDL & verifier:** provision `SNAPSHOTS_DDL` (`aggregate_snapshots`, keyed by
  `(aggregate_type, aggregate_id)` — distinct from upstream `snapshots`), and verify it with
  `verify_snapshot_table(&pool, "aggregate_snapshots")` (read-only `REPEATABLE READ`, `AccessShareLock` only).
* **Explicit constructors:** `pg_snapshot_store::<A>(pool)` or `pg_snapshot_cqrs::<A>(pool, queries, services)`
  require `A: Snapshot`. Existing `postgres_cqrs` / `PgFlowStore::new` constructors stay unchanged.
* **Grants:** grant the runtime role `SELECT, INSERT, UPDATE, DELETE` on `aggregate_snapshots` and
  `SELECT, INSERT` on `events`.
* **Erasure, redaction & isolation:** `erase_aggregate` does not touch `aggregate_snapshots` (so
  event-only schemas stay unchanged). All locked snapshot write and maintenance helpers require
  `READ COMMITTED` transaction isolation (rejecting `REPEATABLE READ` / `SERIALIZABLE` so a
  frozen MVCC snapshot cannot resurrect erased or redacted state while waiting on the lock).
  Inside an erasure transaction, you must **both** acquire the per-stream advisory lock first
  **and** delete any snapshot row in the same transaction: either call
  `discard_snapshot_in_transaction(&mut tx, A::TYPE, id)` first (which locks the stream and
  deletes from `aggregate_snapshots`), or call `lock_snapshot_stream_in_transaction(&mut tx, A::TYPE, id)`
  first and explicitly delete the stream's row from your snapshot table (for custom tables or
  explicit `DELETE` statements), *before* `DELETE FROM events` and `erase_aggregate`. Acquiring
  the lock alone without deleting the snapshot row leaves erased state in storage. When redacting
  `events` in place, `tail_token` only covers events after a cached snapshot
  (`sequence > last_sequence`), so you **must** also call `discard_snapshot_in_transaction` (before
  updating `events`) or `force_replace_snapshot_in_transaction::<A>(&mut tx, id)` (after updating
  `events` under the stream lock) in the same transaction; readers both with and without a loaded
  snapshot are then fenced out with `AggregateConflict`.
* **Stream integrity & operating modes:** normal `load_aggregate` and `commit` paths
  verify stream bounds (`ORDER BY sequence DESC/ASC LIMIT 1` on `events_pkey`), snapshot
  boundary existence at `sequence = S` (`MAX == S` or `events_pkey` lookup when `S < head`), and
  tail continuity (`sequence > S`) in `O(1 + tail)` index operations without `COUNT(*)` full-stream
  scans (catching `sequence <= 0`, `min != 1`, `head < S`, missing boundary `S`, tail gaps, and
  full-replay gaps). In default differential mode, historical rows strictly inside `2..=S-1`
  covered by a valid cached snapshot are checked via `SnapshotEventStore::verify_stream_integrity`
  (or `PgSnapshotRepository::verify_stream_integrity`) or `load_events`. On a writable primary,
  `load_aggregate` conditionally removes the exact row rejected for corruption, mismatched
  identity or a sequence ahead of the stream, even if its schema version also differs.
  A concurrent repair survives both replay and a subsequent below-threshold append.
* **Optional event guard.** Run `install_snapshot_events_guard(&pool, "events", "aggregate_snapshots")`
  to protect against out-of-band mutations and event-only appends that reach an invalid snapshot's
  sequence before a reader can discard it. **Rerun the installer on databases with an earlier
  guard** to replace the triggers. All writers to guarded events, including event-only writers,
  need `READ COMMITTED` isolation and permission to read and delete snapshot rows.
  `BEFORE INSERT` locks the stream before the event key. `AFTER INSERT` invalidates stale
  snapshots only for rows actually inserted. Transactions writing multiple streams should
  acquire stream locks in a consistent order. Updates and deletes invalidate affected streams,
  and truncation clears the snapshot table.
* **Upgrades & fallback:** bump `#[snapshot(version = N)]` when serialized aggregate layout changes
  incompatibly (old rows are treated as cache misses and repaired on the next eligible append).
  Falling back to event-only mode (`postgres_cqrs`) requires no migration because `events` remains
  authoritative.
* **Bounded telemetry:** `SnapshotEventStore::on_load` and `on_commit` report outcomes, replay counts,
  both domain payload (`snapshot_bytes`) and storage-encoded (`encoded_snapshot_bytes`) JSON sizes,
  and timings without aggregate IDs or payloads. See `examples/snapshots.rs`.

## Migrations

`migrate(&pool)` applies the `flow_*` schema. It keeps its own ledger table,
`flow_schema_migrations`, so it can share a database with your application's sqlx migrations
(`_sqlx_migrations`) in either order, and it never reads or writes that table. Each migration
runs in its own transaction under a Postgres advisory lock (`MIGRATE_LOCK_KEY`), so several
processes may call it at once, and it is idempotent. If a script that was already applied no
longer matches the one this version ships, or the ledger lists a migration this version does not
know, it stops with an error naming the version and changes nothing.

`0001_initial.sql` creates the baseline Flow schema in one transaction. If a local development
database was provisioned with the earlier split migrations, reprovision it with the consolidated
baseline. The ledger records the earlier scripts and `migrate` and `verify` reject that schema.

`0002_restore_command_ids.sql` upgrades the baseline in place. It also scans the command
ledger once to protect databases previously restored with version 1. Allow time for this
scan and updates to affected rows. It cannot undo duplicate effects already committed.

If you manage your schema with another tool (Flyway, `refinery`, `psql`, ...), take the scripts
from `postgres_es_flow::MIGRATIONS` (an ordered slice of `version`, `description`, `sql`), apply
each once, in order, and do not call `migrate` on that database: applying them yourself skips our
ledger, so `migrate` would try to apply them again.

## Layout

| File | |
|---|---|
| `src/schema.rs` | `migrate`, `MIGRATIONS`, the `flow_schema_migrations` ledger |
| `migrations/0001_initial.sql` | Baseline Flow schema, including capture, workflow diagnostics, erasure, tombstones, retention, and restore helpers |
| `migrations/0002_restore_command_ids.sql` | Command deduplication repair on upgrade and logical restore |
| `src/install.rs`, `src/forget.rs`, `src/prune.rs`, `src/restore.rs` | `install_capture`, `erase_aggregate` / `forget_aggregate` / `erase_instance` / `tombstone_aggregate`, `prune`, `rebase_after_logical_restore`, `committed_head` |
| `src/view.rs` | `PgViewHandler` |
| `src/snapshot.rs` | `PgSnapshotRepository`, `SNAPSHOTS_DDL`, `verify_snapshot_table`, invalidation helpers (`snapshot` feature) |
| `src/log.rs` | gap-safe batch read with the ordering guard, peek |
| `src/subscription.rs` | `PgTx`, `begin`, `wait_for_log`, failure bookkeeping |
| `src/queue.rs`, `src/writes.rs`, `src/control.rs` | the due queue, transactional writes, operator actions |

## License

Licensed under either of Apache License, Version 2.0 or
MIT license at your option.
