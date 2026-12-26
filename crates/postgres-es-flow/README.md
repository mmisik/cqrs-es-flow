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

## Optional integration messaging

Run `postgres_es_flow::messaging::migrate(&pool).await?` to install all messaging
tables. If a service uses only some features, choose the corresponding calls.

| Call in `postgres_es_flow::messaging` | Installs |
|---|---|
| `migrate_outbox(&pool)` | Outbox and ready index for staging and relay |
| `migrate_violations(&pool)` | Records for `#[outbox(malformed = record)]` |
| `migrate_inbox(&pool)` | Inbox and delivery receipts |

Each call accepts a pool or a mutable SQLx transaction. For example, a publisher
can create the outbox before an application view that reads it, in the same
transaction as its own schema changes.

```rust,no_run
# async fn provision(pool: &sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
use postgres_es_flow::messaging;

let mut tx = pool.begin().await?;
messaging::migrate_outbox(&mut tx).await?;
// Create dependent application views here.
tx.commit().await?;

let mut conn = pool.acquire().await?;
messaging::verify_outbox(&mut conn).await?;
# Ok(())
# }
```

The installers share the core advisory lock and record each component's versions
and checksums in `flow_messaging_migrations`. Repeated calls skip applied scripts.
You can add components later. A failed call rolls back its changes.
`verify_outbox` checks the outbox history, required columns, keys and ready index
without writing. Core `migrate` and `verify` remain independent.

To adopt tables created from the current `messaging::SCHEMA`, remove the copied
DDL from future provisioning and run the matching installer. It checks the
existing tables and preserves their rows. External tools can still use
`messaging::SCHEMA` or `messaging::OUTBOX_SCHEMA` directly without a ledger.

Use `Outbox::stage` on `PgTx` in a subscription or `PgOutbox(&mut tx)` in a SQLx
transaction. `PgMessaging(pool)` supplies the relay and inbox for any transport.
The [JetStream example](../nats-es-flow/README.md) shows both ends.

Event-derived facts use the source, stored `flow_log.event_id`, message kind and output
index. Replaying a captured row reuses its identity, including after a shard move.
Recreating an erased stream assigns fresh UUIDs. Violations are keyed by subscription
and event UUID. Keep the original UUID when repairing a violation.

For deployments testing the earlier integration schema, provision fresh integration
tables before using this version. `CREATE TABLE IF NOT EXISTS` cannot upgrade the old
violation key. Replaying previously exported facts under the new scheme produces new
IDs, so preserve existing checkpoints and reconcile any pending publications first.

The application owns retention and erasure. Core pruning and shard transfer do
not manage these tables. Outbox bodies contain the complete public JSON.
`flow_integration_violations` lists events skipped by `#[outbox(malformed = record)]`,
including their aggregate IDs but no payload.
Keep unpublished rows until confirmed and keep deduplication records for the entire replay
window. Deleting a record can allow an old operation to run again.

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

### Physical stream partitions

Keep ordinary tables by default. Physical PostgreSQL partitions are independent
of worker routing. A consumer can provision `events`, `aggregate_snapshots` or
both with a single level of equal-modulus hash partitions on
`(aggregate_type, aggregate_id)`. See the [DDL and rollback
procedure](../../docs/design/0006-postgresql-partitioning-retention-archival.md#optional-consumer-ddl). Do not partition `flow_log`.
The two unique keys have no shared partition column.

Apply the baseline and install capture on the parent. Run `verify` and,
when using snapshots, `verify_snapshot_table` before starting workers or
writers and after maintenance. The layout checks reject incomplete trees,
incorrect keys, disabled capture clones and direct non-owner write grants on
leaves. A partitioned log fails verification. Consumers using previously
unchecked layouts should run these checks on a copy before upgrading.

Use a separate owner. Give the runtime role access through parents only.
Direct leaf writes can bypass statement-level snapshot invalidation.
Keep partition maintenance and `TRUNCATE` out of the runtime role.
Verification cannot detect a previously detached and replaced child with
the same bounds, a completely removed optional guard, or an application
running with owner privileges. Reconcile history and check the intended
guard configuration before resuming after administrative changes.

### Read-your-writes needs the capture

A read-your-writes token is looked up in `flow_log`. If a command's events are not there, the
command either produced none (nothing to wait for) or capture missed them, and an empty answer
would let `ask_after` read stale data. The events table can tell the two apart, so flow remembers
the tables it captures in `flow_capture_tables`. The Rust and SQL installers register each table
in the same transaction as trigger creation. Lookups also include tables with a trigger that calls
this log's `flow_log_capture` function.

* Each `write_position` lookup checks the captured event tables for the
  write ID. Every matching event must have a live `flow_log` row with
  the same stream, sequence and write ID. Even one missing event fails
  the lookup with SQLSTATE `FLW04` (`FlowError::Invalid`). A command that
  emitted no events returns `None`. Grant the reader `SELECT` on the
  captured tables. Fenced and sharded retries check the original command
  ID before returning the current stream head.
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
   `flow_commands`, `flow_view_rows`, `flow_projection_generations`,
   `flow_capture_tables` and your projection tables for every generation. A plain
   `pg_dump` of the database does that in one snapshot.
2. Keep workers and event writers stopped. Verify the restored schema matches
   the current baseline. Always finish the restore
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

Both APIs reject negative ages before deleting anything. A bounded pass checks for
eligible commands first, so an empty command ledger leaves even a single batch
available for finished instances. Read-only checks do not consume the batch budget.

Use `preview_prune(pool, &options)` or `preview_prune(&mut *tx, &options)` to count
eligible commands, instances, waits and history in one read-only snapshot. Counts
ignore batch limits and can change before deletion.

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

### Opting into stream routing

Apply the baseline before starting workers. Reserve a **fresh**
subscription and empty view table. Keep the same aggregate type, destination,
event filter and handler code on every worker. Use a fixed search path or a
schema-qualified destination. Deploy compatible workers before registering.
Older binaries do not validate routing.

```rust,no_run
use cqrs_es::Aggregate;
use cqrs_es_flow::{FlowError, Worker, query::ProjectedView};
use postgres_es_flow::{PgFlowStore, PgViewHandler};
use sqlx::PgPool;

async fn build<A, V>(pool: PgPool) -> Result<Worker, FlowError>
where
    A: Aggregate + 'static,
    V: ProjectedView<A> + 'static,
{
    let view = PgViewHandler::<A, V>::new("public.order_details_g1")?
        .register_partitions(&pool, 4, 1).await?;
    Worker::builder(PgFlowStore::new(pool))
        .typed_event_handler::<A, _>(view)
        .build()
}
```

The last two arguments are the partition count (1 through 1024) and positive
generation. A count of one processes the full ordered log, including checkpoint
advancement over filtered events. Higher counts create one checkpoint per
generation and zero-based partition. Identical registration preserves progress.
An existing ordered name or a change to count, version, generation, aggregate
type, destination, event filter or `ProjectedView::REVISION` fails registration.
Registration sorts and deduplicates event names. An empty set accepts all
events for the aggregate. Bump the revision (default 1) for incompatible
changes to the fold, row mapping or upcasters. Rebuild incompatible definitions
under fresh names into empty tables. Watch for registration errors and
parked handlers before switching readers.

**Provisioning.** First registration creates a B-tree on the v1 partition
expression, transaction ID and position. All subscriptions using the same count
share it. The build includes existing events and blocks writes to `flow_log`
until commit. Plan a maintenance window and run registration as the log owner,
or prebuild the index outside a transaction with the owner role. For count four
use the following SQL.

```sql
CREATE INDEX CONCURRENTLY flow_log_v1_4 ON flow_log
    (flow_partition_v1(aggregate_type, aggregate_id, 4), tx, position);
ANALYZE flow_log;
```

Run `verify` after registration. Missing progress after activation or an incompatible index
fails verification. Restore lost progress from a consistent backup or rebuild
into a new destination. Never reset a missing partition against a populated view.
Each additional count incurs another index build, space and capture cost.

**Workers and recovery.** Start multiple workers with the same registration.
Each takes at most one batch at a time for this projection and rotates across
partitions. A contended lock, parked partition or retry delay leaves other
partitions eligible. Partition loops use the worker poll interval after a
sweep without a full batch. Ordered subscriptions retain their usual wakeups.
Projection rows, ownership records and progress commit together. The ledger
keeps the logical subscription plus generation and partition. To erase a row,
delete its ledger record in the same transaction. Adoption is disabled.

Monitor `partition_status(name, generation, id)` on `PgFlowStore` and alert on
parking or repeated attempts. After correcting the cause call
`resume_partition(name, generation, id)` with the same key. Verify attempts
reset and the cursor advances. The lag and parked gauges include a partition
label. The internal `flow.partition.*` checkpoint names are private.

Use the view's logical name with `Sources::view` and `ask_after` as for an
ordered view. Workers must run even for partitions with no matching events.
The worker checks for matching rows and reads the safe log head in one
snapshot. It can cover that head when the check finds no rows. Otherwise
it commits progress only through events it processed.

`subscription` and `sample_worker_metrics` report the minimum checkpoint
across the active generation. The parked root in `flow_checkpoints` guards
against ordered delivery. A parked child blocks waits beyond its own
checkpoint. A missing child leaves the source unknown until repaired.
Use `partition_status` for individual retry details. Upgrade all workers
and readers before relying on these waits. Older workers leave empty
partitions behind and older readers see the parked root.

Each view owns rows for one aggregate type. Its `view_id` must be the aggregate
ID or `None` to skip an event. A different ID fails the event before the write.
Keep shared rows, arbitrary SQL, globally ordered decisions, workflow starters
and `flow.waits` on ordinary subscriptions. The backend registration interface
is for trusted adapters. Adapters must preserve the registered filter and revision.

Rust `partition_v1` and SQL `flow_partition_v1` frame the type followed by the
ID. Each field is its UTF-8 byte length in four big-endian bytes followed by
the bytes unchanged, without Unicode normalization. Take the first four bytes
of SHA-256 as an unsigned big-endian integer modulo the count. The result is
zero-based. See the [fixed vectors](tests/routing-v1.json) for the type, ID,
full hex digest and partitions at counts 1, 3, 4 and 16.

### Online generation switching

Use one primary with the same trusted schema search path for workers and
readers. Choose a stable logical read name such as `order_totals`. Each
generation needs its own `ProjectedView::SUBSCRIPTION`, positive generation
number and empty table. Keep each physical name bound to one definition
and destination. Prebuild the routing index before a busy cutover.

1. Register the initial generation, including count one, and run its worker.
   Call `handler.publish_generation(&pool, "order_totals", 0, head)` with
   the local committed head, or `LogPosition::START` on an empty log. The
   returned publication epoch starts at one. Use the same registration to
   construct another handler if the worker has taken ownership of the first.
2. Route all readers through `store.projection_snapshot("order_totals", target)`.
   Use the required local log position or `LogPosition::START` for an
   unconstrained read. `Ok(None)` means coverage is behind. Retry within
   the request deadline. On success check `revision()` before decoding
   and use `load(id)` for every row in the request. Each load returns an
   optional version and JSON payload. Drop the snapshot promptly. Its
   repeatable-read transaction pins one epoch and can delay log progress.
   Static `Sources::view` and direct table queries stay on their physical
   subscription. Drain those readers before switching.
3. Register a new generation and replay alongside the serving one. Change
   `REVISION` for incompatible folding, mapping or upcasting code. The store
   cannot infer changes to Rust code. Stop binaries that predate definition
   checks and deny their database login. Compatible workers can restart
   in place. All workers must use the current baseline.
4. Sample `store.committed_head()`, wait for both physical subscriptions
   through that position and compare the candidate with a serial replay of
   its definition. Call `candidate.publish_generation(&pool, "order_totals",
   expected_epoch, head)`. The transaction locks both sets of checkpoints
   while allowing event appends. It rejects a parked candidate or one behind
   any serving partition. Let it catch up and retry if necessary. A successful
   commit publishes the next epoch. After a lost response inspect `epoch()`
   and `generation()` in a fresh snapshot before deciding whether to retry.
5. Keep the previous worker and table available for rollback. Publish that
   handler again using the current epoch and a fresh common head. Never
   reset cursors or edit the registry. Stop retired workers when the rollback
   window closes. Retain the tables until all pinned readers have drained.

Grant readers SELECT on the registry, checkpoints, log and view tables.
Restrict registry writes to the publisher. Restore all generations and
their ownership rows together. Run the [restore procedure](#backups-and-restores)
before reopening traffic. It rebases each physical checkpoint and leaves
the generation and publication epoch intact. Discard pre-restore positions.
See the [two-build drill](../../tests/topology/generations.py).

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

## Opt-in physical replica reads

Keep the command framework, snapshot store, workers, maintenance, diagnostics
and receipt resolution on the primary. Existing `QueryHandle` handlers retain
their own connections, so keep them primary-bound. Use `reads::PgReadRouter`
only for projections that can execute entirely on its supplied connection.

```rust,no_run
use std::time::Duration;
use cqrs_es_flow::{ConsistencyToken, Sources};
use postgres_es_flow::reads::{Fallback, PgRead, PgReadRouter, ReadError};
use sqlx::{PgConnection, PgPool};

struct Orders;
impl PgRead for Orders {
    type Output = i64;
    fn sources(&self) -> Sources { Sources::new().named("orders") }
    async fn read(self, conn: &mut PgConnection) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT count(*) FROM order_view").fetch_one(conn).await
    }
}

async fn read(primary: PgPool, standby: PgPool, target: ConsistencyToken)
    -> Result<(), ReadError>
{
    let router = PgReadRouter::new(primary).with_replica(standby).await?;
    let limit = Duration::from_secs(1);
    let fallback = Fallback::PrimaryAfter(Duration::from_millis(100));
    let recent = router.ask_after(Orders, target, limit).await?;
    let approximate = router.ask_relaxed(Orders, Fallback::Never, limit).await?;
    let verified = router.ask_replica_after(Orders, target, fallback, limit).await?;
    Ok(())
}
```

* Construct once per trusted topology. Use bounded, endpoint-specific pools,
  including a small primary read pool to cap fallback. Both roles need
  `EXECUTE ON FUNCTION pg_control_system()` for physical identity checks.
  Grant only the required SELECT access to projection tables, `flow_checkpoints`
  and the `tx` and `position` columns of `flow_log`. Apply migrations on the
  primary and verify replay before enabling traffic.
* Relaxed reads allow arbitrarily stale results. For strict reads supply a real
  event token resolved on this primary, list every relevant subscription and
  ensure their filters include the events. The router checks the log position
  and every checkpoint (including minimum partition coverage) in the same
  read-only repeatable-read transaction that serves the result. It releases
  insufficient snapshots between polls. On the primary, a missing or incomplete
  checkpoint returns `ReadError::MissingSource`. A parked checkpoint returns
  `ReadError::ParkedSource` only if it blocks the requested position. On a
  standby both conditions can reflect replay lag, so polling or fallback
  continues until the deadline. Register sources before serving strict reads.
  Names bind to physical subscriptions. For published generations use
  `store.projection_snapshot(name, target)` on the primary.
* The budget starts at the router call. Account separately for earlier token
  resolution. Acquisition, polling, optional fallback and query execution share
  that budget. Fallback starts a new verification on the primary after a replica
  error or the configured wait. A detected endpoint mismatch fails closed.
  A started handler is never retried. The router caps `statement_timeout` at
  the remaining budget before verification and handler execution, preserving
  tighter server limits. PostgreSQL applies this per statement. Call
  `reads::refresh_read_timeout(conn).await?` before each additional statement
  or after lengthy computation. Keep a server cap for client cancellation.
* Monitor `flow_read_fallback_total`, read timeouts, replication lag and pool
  waits. To roll back, retire the router and use primary-only reads.
  **Before promotion, restore or generation replacement**, fence traffic,
  call `retire()` on every process, discard pools and outstanding tokens, then
  construct a new router after verifying the authoritative history. System ID,
  database name, OID and recovery role cannot prove timeline continuity.
  Automatic failover with outstanding legacy tokens is unsupported.

### Receipts across promotion

Use `PgReadRouter::fenced(primary, authority).await?` and optionally
`.with_replica(standby).await?`. Give each data deployment a dedicated
control database or schema on an independent, strongly consistent writer.
Provision this table there once and grant the application SELECT only.

```sql
CREATE TABLE flow_read_authority (
    singleton boolean PRIMARY KEY CHECK (singleton),
    generation uuid
);
INSERT INTO flow_read_authority VALUES (true, NULL);
```

Only one trusted failover controller may change the decision. Publish the
initial UUID returned by `reads::current_generation(&primary)` after checking
the intended primary against your inventory. Use a separate bounded control
pool pinned to that writer. Never replicate the decision from the data
cluster, cache it locally or restore an older decision. Missing authority
or a NULL decision blocks reads. A changed decision retires the router
and its clones. The router checks authority before the handler and before
returning results, including relaxed reads and primary fallback.

* Give data readers SELECT on `flow_read_generations` and the additional
  `metadata` and `erased` columns of `flow_log`. The primary proof queries
  also need the stream key and sequence, restore checks and access to
  the captured events tables. Reserve generation changes for operators.
* Call `router.send(&handle, id, command, command_id).await?` using a handle
  built on that exact pinned primary. A store-erased handle cannot check
  this binding. Keep capture enabled and exclude erasure, pruning, restore
  and endpoint changes during sends. A failure after dispatch may mean
  the command committed. Reconcile before retrying with the same ID.
* Pass `Receipt::Issued(&issued)` to `router.ask_receipt(query, receipt,
  Some(fallback), budget)`. Use `None` for primary-only reads. Resolution,
  waiting and handler execution share this deadline. For transport use
  `router.token(&issued).await?` and pass a parsed `LineageToken` as
  `Receipt::Token(token)`. Only accept trusted tokens. The `r1:` string
  carries the issuing generation, random write UUID and local position.
  It is unauthenticated. Fenced routers reject bare local tokens.
* For several writes in one fenced history, use
  `router.ask_receipts(query, &receipts, route, budget)` with a nonempty slice.
  The router resolves all receipts in one primary snapshot, rechecks every
  event proof in the serving snapshot and waits for every source to cover
  the greatest position. Verified zero-event writes add no wait.
* The send records the last event sequence and write UUID before returning.
  Duplicates use the observed stream head and require a write UUID there.
  Only a successful empty send checked against the issuing events tables
  resolves to `None`. A missing event on a later primary fails verification.
  Tokens require the issuing generation in the selected ancestry and the
  same write at the exact position in both primary and serving snapshots.

For promotion, first set the authority decision to NULL, stop admission
and fence the old writer and workers through your deployment system.
Drain in-flight commands. Promote the chosen standby, then call
`reads::advance_generation(&promoted, expected)` with its expected previous
UUID. Publish the returned fresh UUID only after verifying the new primary.
Wait for replica replay of that marker before enabling standby reads.
Create fresh routers and discard old pools. For a logical restore run
`rebase_after_logical_restore` instead, even when no rows need rewriting.
It replaces the ancestry. Publish the fresh root UUID and discard all old
receipts. Never reactivate an old UUID, including during rollback.

This protocol fences routed reads and checks command admission. It cannot
stop an independent writer, elect a primary or recover lost writes.
The [failover drill](../../tests/topology/replica.py) exercises the protocol.

## Fixed shard routing

Run `python -B tests/topology/shards.py 16 --example` from the repository root.
The [two-cluster example](examples/two_clusters.rs) covers setup, retries and combined reads.

Use `postgres_es_flow::shards` only for a new deployment with a concrete
isolation requirement. Keep one bounded pool per independent primary. The
connection budget is the sum of pool limits across shards and processes,
plus listeners, administration and replication. Never load balance a pool
across histories. Pin the expected system identifier from an independent
inventory and the database name. Physical clones share an identifier and
cannot be registered as independent shards.

For a populated single store, rehearse the [stopped placement drill](../../tests/topology/placement.py)
before cutover. It covers an explicit Order ID mapping to two empty targets.
Existing workflow state, embedded references and external effects require
application-specific handling. Keep the source fenced after activation.

1. Supply one complete `Ownership::new(revision, shards, placements)`
   manifest. Assign each related group to exactly one shard. Only for
   independent streams, assign permanent buckets 0 through 255 explicitly.
   Missing buckets fail closed. Adding a primary never redistributes keys.
2. On each fresh primary install the ordinary public schema, migrations,
   default capture on `events` and any snapshot tables. As the trusted owner
   call `manifest.provision(name, &pool)` once before opening traffic. This
   installs ownership guards and `public.flow_owners`. Keep DDL and ownership
   changes away from the runtime role. Grant it SELECT on that table and
   EXECUTE on pg_control_system() alongside the ordinary runtime privileges.
   Use a trusted search path and restrict CREATE on public. Deny TRUNCATE,
   direct writes to partition leaves and the ability to disable triggers.
   The standard optional snapshot table is `public.aggregate_snapshots`.
   Call `manifest.require_snapshots()` before provisioning and on restart
   to reject a missing table. An existing table requires the snapshot feature.
3. At startup pass a map of shard names to stores into `manifest.connect_bounded`.
   It checks the sum of pool maxima against the supplied per-process budget
   before building any application. Reserve capacity separately for other
   processes, standby readers, listeners and maintenance. `connect` relies
   on the individual pool limits alone.
   Every primary must be available for verification. Build all handlers
   from the supplied local store. Run one worker group per entry returned
   by `router.applications()`, with independent scheduling and timeouts.
   A later outage affects only requests to that primary.

```rust,no_run
# use postgres_es_flow::shards::Ownership;
# use postgres_es_flow::PgFlowStore;
# use std::collections::BTreeMap;
# async fn route(manifest: Ownership, stores: BTreeMap<String, PgFlowStore>)
# -> Result<(), cqrs_es_flow::FlowError> {
let router = manifest.connect_bounded(stores, 16, |store| {
    let events = postgres_es::PostgresEventRepository::new(store.pool().clone());
    (store, events)
}).await?;
let target = router.group(4, "north", 7, "42")?;
let (_store, _events) = target.app;
assert_eq!(target.id, "gnorth/7/42");
# Ok(())
# }
```

Group and local keys must be 1–128 ASCII letters, digits, underscores or
hyphens. The persisted ID is `g<group>/<generation>/<local>`. Independent
streams use `b<bucket>/<generation>/<local>` with
`partition_v1(aggregate_type, local, 256)`. Treat placement mode, spelling,
generation and bucket assignments as immutable for each stream. Authenticate
the group before routing. This API assumes trusted application code.

Use the returned ID for the command, payload references, snapshots, capture,
view keys, waits, deadline owners and erasure. Route related streams with
the same group and their own local IDs. The command ledger already includes
the stream key. Preserve the command ID on retries, including after restart.
Use event-derived workflow IDs and keep the scoped ID in workflow state.
For recurring or multiple deadlines use the routed aggregate type and ID
with a distinct slot per alarm. Subscription names and cursors stay local.

The optional schema checks ownership under a shared row lock through commit
on inserts, updates and deletes in events, standard snapshots, command ledger,
log, waits and deadlines. Reprovision older optional schemas before starting
this build. For trusted administrative writes start `route.maintenance(kind)`
and use that transaction and `route.id` throughout. Grant the maintenance
role EXECUTE on `public.flow_lock_owner(text,text)`. Quiesce writers and
workers for erasure. Follow the normal snapshot locking and erasure sequence,
including application views, workflow state and the combined consumers.
The lock protects placement. Application SQL still needs its own tenant
predicate and authorization.

Use `router.diagnostics(shard, &scan)` for a shard-wide operator. Keep each
`ScopedInstance` for `router.history_page` and `router.operate`. Build decisions
with `instance.action(request_uuid, operation)` to scope a local request
UUID to the instance. Use the same UUID for retries. A history
cursor belongs to one instance, map revision and primary history. Operator
decisions check the selected instance and lock all of the shard's owners
through commit because workflow state is application-defined. Grant that
role EXECUTE on `public.flow_lock_owners()`. Keep tenant-facing APIs separate
and check the instance's owner before exposing data. See the
[local checkout drill](../../examples/checkout/README.md#local-checkout-on-fixed-shards).

Never reroute an uncertain commit. Reconcile and retry only on the same
owner with the original command ID and deduplication enabled. Preserve
ledger entries throughout the retry window. See the
[lost response drill](tests/command_ids/isolation.rs).

## Shard receipts and combined projections

Use `Routed::send` with a function that selects the local application's
`Handle` and a stable command UUID. Keep the resulting `ShardSent` intact.
Inspect `shard()`, `owner()`, `generation()` and `history()` before resolving
a position. `local()` retains the outcome, stream and attempt UUID.
`router.token(&receipt)` resolves the final event of that write on its
issuing primary, even after another append. A duplicate targets the head
observed during the retry. Only a proven empty write returns `None`.
Resolution checks the live owner and history even for that empty result.
An unavailable or retired origin returns an error.

Build the handle exclusively from the selected application. Its underlying
pool is opaque to the router. Keep event capture enabled and preserve
events and metadata during sends. The router checks the primary before
execution and verifies capture against `public.events` after execution.
This adds database round trips and can scan a long stream. A failed
post-send check can follow a committed command. Reconcile capture and
ownership before retrying with the same command UUID. See the
[receipt drill](tests/command_ids/receipts.rs).

Transport a `ShardToken` as its opaque `s2:` string (also its serde form).
It carries the shard, system identifier, database, owner, generation and
nested `r1:` receipt. Only the canonical encoding emitted by Display is
accepted, up to 2,048 bytes. Preserve field order and whitespace exactly.
Older `s1:` strings are rejected. Accept only trusted tokens.
`router.validate` and combined waits check the fixed deployment. Keep legacy
`tx.position` tokens on single-store calls. Retire routers and invalidate
tokens before changing history, ownership or endpoints.

Install `postgres_es_flow::shards::COMBINED_DDL` once on a pinned destination
primary. Give the importer read access to source logs, generations and
erasure revisions, SELECT/INSERT/UPDATE on `flow_erasure_consumers` and
read/write access to both destination tables. Open the projection once at startup. Run an
independent import loop per shard with bounded retries and idle backoff.

```rust,no_run
use postgres_es_flow::shards::{Combined, CombinedView, Router, ShardToken, Target};
use cqrs_es_flow::{FlowError, LogEvent};
use serde_json::Value;
use std::time::Duration;

struct Counts;
impl CombinedView for Counts {
    const NAME: &'static str = "counts_v1";
    fn apply(old: Option<Value>, _: &LogEvent) -> Result<Option<Value>, FlowError> {
        let n = old.and_then(|v| v.as_u64()).unwrap_or_default();
        Ok(Some(Value::from(n + 1)))
    }
}

# async fn example(router: &Router<()>, destination: sqlx::PgPool, a: ShardToken,
# b: ShardToken) -> Result<(), Box<dyn std::error::Error>> {
let counts = Combined::<_, Counts>::open(router, destination.clone()).await?;
counts.import("A", 100).await?;
counts.import("B", 100).await?;
counts.wait(&[Target::Token(&a), Target::Token(&b)], Duration::from_secs(2)).await?;
let row = counts.load("A", "Order", "gnorth/7/42").await?;
# Ok(())
# }
```

A fold owns one JSON row per source and stream. Use deterministic updates
without external effects. Returning `None` removes the row. Each batch
commits with its input cursor. A failed fold rolls back the batch.
After a process exit, reopen the same projection and retry each input.
Keep polling after a zero result. The source may be idle or another
importer may have advanced the cursor before this batch could commit.
See the [crash and replay drill](tests/command_ids/import_crash.rs).

Use `set_parked` to suspend a failing input explicitly. Waits include receipt
resolution and every required destination cursor in one budget. Already
covered tokens can succeed during a source outage. No global event order
or atomic cross-database snapshot is provided.

### Combined queries on a primary or standby

Use `Combined::ask` to read several rows in one destination snapshot.
`Combined::ask_replica` serves only from a physical standby of that
destination. Both take a nonempty target list and nonempty row list.
Nest sends and tokens with `Target::all`. An empty group or proven
no-event send adds no cursor constraint. The router validates every
origin and ownership generation before computing one maximum per shard.

```rust,no_run
use postgres_es_flow::shards::{Combined, CombinedRow, CombinedView, ShardSent, ShardToken, Target};
use std::time::Duration;
# async fn query<V: CombinedView>(view: &Combined<'_, (), V>, standby: &sqlx::PgPool,
# sent: &ShardSent, token: &ShardToken) -> Result<(), Box<dyn std::error::Error>> {
let targets = [Target::all([Target::Sent(sent), Target::Token(token)])];
let keys = [
    CombinedRow::of::<V>("A", "Order", "gnorth/7/42"),
    CombinedRow::of::<V>("B", "Order", "gsouth/7/42"),
];
let rows = view.ask_replica(standby, &targets, &keys, Duration::from_secs(2),
    |rows| rows).await?;
# Ok(())
# }
```

Declare all rows up front. Each `CombinedRow::of::<V>` selects a projection
by its stable name on this destination. Open every projection against the
same manifest first. Every selected projection must cover **every** target,
even for a shard absent from its requested rows. A read-only repeatable-read
transaction checks cursors and fetches rows in request order. Missing rows
return `None`. Missing inputs, unresolved sends, insufficient parked inputs
and stale identities fail closed. After releasing the snapshot the reader
checks the live erasure revision of each required source. Only then does
it call the synchronous handler once. Keep it short and pure. The budget
covers database work, including polling. Drop the future to cancel.

Use pinned pools and a trusted search path. Grant the destination reader
SELECT on both import tables and EXECUTE on `pg_control_system()`. The
standby path also needs the destination primary for current progress and
identity checks. It compares role, system identifier, database name and
OID, source histories, consumer IDs and erasure revisions. Lag can exhaust
the deadline. There is no automatic primary fallback. Fence and drain
both endpoints before promotion, restore or ownership changes. See the
[paused replay drill](tests/command_ids/combined.rs).

### Erasure and recovery of combined views

Use `Combined::load`, `ask` or `ask_replica` for serving reads. Restrict direct SQL access
to trusted importers. A successful wait proves cursor coverage only.
The load reads one contribution and its revision together, then validates
against the live source. It fails during outage, changed history, pending
erasure or replay. A concurrent erasure can commit after that check.
Drain in-flight reads and invalidate any downstream caches before reporting
completion. Compose totals from checked contributions. Shared mutable rows
and external side effects are unsupported.

* Provision fresh shard and combined schemas for this unreleased change.
  Keep the entire surviving log. Each nonempty delete or update of the
  source log and each truncate advances a durable revision in the same
  transaction. Offline rebase has a separate history fence. Erase canonical
  events, snapshots, workflow state and other copies separately as described
  under [Retention and erasure](#retention-and-erasure).
* Keep polling each input, even while parked. A changed revision clears
  that shard's contributions and resets its cursor atomically. Retry
  `CombinedError::Replay` to rebuild in bounded batches. Unpark to continue
  replay. Clearing can be one large delete. Replay costs a full source scan
  and needs to catch up with writers before reads resume. Budget for both.
  This coalesces changes without storing subject IDs. Only the current
  incarnation is replayed, so a delayed reset cannot delete a recreated
  stream by ID. Other inputs keep their own cursors.
* Record `erasure_revision(shard)` and the source generation independently
  with the erasure request. Require `pending_erasure(shard)` to return an
  empty list for all affected sources. Each registered destination UUID
  acknowledges removal only after commit. Replay readiness is separate.
  Match UUIDs to `flow_erasure_consumers` on the source. Never prune the
  revision or registry. Retire a registration manually only after destroying
  all copies and retiring backups. Keep one live destination per UUID.
* After restoring an older destination, fence old jobs and readers, restore
  both tables together and reopen every projection before serving. This
  registers any missing acknowledgements again. Run imports and check
  readiness. Never put an unverified backup directly into service.

For source replacement see the [recovery test](tests/command_ids/combined.rs).
`Combined::recover` replaces one retired history with unchanged ownership
and database name. Use the independently recorded retired UUID and erasure
revision. It clears that input and preserves other shards. It cannot prove
backup provenance or recover lost writes. Isolating former writers, auditing
the backup against erasure requests and accepting any data loss remain
operator responsibilities.

## Ownership authority and fencing

Use [shards::authority](src/shards/authority.rs) to qualify writer exclusion
for **one group on a dedicated pair**. For shared primaries, follow the
[stopped transfer procedure](#stopped-transfer-on-shared-primaries)
instead of the dedicated grant sequence. The third primary C publishes the
ownership decision. A and B keep independent durable copies as witnesses.
All three must participate in changes. No majority election, timeout or
application routing refresh can open a writer.

The dedicated protocol controls admission only. It does not move events, translate
stream IDs, invalidate old worker tokens on a returning database, reconcile
messages or publish a new application manifest. Use the
[disposable drill](tests/command_ids/shards/authority_drill.rs) until
those transfer steps are supplied. Never grant a populated destination
merely because its source was fenced.

### Bootstrap and trust

1. Pin three independent primary systems and database names. Use
   authenticated operator pools and durable WAL on all three. Exclude
   concurrent physical clones, independent participant rollback and
   asynchronous failover with lost commits. These require external fencing.
2. Provision the group on A and an empty ownership map on B with the same
   fixed routing manifest. Install any optional messaging schema first.
   Keep application and maintenance traffic stopped during installation.
3. Construct `Authority::new(control, a, b)` in that permanent order with
   `(Shard, PgPool)` endpoints. Run `install(group, generation)` once as
   schema owner. A partial installation must stay offline. Verify all
   three records before enabling use. Never reinstall over a lost record.
4. Reserve changes to `flow_authority`, `flow_owners`, trigger definitions
   and replication settings for trusted administration. Application roles
   must have no ownership, DDL, TRUNCATE, replication or trigger bypass
   rights. Keep operator credentials separate. Use bounded connection and
   statement timeouts. Treat a timeout as an uncertain result.

### Decision protocol

Read `current()` and submit the exact returned decision to `advance` for
one intended transition. Keep the move UUID with the operator request.
After an error, inspect the recovered phase and UUID before deciding what
to do next. Blindly advancing a newly read token can authorize a grant.

| Current phase | One successful advance | Writer after the step |
| --- | --- | --- |
| Active | Allocate a move UUID and enter Planned | Source at generation g |
| Planned | Delete the source ownership row and record Fenced | Neither |
| Fenced | After external reconciliation, irrevocably grant g + 1 | Neither |
| Granted | Insert the new ownership row and record Active | Destination at g + 1 |

Every transition locks the singleton `public.flow_authority` rows in
C, A, B order and checks installation, ordered systems, group, source,
generation, phase and move UUID. It verifies the local ownership rows
and required triggers. Existing stream triggers lock the matching owner
through commit. The [queue guards](src/shards/authority.sql) take the same
shared lock for workflow, history and optional message writes. Workflow
claims lack a tenant key, hence the dedicated database requirement.

Each participant changes its decision and local writer row atomically.
Commit order is departing source, destination, then C. The first durable
commit binds the decision even when its acknowledgement is lost. No
activation starts until a separate transaction observes the committed
grant and both ownership maps empty. An outage may leave the existing
writer running or both sides closed. Previously authorized work can finish
after disconnection. New transitions require all three matching records.

### Interrupted publication or older authority backup

Take the old control endpoint out of service before restoring C. Restore
the same installation and pinned history in isolation. Keep A and B
intact. With all three reachable, call `recover()` and confirm `current()`
before publishing routes. Recovery can finish a previously authorized
activation. Keep applications stopped if data readiness is uncertain.

Recovery accepts matching witnesses or a departing source exactly one
legal step ahead of its peer. It completes that step and repairs C last.
The control record may lag multiple generations. A newer control record,
divergent move, missing evidence, unexpected writer or missing guard
blocks recovery. Resolve such failures offline from intact durable
histories. Never lower a generation or recreate an owner from a cached
manifest. A return move needs a fresh grant at a higher generation.

## Stopped transfer on shared primaries

The [stopped transfer drill](tests/command_ids/shards/authority_drill.rs)
covers one named group on A, unrelated groups on A and B, and a separate
control primary C. Use a fresh shared installation for a fixed pair. The first
move goes from A to B. On each return trip swap source and destination
in the steps below and keep the constructor arguments in their original order.
The dedicated fencing protocol and earlier staging-only installations
have different schemas. Rehearse on disposable copies first.

### Prepare once

* Use the same endpoint pins, roles and durability rules as the
  [ownership authority](#ownership-authority-and-fencing). Use a fresh
  authority installation for the shared pair. Do not mix the two modes.
* Provision both databases with the fixed manifest and default public
  tables. Use group keys. If messaging is enabled, install it before the
  transfer guards and restrict the route map to these two primaries.
* Each workflow must carry an immutable routed stream ID such as
  `gnorth/7/42` in `correlation_id`. Supply it at creation. Use the default `correlation_id` metadata key for starter
  inheritance. Use routed view IDs too. Waits, workflow ancestry and outgoing commands must
  agree with the workflow group and generation. History uses its workflow
  or deadline subject. Retained subjects must be unambiguous. Bootstrap
  rejects legacy messages already scrubbed of their routes. Later erasure
  retains two flags for exchange membership and local ownership.
  Complete any interrupted message retirement before starting a transfer.
* With traffic stopped for schema installation, construct
  `Authority::new(control, a, b)` and call `install_stopped("north", 7)`
  once. It installs [row guards](src/shards/transfer.sql) and validates
  existing records. Allow for rewrites of existing workflow, history,
  wait, view ledger and message rows. Keep partially installed databases
  offline. Grant the operator role EXECUTE on
  `public.flow_lock_workflow_owner(uuid)`. Keep staging, authority and
  gate tables private. Resume unrelated work on both primaries.
* Deploy transfer-aware workers on both primaries before planning. Keep
  projection registrations and schemas stable. Use the same subscription
  names, projection generations and partition definitions. Keep all writes
  to public view tables in the guarded ledger transaction. Each view must
  have a matching ledger row and the standard view_id, version and payload
  columns. Use simple lowercase public table names. Keep external effects
  and application data independent of physical routing. Application JSON,
  including workflow state and command payloads, is opaque. Never grant
  application roles TRUNCATE, DDL, trigger bypass or owner-map writes.
* Reserve two operator connections on each possible destination. The import holds the delivery horizon
  while another connection allocates a real local transaction ID per source
  transaction. Allow temporary space for the group, per-stream digest work,
  WAL and the isolated copy. The trial and final import both consume
  transaction IDs and sequence values. Gaps are normal.

### Execute and resume

Use the exact `Decision` from `current()` with each `advance(&decision)`.
Require `is_stopped_transfer()` and check `owner_key()`, `generation()` and
`phase()` before each advance. Keep the transfer UUID returned by the first
step and compare it on every subsequent call.

| Result | Durable effect |
| --- | --- |
| Planned | Both databases drain writes to either end of the group's messages. Pending attempts park at infinity. Local source commands may still commit. |
| Fenced | A waits out earlier writers, saves original queue times, clears lease tokens and expiries, parks workflows and deadlines, then deletes the ownership row in the same commit. Neither primary accepts the group. |
| Staged | B stores the source rows in private `flow_transfer_stage` under the transfer UUID. The authority and both witnesses retain per-relation counts and SHA-256 digests. Both writers remain closed. |
| Granted | B verifies the manifest and rehearses the full translation inside a rolled-back savepoint. Success publishes the durable grant for B at generation + 1. Both writers remain closed. Recovery must now go forward. |
| Active | B repeats verification and atomically commits the translated data, message routes, queue and new ownership row. A stays fenced. |

The [copy](src/shards/transfer.rs) streams ordered source JSON text in
bounded batches into a single destination transaction. Treat staging and
the old source as sensitive retained data. Quarantine both after cutover.
The [translation](src/shards/translate.sql) preserves stream sequences,
redactions, original deadline IDs, generations and due times. It assigns
local capture positions, reconstructs the visible and outstanding sets
for both snapshot columns and sets imported command ledger xids to zero.
Use the persisted deadline ID for retries. Rescheduling and cancellation
locate the original deadline by its logical key.

At the fence A locks checkpoint writes while draining handlers and recording
per-event coverage. A subscription reaching a fenced event pauses there until
grant or rollback. After grant A consumes retired rows without invoking
handlers. B uses the original logical subscription names to skip covered
events and deliver outstanding events in the new partition. Skipped rows
use the same dispatch suppression as tombstones. Neither shared cursor is
copied or reset. Source parking and retry counters stay local. To replay from
scratch use a fresh projection name and empty view. Rebuild combined views
under a fresh name or in a fresh destination and wait for both inputs before
serving. Old combined identities fail the ownership check.

Before grant, use `rollback(&decision)` on a reconciled Planned, Fenced or
Staged decision to restore A at the original generation. Cancelled closes
that transfer UUID. Once all witnesses agree, pass the Cancelled decision
to `advance` or `start_online` to begin a fresh move from the same source.
Keep the new UUID separate from the cancelled stage. Retire that stage
by its original UUID under the usual retention policy.
After any uncertain response, use `recover()` with the same three endpoints
and check the transfer UUID. A committed source manifest requires an identical
recopy. A failed trial permits rollback. After grant repair the underlying
fault and resume forward. Never edit a witness or reopen A manually.

Once Active, deploy a new fixed manifest revision with the group on B at the
new generation. Require fresh receipts. Old tokens fail generation checks.
Dispatch also from B to B for relocated pairs. Validate translated endpoints
in the receiver and refresh independent inbox seals. The [message translation](src/shards/rebind.sql)
preserves commands, replies, permanent keys and retry budgets. No automatic
cleanup or third messaging peer is included.

### Repeated transfers

After each activation, reconcile the transfer UUID and generation on all
three witnesses. Publish the new placement and refresh inbox seals before
resuming delivery. Use the resulting Active decision to start another
stopped or online move of the same group. Call `discard_online` for the
completed online transfer before either kind of move. Each trip creates a
new transfer UUID and increments the generation, including when returning
to a previous primary. Rolling back a stopped plan leaves the generation
unchanged. Upgrade all coordinators together before retrying after rollback.
Older coordinators do not understand the ordering of repeated plans within
one generation.

An outbox follows its sending workflow and an inbox follows the receiving
group. The copy includes both halves of a colocated exchange for comparison.
Only the moving half changes databases. Both primaries rewrite live routes
and preserve IDs, attempts, limits and replies. Schedule dispatch for the
new routes, including same-primary delivery when groups share an owner.
A scrubbed inbox retains its original key and the moving exchange UUID
remains unique across origins. Never reuse workflow or command UUIDs.

At activation the departing primary moves UUID-keyed workflows, waits,
history, deadlines and owned message evidence into the private
`flow_transfer_archive` table under the transfer UUID. This frees runtime
keys for a return trip. Old generation-qualified streams, views, snapshots
and coverage remain isolated by prefix. Budget space for retained copies
and apply the [quarantine and erasure procedure](../../docs/design/0009-cross-shard-workflows.md#operator-runbook)
to archives as well as stages and backups. These guards require fresh
provisioning. Earlier experimental installations have no in-place upgrade.

### Retiring transfer artifacts

Use the operator-only `Authority` on a freshly provisioned shared pair.
The [retirement runbook](../../docs/design/0009-cross-shard-workflows.md#retiring-one-transfer)
describes retention, erasure and restore checks. A typical sequence after
reconciliation is

```rust,ignore
let current = authority.current().await?;
let preview = authority.retirement_inventory(&current).await?;
// Archive the preview. Resolve any online spool and review the transfer ID.
let receipt = authority.retire_transfer(&current, transfer_id, retention).await?;
```

The operator supplies the historical transfer UUID and minimum age as
`std::time::Duration`. The control database records each terminal decision
after both data commits. Cleanup uses that decision's original source and
generation even after a return move. It refuses to run during an open
capture, an unfinished transfer or witness disagreement. Each data primary
commits independently, followed by a control receipt. After a disconnect
obtain the agreed decision again and retry the same UUID. A completed
receipt with reappearing artifacts fails closed.

Retirement deletes the isolated stage, archive, old events, snapshots
and registered projection rows. It scrubs the old log in place and retains
stream identifiers, positions, coverage, command keys, message evidence
and ownership fences. A cancellation removes only its private stage.
The erasure revision changes when log content changes. Refresh affected
combined views. Budget for scans, one transaction per primary, WAL and
vacuum. Retirement does not return disk space immediately.

## Durable commands between fixed shards

This opt-in path supports one message per workflow transition between
named groups. Keep commands within a single owner on the local path.
See the [checkout](../../examples/checkout/src/split.rs) for a complete
workflow and transactional receiver.

1. With the verified fixed router, call `router.install_messages(name)`
   once per participating primary as schema owner. Use authenticated
   connections with verified endpoints and a trusted search path. Keep
   the installed route table immutable. Grant the runtime SELECT on
   `flow_message_routes` and EXECUTE on `public.flow_lock_message_owner(text)`.
   Grant only required SELECT and INSERT on the outbox and inbox, plus
   UPDATE on outbox ready_at, attempts and reply and inbox reply.
   The home dispatcher also needs SELECT and row-lock privileges on
   `flow_sagas` (UPDATE on one column suffices).
   Restrict direct writes to trusted roles. For an existing installation,
   stop dispatchers, workers and operators on every peer. As schema owner
   apply [message_limits.sql](src/shards/message_limits.sql) if the outbox
   lacks `attempt_limit`, then [message_recovery.sql](src/shards/message_recovery.sql)
   if `flow_message_gate` is absent. Use one transaction per primary and
   reconnect only when all peers have upgraded. Fresh installations include
   both scripts. Grant UPDATE on outbox `attempt_limit` only to
   the recovery operator. Keep credentials, raw envelopes and SQL bind values
   out of logs. Debug output omits the command payload and tenant IDs.
2. Return `Next::remote(state, command, check_at)` from the sending step.
   Use `cqrs_es_flow::workflow::RemoteCommand` with scoped source and target
   IDs, a versioned kind, payload, optional admission deadline and optional
   causal message ID. The serialized envelope is limited to 64 KiB.
   The [wire fixtures](../../examples/checkout/tests/messages.json) use
   instance for correlation, transition and step for the sending decision,
   cause for compensation and the kind suffix for the payload version.
   The logical target includes the owner generation. Message ID equals
   command ID and is independent of route, lease, retry and manifest revision.
   Refreshing a manifest must preserve both pinned database histories.
   Reply rows are keyed by origin and ID on the receiver, then matched by
   ID and the original envelope on the sender.
   An empty kind or oversized envelope fails the step with a reason under
   the same claim. No message is sent. Uncertain storage errors leave the
   lease to expire. `flow_saga_steps_total` counts stored outcomes only.
   Save `ctx.command_id()` in the timer state. Reserve command slot zero
   for this intent. The claimed step, history, timer and outbox insert
   commit together. Unsupported stores must reject this transition.
3. Drive `router.dispatch(home, destination, &receiver)` independently per
   route. Each call claims at most one message and releases the home
   connection. Each router allows four simultaneous calls per destination.
   Budget across routers when sizing pools. Back off on false (busy or idle).
   Destination delivery times out after four seconds. A timeout leaves the
   outcome unknown. The randomized 5-10 second lease covers interrupted
   attempts. After twelve claims automatic delivery stops. Alert on
   exhausted rows returned by `shards::messages::pending(&pool, destination)`.
   Investigate the route, receiver and inbox before calling
   `shards::messages::redrive(&pool, &observed)` to allow one more claim.
   A false result means no grant. Inspect again before intervening.
   Redrive never extends expiry or issues a replacement command.
4. In `shards::messages::Receiver::accepts`, authorize the exact application
   route, workflow, step, kind and payload. In `apply`, write only through
   the supplied connection. Return an error to roll back. A permanent
   rejection rolls back the effect savepoint. With the snapshot feature,
   use `PgSnapshotRepository::append_in_transaction` on a savepoint begun
   from this connection. Propagate conflicts and errors to abort delivery.
   The [test receiver](../../examples/checkout/tests/split.rs) illustrates
   a prepared batch for a new stream. The inbox entry, local effect
   and reply commit together. Ordinary pool-based command handles open
   their own transaction and cannot participate here. External effects
   require separate idempotency.
5. Poll `shards::messages::reply(&pool, ctx.instance_id(), expected_id)`
   on the home primary. A pending reply has unknown outcome. The receiver
   checks expiry only on first admission. Redelivery of an identical
   envelope returns the stored reply, even after expiry. A reused key
   with a different envelope fails. Compensate with a new transition and
   key referencing the original message. Each database commits locally.

### Resolving remote decisions

Home acknowledgements, retry grants, worker decisions and operator actions
lock the same workflow row. An acknowledgement only records the immutable
result of the sending transition. A worker still needs its live claim to
choose the next step. A concurrent operator retry invalidates that claim
and preserves the step and command ID. After the first remote command,
advance, restart and termination are refused. They could strand a charge
or issue a replacement. A retry of an already recorded operator action
keeps its existing result.

Scan `pending` on each home and destination pair. Continue with
`pending_page(pool, destination, Some(last_id))` until empty. Each page
has at most 100 entries. Scan again to pick up concurrent arrivals.
Use the workflow ID to inspect diagnostics and history on the same home.

| Observation | Recovery action |
| --- | --- |
| Pending, attempts remain or lease active | Keep dispatch running with backoff. Treat the outcome as unknown even after expiry. |
| Exhausted | Fix routing or availability, then grant one attempt using the observed row. Competing grants cannot stack. |
| Applied after home cancellation | Reconcile with a new compensation ID referring to the original charge. Never charge again. |
| Rejected or expired at first admission | Release the reservation. An expiry reply proves no effect occurred. |
| Failed workflow with a stored reply | Inspect the failing step. Retry transient local failures. Quarantine a refused compensation for business reconciliation and preserve its evidence. |
| Missing or conflicting evidence | Stop the route and reconcile from trusted records before resuming. |

### Retention and erasure

There is no maximum outage after which a key becomes reusable. The budget
limits automatic claims, and manual redrive can occur arbitrarily later.
Reserve storage for permanent keys. Both ledgers reject DELETE and TRUNCATE.
Pruning a protected workflow or a command on a protected stream aborts
the batch. Finish reconciliation first. The same applies to erasure that
would remove those rows. Stop workers and dispatchers for the affected
workflow before erasure. Restrict these operations to maintenance roles.

1. For a completed execution with all replies stored, call
   `router.retire_message(home, instance, id)` for each message including
   compensation. This clears payloads and replies at the receiver first,
   then clears the home copy and retry counters. Repeat after any lost
   response. Both sides retain immutable tombstones. A delayed delivery
   cannot apply an effect. The home keeps the instance ID, transition and
   destination for duplicate suppression. Use opaque IDs.
2. Run `flow_erase_instance` to remove state, waits and diagnostic history.
   Replayed starters for the retired instance are ignored. Apply the
   application's erasure policy to events, snapshots, views, external logs
   and backups separately. Never restore cleared content into service.
   Failed or unsettled instances stay protected until reconciled.

### Stopped recovery for fixed histories

Use a trusted maintenance connection. Keep normal credentials out of the
recovery environment. The following protocol assumes a complete, known
destination history and exclusive control of restores.

1. Stop workers, dispatchers and operators. On each primary call
   `shards::messages::fence_messages(pool)`. It drains ledger writers and
   persists a fence before scanning the inbox. Store the returned
   `InboxSeal` outside the databases in a trusted, current recovery record.
   It covers the fence, physical system, database and ordered inbox keys,
   envelopes, replies and tombstones. Take a consistent backup while
   fenced. The gate covers message writes only. Other application writes
   require separate quiescence.
2. Restore in isolation. Use only a seal known to cover the last possible
   destination commit and erasure. Invalidate backup authorization before
   allowing further traffic. A matching historical backup and historical
   seal alone cannot prove freshness. Never generate proof from a restored
   copy. If the latest checkpoint cannot be established, keep dispatch
   stopped. This procedure does not recover an independently lost primary.
3. Reconnect with the pinned map and call `resume_messages(pool, &seal)`
   on each fenced database. Missing guards, a wrong fence or changed
   evidence block reopening. Keep applications stopped until all checks
   pass. If one fails, isolate all peers and repair from trusted records.
4. For an older source outbox against an intact newer destination, scan
   every pending page including exhausted messages. Call
   `router.recover_reply(home, instance, id)` to copy only the exact
   committed reply. This path never invokes a receiver. Missing, retired
   or different envelopes require quarantine. Verify workflow state,
   erasure records and pending work before restarting dispatch. Replay
   cannot reconstruct intentions absent from the source backup.

## Operations

Use the [topology tests](../../tests/topology/README.md) to rehearse recovery.
See [benchmark results](../../BENCHMARKS.md) for the measured limits of the local setup.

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

### Diagnosing stalled workers

Install a `metrics` recorder in the application. Handlers emit
`flow_handler_active` and `flow_handler_duration_seconds` by subscription.
Subscription peeks, due claims and diagnostic samples measure pool acquisition
time in `flow_pool_acquire_seconds` and count `flow_pool_timeouts_total`.
`flow_pool_waiters` counts those acquisitions that began with a full pool and
no idle connections. It is an estimate that remains observable while the
database is unreachable through that pool.

For progress and queue gauges, sample at a fixed interval from a task that
keeps running when workers pause. Use a fixed subscription name from your
worker configuration. Each call uses one read-only statement and the store's
clock policy. Monitor sampling errors because gauges retain the last reading.

```rust,no_run
# async fn sample(store: &postgres_es_flow::PgFlowStore) -> Result<(), cqrs_es_flow::FlowError> {
let progress = store.sample_worker_metrics("orders", chrono::Utc::now()).await?;
if progress.captured > progress.readable {
    // Check open transactions across the PostgreSQL cluster.
}
# Ok(())
# }
```

| Persistent signal | What to check |
| --- | --- |
| `flow_horizon_blocked = 1` | Committed captures are above the readable horizon. Check old and prepared transactions, including other databases. |
| `flow_subscription_behind = 1` | Readable work exceeds the checkpoint. Check parked state, retries, active calls and handler durations. |
| `flow_subscription_checkpoint_present = 0` | The checkpoint is missing or partition coverage is incomplete. A registered checkpoint at START reports 1. |
| `flow_subscription_parked = 1` | Inspect the stored error and resume the affected subscription or partition after fixing it. Sampling refreshes each active partition even when the worker is idle. |
| Pool waiters plus rising acquisition time | Check connection usage, long batches and the pool limit. |
| High `flow_hot_stream_ratio` | One stream dominates recent captures. Check the sample size in `flow_stream_sample_events` and correlate with command conflicts. |
| Rising `flow_due_overdue_seconds` | Check paused workers, routing and expired leases for the `saga` or `deadline` queue. This gauge covers all routes, even before a claim. |

`flow_log_tx` and `flow_log_position` expose the captured, readable and handled
stages by subscription. Compare the pair in that order. Positions alone can
move backwards. The returned `WorkerProgress` preserves exact integers and
distinguishes an absent checkpoint from the start position. The handled
checkpoint includes skipped and filtered events. Readable describes the
transaction horizon only. Keep using consistency waits for strict reads.

The skew sample groups the latest 1,000 visible log rows by aggregate type
and ID in PostgreSQL. Only the largest fraction and sample size leave the
database. Avoid putting tenant, command or stream IDs into subscription names.
Stopping the sampler needs no schema change and leaves worker behavior intact.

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

`0002_event_identity.sql` gives each existing and future log row a persistent UUID.
On a populated database this rewrites `flow_log` under an exclusive lock. Plan for
the rewrite before upgrading workers, and apply the migration on every shard before
moving streams.

Keep the original ledger intact. Never edit checksums or run the new script
over a previous development schema. Preserve any needed data separately
before provisioning a fresh database. Use backups from the same baseline
for the [cutover and rollback procedure](#online-generation-switching).

If you manage your schema with another tool (Flyway, `refinery`, `psql`, ...), take the scripts
from `postgres_es_flow::MIGRATIONS` (an ordered slice of `version`, `description`, `sql`), apply
each once, in order, and do not call `migrate` on that database: applying them yourself skips our
ledger, so `migrate` would try to apply them again.

## Layout

| File | |
|---|---|
| `src/schema.rs` | `migrate`, `MIGRATIONS`, the `flow_schema_migrations` ledger |
| `migrations/0001_initial.sql` | Flow schema, capture, projection routing and progress, diagnostics, erasure, retention and restore helpers |
| `migrations/0002_event_identity.sql` | Persistent UUIDs for captured events |
| `src/install.rs`, `src/forget.rs`, `src/prune.rs`, `src/restore.rs` | `install_capture`, `erase_aggregate` / `forget_aggregate` / `erase_instance` / `tombstone_aggregate`, `prune`, `rebase_after_logical_restore`, `committed_head` |
| `src/view.rs` | `PgViewHandler` |
| `src/snapshot.rs` | `PgSnapshotRepository`, `SNAPSHOTS_DDL`, `verify_snapshot_table`, invalidation helpers (`snapshot` feature) |
| `src/log.rs` | gap-safe batch read with the ordering guard, peek |
| `src/subscription.rs` | `PgTx`, `begin`, `wait_for_log`, failure bookkeeping |
| `src/queue.rs`, `src/writes.rs`, `src/control.rs` | the due queue, transactional writes, operator actions |

## License

Licensed under either of Apache License, Version 2.0 or
MIT license at your option.

## Combined failure rehearsal

The [Phase 11 runbook](../../docs/design/0009-cross-shard-workflows.md#operator-runbook) covers alert thresholds,
promotion, quarantine, rollback and old-copy retirement. An experimental
`Authority::install_event_moves` installation supports alternating online
moves of a single event-only group on a fixed pair. It requires stationary
messaging owners. Keep the group free of snapshots, workflow state, timers,
view rows and messages. Purge the completed spool before starting another
move. Retired generations still occupy space. Use the same endpoint order
even when B is the source. Use [repeated transfers](#repeated-transfers) on a shared
installation for workflows and messages.

## Online transfer on shared primaries

Use the [shared installation](#prepare-once) above on a fresh pair. Decide
between stopped and online copy before calling `advance`. Online copy uses
the same routing contract, guards and translation. Keep all
tables, subscription definitions and the set of view tables with moving
ledger entries fixed. Use UTF-8 databases. Reserve DDL windows for trigger
installation and removal. They take table locks. Application roles must
have no access to the private spool, offsets or staging tables.

1. Get the original Active or Cancelled decision from `current()`. Record the group,
   generation and endpoint pins. Call `start_online(&decision, limits)` once
   and save the UUID. If the response is lost, use `online_id(&decision)`.
   Only A owns the group throughout copying. A second start or stopped plan
   fails while the spool exists.
2. Repeat `copy_online(&decision, id)`. The first call materializes the
   group on A at one repeatable-read snapshot. The snapshot sees exactly
   the committed journal prefix through its boundary. Each call transfers
   one batch to B. B commits both the private images and their offsets.
   Retry the same call after a disconnect. An interrupted base transaction
   starts over. A committed base survives copier restarts.
3. Watch `remaining` and `lag` in records. Aim for both to reach zero.
   If lag keeps growing, call `discard_online(&decision, id)` and resize
   or schedule a stopped move. An exhausted journal stops recording and
   invalidates the move while application writes continue. An oversized
   image, missing offset or mismatched before image also blocks progress.
4. Call `finish_online(&decision, id)`. The coordinator drains both message
   gates and A's owner and checkpoints, captures final coverage and leases,
   and seals the journal. It replays the tail and compares per-relation
   counts and SHA-256 seals of sorted row hashes. It runs the full B import
   and reconciliation privately. A's commit revokes A and durably grants
   B the new route before B commits its owner and translated data. C follows.
5. On any uncertain finish call `recover()`. If the full original decision
   still agrees, retry catch-up or discard. If A committed, recovery
   goes forward using the sealed journal and B's offsets. Keep both until
   all witnesses agree. Check the returned transfer UUID, generation,
   `activated_online()` and source. Follow the same client and combined-view
   rollout as a stopped move. Use `discard_online(&active, id)` to purge
   private images and remove capture after reconciliation. Apply the same
   privacy controls to backups, WAL and old source data.

### Sizing and pause limits

Set all five fields of [CopyLimits](src/shards/online.rs) explicitly.

| Field | What it bounds |
| --- | --- |
| `base_bytes` | Source snapshot row images with 256 bytes charged per record |
| `journal_bytes` | All change images from installation through fencing, including old and new values, coverage and parking |
| `batch_bytes` | One batch of up to 256 records, at most 16 MiB. Allow for the largest before/after pair |
| `bytes_per_second` | Sustained logical image rate with one batch of burst. Protocol overhead and local SQL work are extra |
| `pause_ms` | Time from starting the fence through preparation of all three transactions, checked before dispatching A's commit |

The [journal](src/shards/online.sql) serializes moving writers on a
transactional counter until commit. Expect contention and retry transaction
aborts. Reserve at least the sum of both image budgets on each primary
plus space for runtime data, indexes, dead tuples, WAL, sorts and temporary
tables. Enforce physical disk limits separately. The source retains the whole
journal to recover an interrupted publication. Sensitive before images can
outlive application erasure until purge.

This path still scans the group, transfers per-event coverage, allocates
destination transaction IDs and imports all runtime rows during the fence.
Rehearse with representative data. If preparation exceeds the budget the
coordinator abandons the transactions before grant. Statement and idle
transaction timeouts help release locks after disconnects. Commit latency,
rollback, server stalls and forward recovery can extend actual unavailability.
Never reopen A because a deadline expired.
