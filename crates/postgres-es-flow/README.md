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
`flow.command_id` in `flow_commands` (migration `0003`). If another transaction already recorded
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
* Rows are kept forever. Prune `DELETE FROM flow_commands WHERE recorded_at < now() - interval
  '30 days'` once no delivery can still be retried (the worker's retry window and lease are far
  shorter); a pruned id can be accepted again.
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
  aggregate id, delete its events **and** forget its log copy, in one transaction if you can:

  ```sql
  BEGIN;
  DELETE FROM events WHERE aggregate_type = 'Customer' AND aggregate_id = 'c-42';
  SELECT flow_forget_aggregate('Customer', 'c-42');   -- rows deleted from flow_log
  COMMIT;
  ```

  From Rust: `postgres_es_flow::forget_aggregate` with your transaction as the executor, or
  `PgFlowStore::forget_aggregate` on the pool. Events of that aggregate that a subscription has
  not yet consumed are never delivered afterwards. `flow_forget_aggregate` does not touch
  `flow_commands`: a command id recorded there is still refused (`FLW01`) if the re-created
  aggregate receives the same id again.
  Forget an aggregate only together with its events: if its events stay and it gets new ones,
  the next one has no predecessor in `flow_log` and the ordering guard parks the subscription.
* **`TRUNCATE` of the events table.** `install_capture` also installs an `AFTER TRUNCATE`
  trigger that empties `flow_log` (a `DELETE`, not a `TRUNCATE`: it takes no `ACCESS EXCLUSIVE`
  lock on `flow_log`, so running subscriptions are not stalled). `position` and `tx` keep
  increasing, so checkpoints stay valid: a subscription simply sees the events written after the
  `TRUNCATE`. If several events tables feed one `flow_log`, truncating any of them empties the
  copy of all of them. `TRUNCATE` of `flow_log` itself, or `DELETE` of rows from it, is on you
  (it parks subscriptions whose events lose their predecessor, see below).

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
2. Keep workers and event writers stopped until rebasing finishes. The guard refuses work and
   captured writes if they start early.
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
   where it stopped when called again; a second run on a rebased database does nothing.
4. Start the workers. Subscriptions resume exactly where the dump left them; workflows that were
   waiting keep waiting, and wake on the same events they would have.

What the rebase does not change: work after the dump is lost, as with a physical restore (above, the
same three points apply); projections in this database were dumped with their checkpoints and stay
consistent, projections elsewhere need a rebuild; event positions are renumbered, so every token
issued before the restore is meaningless (a wait for one times out).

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

**`flow_log` is a second, permanent copy of every event's payload and metadata**, personal data
included. Deleting an event from the postgres-es `events` table does not delete this copy, and
nothing prunes it. The same goes for workflow data: `flow_sagas` holds each instance's state and its
`wake` (the whole event that woke it), and `flow_history` keeps two rows per step with their details.
`flow_commands` keeps ids only, no payloads.

There are **no pruning helpers in 0.1**, apart from `flow_forget_aggregate` /
`forget_aggregate` for `flow_log` and the `flow_commands` guidance above. To erase an aggregate
(for example a GDPR erasure request):

1. in one transaction, delete its `events` rows and call `forget_aggregate` (above);
   if the forget is missed, the aggregate's id is unwritable until the copy is erased, and the
   re-creation fails with the capture conflict that
   [`cqrs_es_flow::is_capture_conflict`](https://docs.rs/cqrs-es-flow) recognises (see "What the
   capture trigger does to your events" above);
2. delete or anonymise the workflow instances that carry its data yourself (`flow_sagas.state`,
   `flow_sagas.wake`, `flow_history.detail`, `flow_waits`);
3. remember that handlers have already copied what they received into your own projections, and
   backups contain all of it. A `PgViewHandler` row is erased with its ownership record, in one
   transaction (see "Views" below):
   `DELETE FROM order_view WHERE view_id = $1` and
   `DELETE FROM flow_view_rows WHERE view_table = 'order_view' AND view_id = $1`.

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
`flow_log` stays correct regardless. Use the plain event store (`postgres_cqrs`) or the aggregate
store (`postgres_aggregate_cqrs`).

## Migrations

`migrate(&pool)` applies the `flow_*` schema. It keeps its own ledger table,
`flow_schema_migrations`, so it can share a database with your application's sqlx migrations
(`_sqlx_migrations`) in either order, and it never reads or writes that table. Each migration
runs in its own transaction under a Postgres advisory lock (`MIGRATE_LOCK_KEY`), so several
processes may call it at once, and it is idempotent. If a script that was already applied no
longer matches the one this version ships, or the ledger lists a migration this version does not
know, it stops with an error naming the version and changes nothing.

The migrations are plain SQL, applied in order: `0001_initial.sql` creates the complete Flow
schema in one transaction, `0002_capture_unrepresentable_escapes.sql` (migration 2) hardens the
capture against the Unicode escapes `jsonb` cannot represent and marks the capture-conflict
refusal with the `flow_capture_conflict:` marker.

If you manage your schema with another tool (Flyway, `refinery`, `psql`, ...), take the scripts
from `postgres_es_flow::MIGRATIONS` (an ordered slice of `version`, `description`, `sql`), apply
each once, in order, and do not call `migrate` on that database: applying them yourself skips our
ledger, so `migrate` would try to apply them again. Later releases append migrations to the list.

## Layout

| File | |
|---|---|
| `src/schema.rs` | `migrate`, `MIGRATIONS`, the `flow_schema_migrations` ledger |
| `migrations/0001_initial.sql` | Event log, capture and command ledgers, workflows, waits, deadlines, restore functions, and projection ownership |
| `src/install.rs`, `src/forget.rs`, `src/restore.rs` | `install_capture`, `forget_aggregate`, `rebase_after_logical_restore`, `committed_head` |
| `src/view.rs` | `PgViewHandler` |
| `src/log.rs` | gap-safe batch read with the ordering guard, peek |
| `src/subscription.rs` | `PgTx`, `begin`, `wait_for_log`, failure bookkeeping |
| `src/queue.rs`, `src/writes.rs`, `src/control.rs` | the due queue, transactional writes, operator actions |

The measurements behind these choices are in
[the log-gate spike findings](https://github.com/mmisik/cqrs-es-flow/blob/main/docs/notes/log-gate-findings.md).

## License

Licensed under either of Apache License, Version 2.0 or
MIT license at your option.
