//! Subscriptions: fenced checkpoint transactions.
//!
//! One batch is one transaction: the `flow_checkpoints` row is locked
//! (`FOR UPDATE SKIP LOCKED`, see [`begin`]), the batch is read gap-safe, the handler's writes
//! and the checkpoint advance commit together. A competing consumer (another task or process)
//! gets `None` from `begin` instead of blocking, and a stale consumer can never replay: the
//! checkpoint it reads after taking the lock is the committed one.

use std::any::Any;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use cqrs_es_flow::deadline::{RawDeadlineKey, ScheduledDeadline};
use cqrs_es_flow::log::{LogEvent, LogPosition};
use cqrs_es_flow::store::{FailureOutcome, SubscriptionFailure, SubscriptionInfo, SubscriptionTx};
use cqrs_es_flow::tx::{ScheduleDeadline, SpawnWorkflow, TxOps};
use cqrs_es_flow::worker::WAITS_SUBSCRIPTION;
use futures::future::BoxFuture;
use sqlx::postgres::PgListener;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use tracing::{debug, warn};

use crate::log;
use crate::partition::Partition;
use crate::store::PgFlowStore;
use crate::writes;
use cqrs_es_flow::store::ProjectionRouting;

/// Counter: `begin_subscription` found the checkpoint row locked by another consumer.
const CONTENDED: &str = "flow_subscription_contended_total";
/// Channel the capture trigger notifies when installed with `notify`.
const NOTIFY_CHANNEL: &str = "flow_log";
/// Wake-ups from NOTIFY are debounced by this much before the peek (xmin hold-back usually
/// makes the row unreadable the instant the notification arrives; folds bursts).
const NOTIFY_DEBOUNCE: Duration = Duration::from_millis(10);
/// Added to the worker's per-call handler limit for the server-side `statement_timeout` and
/// `idle_in_transaction_session_timeout` of a subscription transaction, so the worker's own
/// timeout (and its `pg_cancel_backend`) fires first in healthy operation and the server's
/// settings are only the backstop.
const SERVER_MARGIN: Duration = Duration::from_secs(5);
/// How long `record_failure` waits for the checkpoint row before treating the failure as stale.
const FAILURE_LOCK_WAIT: Duration = Duration::from_secs(2);
/// SQLSTATE of `lock_not_available` (`lock_timeout` expired).
const LOCK_NOT_AVAILABLE: &str = "55P03";
/// Bound on the `pg_cancel_backend` call (pool acquire included).
const CANCEL_BOUND: Duration = Duration::from_secs(5);

/// A subscription transaction on Postgres. EventHandlers reach it through
/// `FlowTx::backend::<PgTx>()` to write projection rows that commit with the checkpoint:
///
/// ```no_run
/// # use cqrs_es_flow::{EventHandlerError, FlowTx};
/// # use postgres_es_flow::PgTx;
/// # async fn handle(tx: &mut FlowTx<'_>) -> Result<(), EventHandlerError> {
/// let pg = tx.backend::<PgTx>().expect("running on postgres");
/// sqlx::query("INSERT INTO my_view (id) VALUES (1)")
///     .execute(pg.sqlx())
///     .await
///     .map_err(EventHandlerError::other)?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct PgTx {
    pub(crate) tx: Transaction<'static, Postgres>,
    pub(crate) name: String,
    checkpoint_key: String,
    transfer: bool,
    pub(crate) partition: Option<Partition>,
    /// The checkpoint this transaction locked. `advance` does not change it.
    pub(crate) checkpoint: LogPosition,
    /// Where `read_batch` continues: the locked checkpoint, or the position `advance` moved to.
    pub(crate) cursor: LogPosition,
    /// The worker clock's "now" for this transaction (the `now` given to `begin_subscription`).
    /// Time-dependent writes made on this transaction use it; use
    /// [`PgFlowStoreOptions::use_worker_clock`](crate::PgFlowStoreOptions::use_worker_clock)
    /// to make due-time comparisons follow it too.
    pub(crate) now: DateTime<Utc>,
    /// `true` when `begin` found nothing readable and took no lock: `read_batch` is empty and
    /// nothing may be written.
    pub(crate) idle: bool,
    /// The pool this transaction came from, to cancel its statement from another connection.
    pub(crate) pool: PgPool,
    /// Set by `limit_handler_calls`: the server process running this transaction, and whether
    /// `statement_timeout` is still armed.
    pub(crate) armed: Option<Armed>,
}

/// What `limit_handler_calls` set up on the transaction.
#[derive(Debug)]
pub(crate) struct Armed {
    pid: i32,
    /// `statement_timeout` is still the handler limit (until `advance` lifts it).
    statement_timeout: bool,
}

impl PgTx {
    /// The underlying connection, inside the checkpoint transaction.
    pub fn sqlx(&mut self) -> &mut PgConnection {
        &mut self.tx
    }

    /// The subscription's name.
    pub fn subscription(&self) -> &str {
        &self.name
    }
}

impl TxOps for PgTx {
    fn now(&self) -> DateTime<Utc> {
        self.now
    }

    fn spawn_workflow(&mut self, req: SpawnWorkflow) -> BoxFuture<'_, Result<bool, FlowError>> {
        let now = self.now;
        Box::pin(writes::spawn_workflow(&mut self.tx, req, now))
    }

    fn schedule_deadline(
        &mut self,
        req: ScheduleDeadline,
    ) -> BoxFuture<'_, Result<ScheduledDeadline, FlowError>> {
        let now = self.now;
        Box::pin(writes::schedule_deadline(&mut self.tx, req, now))
    }

    fn cancel_deadline(&mut self, key: RawDeadlineKey) -> BoxFuture<'_, Result<bool, FlowError>> {
        let now = self.now;
        Box::pin(writes::cancel_deadline(&mut self.tx, key, now))
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn stage_message<'a>(
        &'a mut self,
        registry: &'a dyn cqrs_es_flow::messaging::Registry,
        message: &'a cqrs_es_flow::messaging::Envelope,
    ) -> BoxFuture<'a, Result<(), FlowError>> {
        Box::pin(
            async move { cqrs_es_flow::messaging::Outbox::stage(self, &registry, message).await },
        )
    }

    fn record_violation<'a>(
        &'a mut self,
        violation: &'a cqrs_es_flow::messaging::Violation<'a>,
    ) -> BoxFuture<'a, Result<(), FlowError>> {
        Box::pin(async move {
            crate::messaging::record_violation(self.sqlx(), violation)
                .await
                .map(|_| ())
        })
    }
}

impl SubscriptionTx for PgTx {
    fn checkpoint(&self) -> LogPosition {
        self.checkpoint
    }

    fn read_batch(&mut self, limit: usize) -> BoxFuture<'_, Result<Vec<LogEvent>, FlowError>> {
        Box::pin(async move {
            if self.idle {
                return Ok(Vec::new());
            }
            let batch = log::read_batch(
                &mut self.tx,
                self.cursor,
                limit,
                self.partition,
                self.transfer.then_some(self.name.as_str()),
            )
            .await?;
            match batch.violation {
                // Nothing safe to deliver: the worker parks the subscription. The checkpoint
                // stays just before the offending row.
                Some(message) if batch.events.is_empty() => {
                    Err(FlowError::OrderingViolation(message))
                }
                // Deliver the safe prefix; the next read parks on the offender.
                Some(message) => {
                    debug!(subscription = %self.name, %message, "ordering violation after a safe prefix");
                    Ok(batch.events)
                }
                None => Ok(batch.events),
            }
        })
    }

    /// `SET LOCAL` (so they end with the transaction) `statement_timeout` and
    /// `idle_in_transaction_session_timeout` to `per_call` plus a margin of 5 s, and records
    /// the backend pid for `cancel_in_flight`. One round trip.
    ///
    /// The statement timeout bounds a single statement, so one call's limit is the right value
    /// whatever the batch size. Healthy operation never reaches it: the worker's own timeout is
    /// shorter, and `advance` lifts the statement timeout before the checkpoint update and the
    /// commit.
    fn limit_handler_calls(&mut self, per_call: Duration) -> BoxFuture<'_, Result<(), FlowError>> {
        Box::pin(async move {
            if self.idle {
                return Ok(());
            }
            let ms = i64::try_from(per_call.saturating_add(SERVER_MARGIN).as_millis())
                .unwrap_or(i64::MAX)
                .to_string();
            let pid: i32 = sqlx::query_scalar(
                "SELECT pg_backend_pid()
                   FROM set_config('statement_timeout', $1, true) AS a,
                        set_config('idle_in_transaction_session_timeout', $1, true) AS b",
            )
            .bind(ms)
            .fetch_one(&mut *self.tx)
            .await
            .map_err(FlowError::storage)?;
            self.armed = Some(Armed {
                pid,
                statement_timeout: true,
            });
            Ok(())
        })
    }

    /// `pg_cancel_backend(pid)` from a separate pool connection (the transaction's own
    /// connection is the one that is stuck). Best effort and bounded.
    fn cancel_in_flight(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(armed) = &self.armed else {
                return;
            };
            let pid = armed.pid;
            let cancel = async {
                sqlx::query("SELECT pg_cancel_backend($1)")
                    .bind(pid)
                    .execute(&self.pool)
                    .await
            };
            match tokio::time::timeout(CANCEL_BOUND, cancel).await {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    warn!(subscription = %self.name, %error, "could not cancel the stalled statement");
                }
                Err(_elapsed) => {
                    warn!(subscription = %self.name, "cancelling the stalled statement timed out");
                }
            }
        })
    }

    fn wake_waits<'a>(&'a mut self, event: &'a LogEvent) -> BoxFuture<'a, Result<u64, FlowError>> {
        let now = self.now;
        Box::pin(writes::wake_waits(&mut self.tx, event, now))
    }

    fn advance(&mut self, to: LogPosition) -> BoxFuture<'_, Result<(), FlowError>> {
        Box::pin(async move {
            if self.idle {
                return Err(FlowError::Invalid(
                    "advance on a subscription transaction that holds no lock".to_owned(),
                ));
            }
            if let Some(armed) = self.armed.as_mut().filter(|a| a.statement_timeout) {
                // The handlers are done: the checkpoint update and the commit (which may wait
                // for a synchronous standby) are not handler calls.
                sqlx::query("SELECT set_config('statement_timeout', '0', true)")
                    .execute(&mut *self.tx)
                    .await
                    .map_err(FlowError::storage)?;
                armed.statement_timeout = false;
            }
            sqlx::query(ADVANCE_SQL)
                .bind(&self.checkpoint_key)
                .bind(to.tx.to_string())
                .bind(to.position)
                .execute(&mut *self.tx)
                .await
                .map_err(FlowError::storage)?;
            self.cursor = to;
            Ok(())
        })
    }

    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<(), FlowError>> {
        Box::pin(async move { self.tx.commit().await.map_err(FlowError::storage) })
    }

    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<(), FlowError>> {
        Box::pin(async move { self.tx.rollback().await.map_err(FlowError::storage) })
    }
}

const ADVANCE_SQL: &str = "
UPDATE flow_checkpoints
   SET tx = $2::text::xid8, position = $3,
       attempts = 0, last_error = NULL, retry_at = NULL,
       updated_at = clock_timestamp()
 WHERE name = $1";

/// `$2` is the worker's `now`, or NULL to compare against the database clock.
const STATE_COLUMNS: &str = "p.name, p.tx::text AS tx, p.position, p.parked, p.attempts,
       coalesce(p.retry_at > coalesce($2, clock_timestamp()), false) AS retry_pending,
       to_regclass('public.flow_transfer_progress') IS NOT NULL AS transfer,
       flow_restore_pending() AS from_future";

/// Read the definition again in the locking statement. Only the child is
/// locked, so other partitions of the same projection can run concurrently.
async fn checkpoint_row(
    conn: &mut PgConnection,
    name: &str,
    clock: Option<DateTime<Utc>>,
    partition: Option<Partition>,
    lock: bool,
) -> Result<Option<sqlx::postgres::PgRow>, FlowError> {
    let tail = if partition.is_some() {
        "c.partition_count,c.routing_version,c.generation,c.source_type,c.view_table,c.projection_revision,c.event_types
         FROM flow_checkpoints p JOIN flow_checkpoints c
           ON c.name=p.projection_name AND c.generation=p.projection_generation
         WHERE p.projection_name=$1 AND p.projection_generation=$3 AND p.partition_id=$4
           AND c.partitions_ready AND p.partition_id<c.partition_count"
    } else {
        "p.partition_count,p.routing_version,p.generation,p.source_type,p.view_table,p.projection_revision,p.event_types
         FROM flow_checkpoints p WHERE p.name=$1 AND p.projection_name IS NULL"
    };
    let locking = if lock {
        " FOR UPDATE OF p SKIP LOCKED"
    } else {
        ""
    };
    let sql = format!("SELECT {STATE_COLUMNS}, {tail}{locking}");
    let mut query = sqlx::query(&sql).bind(name).bind(clock);
    if let Some(p) = partition {
        query = query.bind(p.generation).bind(p.id);
    }
    query.fetch_optional(conn).await.map_err(FlowError::storage)
}

/// What `begin` needs to know about a checkpoint row.
struct Checkpoint {
    transfer: bool,
    key: String,
    position: LogPosition,
    /// Parked, or waiting for `retry_at`.
    blocked: bool,
    /// `flow_restore_pending()` is true when a checkpoint or a `flow_log` row holds a
    /// transaction id this cluster has not handed out yet (a logical restore that was not
    /// rebased), or a rebase is under way. The same gate as `claim_due`'s.
    from_future: bool,
}

pub(crate) fn validate_routing(
    row: &sqlx::postgres::PgRow,
    requested: &ProjectionRouting,
) -> Result<(), FlowError> {
    let stored = ProjectionRouting {
        count: row.try_get("partition_count").map_err(FlowError::storage)?,
        version: row.try_get("routing_version").map_err(FlowError::storage)?,
        generation: row.try_get("generation").map_err(FlowError::storage)?,
        source: row.try_get("source_type").map_err(FlowError::storage)?,
        destination: row.try_get("view_table").map_err(FlowError::storage)?,
        revision: row
            .try_get::<Option<i64>, _>("projection_revision")
            .map_err(FlowError::storage)?
            .unwrap_or_default(),
        event_types: row
            .try_get::<Option<Vec<String>>, _>("event_types")
            .map_err(FlowError::storage)?
            .unwrap_or_default(),
    };
    if stored.count < 1
        || stored.version != 1
        || stored.generation <= 0
        || stored.revision <= 0
        || &stored != requested
    {
        return Err(FlowError::Invalid(
            "inactive or mismatched projection routing".into(),
        ));
    }
    Ok(())
}

fn decode_checkpoint(
    row: &sqlx::postgres::PgRow,
    routing: Option<&ProjectionRouting>,
    partitioned: bool,
) -> Result<Checkpoint, FlowError> {
    let count: Option<i32> = row.try_get("partition_count").map_err(FlowError::storage)?;
    if count != routing.map(|r| r.count) || (count.unwrap_or(1) > 1) != partitioned {
        return Err(FlowError::Invalid("subscription routing mismatch".into()));
    }
    if let Some(r) = routing {
        validate_routing(row, r)?;
    }
    let tx: String = row.try_get("tx").map_err(FlowError::storage)?;
    let position: i64 = row.try_get("position").map_err(FlowError::storage)?;
    let parked: bool = row.try_get("parked").map_err(FlowError::storage)?;
    let retry_pending: bool = row.try_get("retry_pending").map_err(FlowError::storage)?;
    let from_future: bool = row.try_get("from_future").map_err(FlowError::storage)?;
    Ok(Checkpoint {
        transfer: row.try_get("transfer").map_err(FlowError::storage)?,
        key: row.try_get("name").map_err(FlowError::storage)?,
        position: LogPosition {
            tx: log::parse_xid(&tx)?,
            position,
        },
        blocked: parked || retry_pending,
        from_future,
    })
}

/// Creates the checkpoint row of subscription `name` if it does not exist.
///
/// A subscription starts at [`LogPosition::START`] (event handlers see the whole log, the
/// configured backfill), except the built-in wait matcher `flow.waits`: it starts at the
/// *readable head*, the last row below the same xmin horizon the batch read uses
/// (`tx < pg_snapshot_xmin(pg_current_snapshot())`; not `max(position)`, which could include
/// rows that are still hidden). Replaying history through the matcher is pure cost: waits catch
/// up on the events before their own boundary when they are armed, so no wait can need an event
/// the matcher skips (`docs/notes/runtime.md`, "The matcher's first start"). An empty readable
/// log starts it at `START`.
///
/// Called from [`begin`] and from wait arming (`queue::lock_waits_checkpoint`), whichever gets
/// there first; `ON CONFLICT DO NOTHING` makes the first creation win.
pub(crate) async fn ensure_checkpoint(
    conn: &mut PgConnection,
    name: &str,
) -> Result<(), FlowError> {
    if name == WAITS_SUBSCRIPTION {
        sqlx::query(
            "INSERT INTO flow_checkpoints (name, tx, position)
             SELECT $1, COALESCE(h.tx, '0'::xid8), COALESCE(h.position, 0)
               FROM (SELECT 1) AS one
               LEFT JOIN LATERAL (SELECT l.tx, l.position
                                    FROM flow_log l
                                   WHERE l.tx < pg_snapshot_xmin(pg_current_snapshot())
                                   ORDER BY l.tx DESC, l.position DESC
                                   LIMIT 1) AS h ON true
             ON CONFLICT (name) DO NOTHING",
        )
        .bind(name)
        .execute(&mut *conn)
        .await
        .map_err(FlowError::storage)?;
    } else {
        sqlx::query(
            "INSERT INTO flow_checkpoints (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
        )
        .bind(name)
        .execute(&mut *conn)
        .await
        .map_err(FlowError::storage)?;
    }
    Ok(())
}

/// Opens the subscription's transaction.
///
/// 1. Lock-free: read the checkpoint (creating it with [`ensure_checkpoint`] if needed). Return
///    `None` while parked or while `retry_at` is in the future. `retry_at` is compared with
///    `now` if [`use_worker_clock`](crate::PgFlowStoreOptions::use_worker_clock) is set, with
///    the database's `clock_timestamp()` otherwise.
/// 2. Lock-free: peek for a readable row after the checkpoint. If there is none, return an
///    *idle* transaction that holds no lock (an `FOR UPDATE` assigns an xid, which would burn
///    one per idle poll and hold back every other reader's xmin). Its `read_batch` is empty.
/// 3. Otherwise `BEGIN` and lock the row with `FOR UPDATE SKIP LOCKED`. `SKIP LOCKED` (not
///    `NOWAIT`) so contention is a normal empty result and not an error that aborts the
///    transaction; it returns `None` and counts `flow_subscription_contended_total`. The
///    parked/retry state is re-checked on the locked row, whose checkpoint is the authority
///    (a competing consumer may have advanced it since step 1).
/// 4. If the partition probe proved the interval empty, commit its coverage
///    under the lock only if the checkpoint still matches. Return `None`
///    because there is no batch for the worker to handle.
pub(crate) async fn begin(
    store: &PgFlowStore,
    name: &str,
    now: DateTime<Utc>,
    routing: Option<&ProjectionRouting>,
    partition_id: Option<i32>,
) -> Result<Option<Box<dyn SubscriptionTx>>, FlowError> {
    let clock = store.options.use_worker_clock.then_some(now);
    let pool = &store.pool;

    let partition = match (partition_id, routing) {
        (Some(id), Some(r)) if r.count > 1 && (0..r.count).contains(&id) => Some(Partition {
            count: r.count,
            id,
            generation: r.generation,
        }),
        (None, _) => {
            store.remember(name);
            None
        }
        _ => return Err(FlowError::Invalid("invalid partition".into())),
    };
    let Some((seen, probe)) = probe_checkpoint(store, name, clock, routing, partition).await?
    else {
        return Ok(None);
    };
    let mut tx = pool.begin().await.map_err(FlowError::storage)?;
    let idle = matches!(probe, log::Probe::Idle);
    let checkpoint = if idle {
        seen
    } else {
        let Some(locked) = lock_checkpoint(&mut tx, name, clock, routing, partition).await? else {
            return Ok(None);
        };
        if let log::Probe::Cover(head) = probe {
            commit_coverage(tx, seen, locked, head).await?;
            return Ok(None);
        }
        locked
    };
    Ok(Some(Box::new(PgTx {
        tx,
        name: name.to_owned(),
        checkpoint_key: checkpoint.key,
        transfer: checkpoint.transfer,
        partition,
        checkpoint: checkpoint.position,
        cursor: checkpoint.position,
        now,
        idle,
        pool: pool.clone(),
        armed: None,
    })))
}

async fn probe_checkpoint(
    store: &PgFlowStore,
    name: &str,
    clock: Option<DateTime<Utc>>,
    routing: Option<&ProjectionRouting>,
    partition: Option<Partition>,
) -> Result<Option<(Checkpoint, log::Probe)>, FlowError> {
    let mut conn = store.worker_connection().await?;
    let mut row = checkpoint_row(&mut conn, name, clock, partition, false).await?;
    if row.is_none() && routing.is_none() {
        ensure_checkpoint(&mut conn, name).await?;
        row = checkpoint_row(&mut conn, name, clock, None, false).await?;
    }
    let row = row.ok_or_else(|| {
        FlowError::Invalid(format!("missing checkpoint for subscription `{name}`"))
    })?;
    let seen = decode_checkpoint(&row, routing, partition.is_some())?;
    // A logically restored database orders new events before the restored checkpoints: reading
    // would silently find nothing. Refuse until the ids are rebased.
    if seen.from_future {
        return Err(FlowError::Invalid(format!(
            "subscription `{name}`: {}",
            crate::restore::RESTORE_PENDING
        )));
    }
    if seen.blocked {
        return Ok(None);
    }
    let probe = log::peek(&mut conn, seen.position, partition).await?;
    Ok(Some((seen, probe)))
}

async fn lock_checkpoint(
    conn: &mut PgConnection,
    name: &str,
    clock: Option<DateTime<Utc>>,
    routing: Option<&ProjectionRouting>,
    partition: Option<Partition>,
) -> Result<Option<Checkpoint>, FlowError> {
    let locked = checkpoint_row(conn, name, clock, partition, true).await?;
    let Some(locked) = locked else {
        // Another consumer holds the row (rollback happens on drop).
        metrics::counter!(CONTENDED, "subscription" => name.to_owned()).increment(1);
        debug!(subscription = name, "checkpoint locked by another consumer");
        return Ok(None);
    };
    let locked = decode_checkpoint(&locked, routing, partition.is_some())?;
    if locked.from_future {
        return Err(FlowError::Invalid(crate::restore::RESTORE_PENDING.into()));
    }
    Ok((!locked.blocked).then_some(locked))
}

async fn commit_coverage(
    mut tx: Transaction<'_, Postgres>,
    seen: Checkpoint,
    locked: Checkpoint,
    head: LogPosition,
) -> Result<(), FlowError> {
    // The proof belongs to this exact checkpoint incarnation and cursor.
    if locked.position != seen.position || locked.key != seen.key {
        return Ok(());
    }
    sqlx::query(ADVANCE_SQL)
        .bind(locked.key)
        .bind(head.tx.to_string())
        .bind(head.position)
        .execute(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
    tx.commit().await.map_err(FlowError::storage)
}

/// Resolves when a row is readable after the checkpoint of some subscription this store has
/// begun (not parked, not waiting for `retry_at`), or after `max`.
///
/// Polls with the lock-free peek every [`peek_interval`](crate::PgFlowStoreOptions::peek_interval)
/// (sleeping first, so a subscription that is idle cannot spin even while another one drains a
/// backlog). With [`listen`](crate::PgFlowStoreOptions::listen) a NOTIFY wakes the wait early
/// (after a 10 ms debounce); polling stays as the fallback because a notification usually
/// arrives before its row is below the xmin horizon. Spurious wake-ups are fine: the caller
/// just runs an idle pass.
pub(crate) async fn wait_for_log(store: &PgFlowStore, max: Duration) {
    let deadline = tokio::time::Instant::now() + max;
    let interval = store.options.peek_interval.max(Duration::from_millis(1));
    let mut notified = store
        .options
        .listen
        .then(|| store.shared.listen.subscribe(&store.pool));
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return;
        }
        let nap = interval.min(deadline - now);
        match notified.as_mut() {
            Some(rx) => {
                tokio::select! {
                    () = tokio::time::sleep(nap) => {}
                    changed = rx.changed() => {
                        if changed.is_ok() {
                            tokio::time::sleep(NOTIFY_DEBOUNCE.min(nap)).await;
                        } else {
                            notified = None;
                        }
                    }
                }
            }
            None => tokio::time::sleep(nap).await,
        }
        match anything_readable(store).await {
            Ok(true) => return,
            Ok(false) => {}
            Err(e) => warn!(error = %e, "peek for new log rows failed"),
        }
    }
}

async fn anything_readable(store: &PgFlowStore) -> Result<bool, FlowError> {
    let names = store.known();
    if names.is_empty() {
        return Ok(false);
    }
    let mut conn = store.worker_connection().await?;
    // Qualified ORDER BY: a bare `tx` would bind to the `tx::text` output column.
    let lowest = sqlx::query(
        "SELECT c.tx::text AS tx, c.position
           FROM flow_checkpoints c
          WHERE c.name = ANY($1) AND NOT c.parked
            AND (c.retry_at IS NULL OR c.retry_at <= clock_timestamp())
          ORDER BY c.tx, c.position
          LIMIT 1",
    )
    .bind(&names)
    .fetch_optional(&mut *conn)
    .await
    .map_err(FlowError::storage)?;
    let Some(lowest) = lowest else {
        return Ok(false);
    };
    let tx: String = lowest.try_get("tx").map_err(FlowError::storage)?;
    let position: i64 = lowest.try_get("position").map_err(FlowError::storage)?;
    let after = LogPosition {
        tx: log::parse_xid(&tx)?,
        position,
    };
    Ok(matches!(
        log::peek(&mut conn, after, None).await?,
        log::Probe::Deliver
    ))
}

/// Shared between clones of a [`PgFlowStore`].
#[derive(Debug, Default)]
pub(crate) struct Shared {
    /// Subscriptions this store has begun: what `wait_for_log` watches.
    subs: std::sync::Mutex<std::collections::BTreeSet<String>>,
    listen: Arc<Listen>,
}

impl PgFlowStore {
    fn remember(&self, name: &str) {
        let mut subs = self
            .shared
            .subs
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !subs.contains(name) {
            subs.insert(name.to_owned());
        }
    }

    fn known(&self) -> Vec<String> {
        self.shared
            .subs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .cloned()
            .collect()
    }
}

/// One `LISTEN flow_log` connection per store (not per wait), fanning out through a watch
/// counter. The task holds only a `Weak` to the state and ends within a second of the last store
/// clone being dropped.
#[derive(Debug)]
struct Listen {
    wake: tokio::sync::watch::Sender<u64>,
    started: std::sync::atomic::AtomicBool,
}

impl Default for Listen {
    fn default() -> Self {
        Self {
            wake: tokio::sync::watch::channel(0).0,
            started: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

impl Listen {
    fn subscribe(self: &Arc<Self>, pool: &PgPool) -> tokio::sync::watch::Receiver<u64> {
        let rx = self.wake.subscribe();
        if !self.started.swap(true, std::sync::atomic::Ordering::AcqRel) {
            tokio::spawn(listen_task(Arc::downgrade(self), pool.clone()));
        }
        rx
    }
}

async fn listen_task(state: std::sync::Weak<Listen>, pool: PgPool) {
    'connect: loop {
        if state.strong_count() == 0 {
            return;
        }
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                warn!(error = %e, "LISTEN connection failed; polling only, retrying");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if let Err(e) = listener.listen(NOTIFY_CHANNEL).await {
            warn!(error = %e, "LISTEN failed; polling only, retrying");
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        loop {
            match tokio::time::timeout(Duration::from_secs(1), listener.recv()).await {
                Ok(Ok(_)) => {
                    let Some(state) = state.upgrade() else {
                        return;
                    };
                    state.wake.send_modify(|n| *n = n.wrapping_add(1));
                }
                Ok(Err(e)) => {
                    warn!(error = %e, "LISTEN connection lost; reconnecting");
                    continue 'connect;
                }
                Err(_) => {
                    if state.strong_count() == 0 {
                        return;
                    }
                }
            }
        }
    }
}

/// Fenced failure record: locks the checkpoint row (`FOR UPDATE`, waiting for a consumer that
/// holds it, but at most 2 s), returns [`FailureOutcome::Stale`] if the stored checkpoint is no
/// longer `at` or if the lock wait expired (the holder decides what happens next; the worker
/// retries the subscription), and otherwise computes `attempts + 1`, the park decision and
/// `retry_at` under that lock, stores the error and parks (stamping `parked_at`) when needed.
/// Only ordinary subscriptions may create missing rows. Registered projections
/// use the same nonblocking lock and definition checks as their batch claims.
pub(crate) async fn record_failure(
    store: &PgFlowStore,
    name: &str,
    at: LogPosition,
    failure: SubscriptionFailure<'_>,
    projection: Option<(&ProjectionRouting, i32)>,
) -> Result<FailureOutcome, FlowError> {
    let mut tx = store.pool.begin().await.map_err(FlowError::storage)?;
    // Use set_config because SET cannot bind parameters.
    sqlx::query("SELECT set_config('lock_timeout', $1, true)")
        .bind(format!("{}ms", FAILURE_LOCK_WAIT.as_millis()))
        .execute(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
    let (key, row) = if let Some((routing, id)) = projection {
        if !(0..routing.count).contains(&id) {
            return Ok(FailureOutcome::Stale);
        }
        let partition = (routing.count > 1).then_some(Partition {
            count: routing.count,
            generation: routing.generation,
            id,
        });
        let Some(row) = checkpoint_row(&mut tx, name, None, partition, true).await? else {
            return Ok(FailureOutcome::Stale);
        };
        match decode_checkpoint(&row, Some(routing), partition.is_some()) {
            Ok(c) if !c.from_future && c.position == at => (c.key, row),
            Ok(_) | Err(FlowError::Invalid(_)) => return Ok(FailureOutcome::Stale),
            Err(error) => return Err(error),
        }
    } else {
        sqlx::query(
            "INSERT INTO flow_checkpoints (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
        )
        .bind(name)
        .execute(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        let row = match sqlx::query(
            "SELECT tx::text AS tx, position, attempts
               FROM flow_checkpoints WHERE name = $1 AND projection_name IS NULL
                 AND partition_count IS NULL FOR UPDATE",
        )
        .bind(name)
        .fetch_one(&mut *tx)
        .await
        {
            Ok(row) => row,
            Err(sqlx::Error::RowNotFound) => return Ok(FailureOutcome::Stale),
            // Another session holds the row (a consumer mid-batch, or a statement that outlived its
            // handler): the failure is not recorded now, and the worker retries the subscription.
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some(LOCK_NOT_AVAILABLE) => {
                warn!(
                    subscription = name,
                    "checkpoint row is locked; failure not recorded now"
                );
                let _ = tx.rollback().await;
                return Ok(FailureOutcome::Stale);
            }
            Err(e) => return Err(FlowError::storage(e)),
        };
        let stored = LogPosition {
            tx: log::parse_xid(&row.try_get::<String, _>("tx").map_err(FlowError::storage)?)?,
            position: row.try_get("position").map_err(FlowError::storage)?,
        };
        if stored != at {
            return Ok(FailureOutcome::Stale);
        }
        (name.to_owned(), row)
    };
    let before: i32 = row.try_get("attempts").map_err(FlowError::storage)?;
    let attempts = u32::try_from(before).unwrap_or(0).saturating_add(1);
    let parked = failure.park_now || failure.policy.exhausted(attempts);
    let retry_at = if failure.park_now {
        failure.now
    } else {
        failure.policy.retry_at(failure.now, attempts)
    };
    sqlx::query(
        "UPDATE flow_checkpoints
            SET attempts = $2, last_error = $3, retry_at = $4, parked = $5,
                parked_at = CASE WHEN $5 THEN coalesce(parked_at, clock_timestamp()) END
          WHERE name = $1",
    )
    .bind(&key)
    .bind(i32::try_from(attempts).unwrap_or(i32::MAX))
    .bind(failure.error)
    .bind(retry_at)
    .bind(parked)
    .execute(&mut *tx)
    .await
    .map_err(FlowError::storage)?;
    tx.commit().await.map_err(FlowError::storage)?;
    Ok(FailureOutcome::recorded(attempts, parked, retry_at))
}

/// The query behind `latest_position`: the newest event of one aggregate by `sequence`, served
/// by the `UNIQUE (aggregate_type, aggregate_id, sequence)` index, and the capture check
/// `flow_check_capture_of` raises `FLW04` when a captured events table holds a
/// later event of the aggregate than `flow_log` does (its capture trigger is disabled or gone), or
/// when no table is captured, so a missing copy is never reported as "no events". Always one
/// row; `tx` and `position` are `NULL` when the aggregate has no events.
pub(crate) const LATEST_POSITION_SQL: &str =
    "SELECT h.tx::text AS tx, h.position, flow_check_capture_of($1, $2, h.sequence) AS checked
       FROM (SELECT 1) AS one
       LEFT JOIN LATERAL (SELECT l.tx, l.position, l.sequence
                            FROM flow_log l
                           WHERE l.aggregate_type = $1 AND l.aggregate_id = $2
                           ORDER BY l.sequence DESC
                           LIMIT 1) AS h ON true";

/// The query behind `write_position`: the newest `flow_log` event of one write (`$3`, the
/// `flow.write_id` metadata value), walking the aggregate's events newest first on the same index.
/// Check the entire write even if some of its events reached the log.
pub(crate) const WRITE_POSITION_SQL: &str = "SELECT h.tx::text AS tx, h.position,
            flow_check_write_receipt($1, $2, $3) AS checked
       FROM (SELECT 1) AS one
       LEFT JOIN LATERAL (SELECT l.tx, l.position
                            FROM flow_log l
                           WHERE l.aggregate_type = $1 AND l.aggregate_id = $2
                             AND l.metadata ->> 'flow.write_id' = $3
                           ORDER BY l.sequence DESC
                           LIMIT 1) AS h ON true";

/// Runs one of the two lookups; `FLW04` (capture missed the events) becomes
/// [`FlowError::Invalid`] with the database's message.
async fn lookup(
    store: &PgFlowStore,
    sql: &str,
    aggregate_type: &str,
    aggregate_id: &str,
    write_id: Option<uuid::Uuid>,
) -> Result<Option<LogPosition>, FlowError> {
    let mut query = sqlx::query(sql).bind(aggregate_type).bind(aggregate_id);
    if let Some(write_id) = write_id {
        query = query.bind(write_id.to_string());
    }
    let row = match query.fetch_one(&store.pool).await {
        Ok(row) => row,
        Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("FLW04") => {
            return Err(FlowError::Invalid(db.message().to_owned()));
        }
        Err(e) => return Err(FlowError::storage(e)),
    };
    let tx: Option<String> = row.try_get("tx").map_err(FlowError::storage)?;
    let position: Option<i64> = row.try_get("position").map_err(FlowError::storage)?;
    match (tx, position) {
        (Some(tx), Some(position)) => Ok(Some(LogPosition::new(log::parse_xid(&tx)?, position))),
        _ => Ok(None),
    }
}

/// Runs [`LATEST_POSITION_SQL`] on the pool, outside any transaction.
pub(crate) async fn latest_position(
    store: &PgFlowStore,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<Option<LogPosition>, FlowError> {
    lookup(
        store,
        LATEST_POSITION_SQL,
        aggregate_type,
        aggregate_id,
        None,
    )
    .await
}

/// Runs [`WRITE_POSITION_SQL`] on the pool, outside any transaction.
pub(crate) async fn write_position(
    store: &PgFlowStore,
    aggregate_type: &str,
    aggregate_id: &str,
    write_id: uuid::Uuid,
) -> Result<Option<LogPosition>, FlowError> {
    lookup(
        store,
        WRITE_POSITION_SQL,
        aggregate_type,
        aggregate_id,
        Some(write_id),
    )
    .await
}

// Resolve a source in one snapshot. Check the full sorted list of child IDs
// even if a uniqueness constraint was dropped. Sort xid8 before casting.
// The least covered parked child decides which targets are blocked.
pub(crate) const COVERAGE: &str = "
SELECT c.tx, c.position, c.parked, c.attempts, c.last_error, c.retry_at,
       NULL::xid8 AS parked_tx, NULL::bigint AS parked_pos
  FROM flow_checkpoints c WHERE c.name=$1
   AND (c.partition_count IS NULL OR (c.partition_count=1 AND c.projection_revision IS NOT NULL))
UNION ALL
SELECT covered_tx, covered_pos, parked, attempts, last_error, retry_at,
       CASE WHEN parked THEN tx END, CASE WHEN parked THEN position END
  FROM (
    SELECT first_value(p.tx) OVER coverage AS covered_tx,
           first_value(p.position) OVER coverage AS covered_pos,
           array_agg(p.partition_id) OVER (
               ORDER BY p.partition_id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           ) AS ids, c.partition_count,
           p.tx, p.position, p.parked, p.attempts, p.last_error, p.retry_at
      FROM flow_checkpoints c JOIN flow_checkpoints p
        ON p.projection_name=c.name AND p.projection_generation=c.generation
     WHERE c.name=$1 AND c.partition_count>1 AND c.partitions_ready AND c.projection_revision IS NOT NULL
    WINDOW coverage AS (ORDER BY p.tx,p.position)
     ORDER BY p.parked DESC, p.tx, p.position, p.partition_id LIMIT 1
  ) parts WHERE flow_complete_partitions(ids,partition_count)";

pub(crate) async fn info(
    store: &PgFlowStore,
    name: &str,
) -> Result<Option<SubscriptionInfo>, FlowError> {
    let sql = format!(
        "SELECT tx::text, position, parked, attempts, last_error, retry_at,
                       parked_tx::text, parked_pos FROM ({COVERAGE}) progress"
    );
    let row = sqlx::query(&sql)
        .bind(name)
        .fetch_optional(&store.pool)
        .await
        .map_err(FlowError::storage)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let tx: String = row.try_get("tx").map_err(FlowError::storage)?;
    let attempts: i32 = row.try_get("attempts").map_err(FlowError::storage)?;
    let position = LogPosition::new(
        log::parse_xid(&tx)?,
        row.try_get("position").map_err(FlowError::storage)?,
    );
    let parked_tx: Option<String> = row.try_get("parked_tx").map_err(FlowError::storage)?;
    let parked_position = match parked_tx {
        Some(tx) => Some(LogPosition::new(
            log::parse_xid(&tx)?,
            row.try_get("parked_pos").map_err(FlowError::storage)?,
        )),
        None => None,
    };
    Ok(Some(
        SubscriptionInfo::new(name, position)
            .with_parked_position(parked_position)
            .with_parked(row.try_get("parked").map_err(FlowError::storage)?)
            .with_attempts(u32::try_from(attempts).unwrap_or(0))
            .with_last_error(row.try_get("last_error").map_err(FlowError::storage)?)
            .with_retry_at(row.try_get("retry_at").map_err(FlowError::storage)?),
    ))
}

/// Unparks, resets the failure counter and clears `retry_at` (`last_error` is kept for
/// diagnosis). `NotFound` for an unknown subscription.
pub(crate) async fn resume(store: &PgFlowStore, name: &str) -> Result<(), FlowError> {
    let done = sqlx::query(
        "UPDATE flow_checkpoints
            SET parked = false, parked_at = NULL, attempts = 0, retry_at = NULL
          WHERE name = $1 AND projection_name IS NULL AND coalesce(partition_count,1)=1",
    )
    .bind(name)
    .execute(&store.pool)
    .await
    .map_err(FlowError::storage)?;
    if done.rows_affected() == 0 {
        return Err(FlowError::NotFound(format!("subscription `{name}`")));
    }
    Ok(())
}

pub(crate) async fn resume_in_transaction(
    conn: &mut sqlx::PgConnection,
    name: &str,
) -> Result<bool, FlowError> {
    let result = sqlx::query("UPDATE flow_checkpoints SET parked = false, parked_at = NULL, attempts = 0, retry_at = NULL WHERE name = $1 AND parked AND projection_name IS NULL AND coalesce(partition_count,1)=1")
        .bind(name).execute(conn).await.map_err(FlowError::storage)?;
    Ok(result.rows_affected() == 1)
}
