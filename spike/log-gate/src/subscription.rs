//! Checkpointed subscription loop.
//!
//! Each batch is ONE transaction:
//!
//! 1. `SELECT tx, position FROM flow_checkpoints WHERE name = $1 FOR UPDATE`
//!    serializes consumers of the same subscription. A second consumer blocks
//!    here; when the first commits, READ COMMITTED re-reads the locked row and
//!    the second continues from the advanced checkpoint (a stale consumer is
//!    fenced, never replays).
//! 2. Read the batch (gap-safe, see [`crate::reader`]).
//! 3. Check per-aggregate order ([`crate::guard`]): deliver the prefix before
//!    the first violation; park (return [`FlowError::Parked`], checkpoint
//!    untouched) when the violation is the first row.
//! 4. Run the handler on the same transaction (its sink writes commit or roll
//!    back with the checkpoint: exactly-once into a transactional sink).
//! 5. Advance the checkpoint, commit.
//!
//! Wake-ups come from `LISTEN flow_log` with a poll fallback.

use std::future::Future;
use std::time::Duration;

use sqlx::postgres::PgListener;
use sqlx::{PgConnection, PgPool};
use tokio::sync::watch;

use crate::guard::check_batch;
use crate::reader::{Cursor, LogEvent, parse_xid, peek, read_batch};
use crate::{FlowError, NOTIFY_CHANNEL};

/// Boxed handler error.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Consumes batches inside the subscription's transaction.
pub trait Handler: Send {
    /// Handles `batch` (non-empty, in delivery order). Writes made through
    /// `conn` commit atomically with the checkpoint.
    fn handle(
        &mut self,
        conn: &mut PgConnection,
        batch: &[LogEvent],
    ) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// How consumers of the same subscription are serialized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fencing {
    /// `SELECT ... FOR UPDATE` on the checkpoint row (the design).
    ForUpdate,
    /// No lock: plain `SELECT`. Broken on purpose; only for the negative
    /// control test that shows why the lock is needed.
    Unfenced,
}

/// Subscription tuning.
#[derive(Debug, Clone, Copy)]
pub struct SubscriptionConfig {
    /// Max rows per batch / transaction.
    pub batch_size: i64,
    /// Poll interval when no notification arrives.
    pub poll_interval: Duration,
    /// Consumer serialization.
    pub fencing: Fencing,
    /// Run the per-aggregate ordering guard.
    pub ordering_guard: bool,
}

impl Default for SubscriptionConfig {
    fn default() -> Self {
        Self {
            batch_size: 500,
            poll_interval: Duration::from_millis(500),
            fencing: Fencing::ForUpdate,
            ordering_guard: true,
        }
    }
}

/// Result of [`Subscription::run_once`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchOutcome {
    /// A batch was handled and the checkpoint advanced to `cursor`.
    Delivered {
        /// Rows in the batch.
        events: usize,
        /// New checkpoint.
        cursor: Cursor,
    },
    /// Nothing readable (lock-free peek found nothing).
    Idle,
    /// The peek saw rows but the locked read found none: a competing consumer
    /// took them first. Retry immediately.
    Contended,
}

/// Counters from [`Subscription::run`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunStats {
    /// Batches committed.
    pub batches: u64,
    /// Events delivered.
    pub events: u64,
    /// Wake-ups caused by a notification.
    pub notify_wakeups: u64,
    /// Wake-ups caused by the poll timer.
    pub poll_wakeups: u64,
    /// [`BatchOutcome::Contended`] results.
    pub empty_locked_batches: u64,
}

/// A named, checkpointed subscription to `flow_log`.
#[derive(Debug, Clone)]
pub struct Subscription {
    pool: PgPool,
    name: String,
    config: SubscriptionConfig,
}

const SELECT_CHECKPOINT: &str =
    "SELECT tx::text AS tx, position FROM flow_checkpoints WHERE name = $1";
const SELECT_CHECKPOINT_FOR_UPDATE: &str =
    "SELECT tx::text AS tx, position FROM flow_checkpoints WHERE name = $1 FOR UPDATE";
const UPDATE_CHECKPOINT: &str = "UPDATE flow_checkpoints
    SET tx = $2::text::xid8, position = $3, updated_at = clock_timestamp()
  WHERE name = $1";

impl Subscription {
    /// Creates the checkpoint row if missing (starting at the beginning of the
    /// log).
    pub async fn new(
        pool: PgPool,
        name: impl Into<String>,
        config: SubscriptionConfig,
    ) -> Result<Self, FlowError> {
        let name = name.into();
        sqlx::query(
            "INSERT INTO flow_checkpoints (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
        )
        .bind(&name)
        .execute(&pool)
        .await?;
        Ok(Self { pool, name, config })
    }

    /// Subscription name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Current committed checkpoint.
    pub async fn checkpoint(&self) -> Result<Cursor, FlowError> {
        let mut conn = self.pool.acquire().await?;
        load_checkpoint(&mut conn, SELECT_CHECKPOINT, &self.name).await
    }

    /// Delivers at most one batch.
    pub async fn run_once<H: Handler>(&self, handler: &mut H) -> Result<BatchOutcome, FlowError> {
        // Lock-free peek first: an idle poll must not take a row lock, which
        // would assign an xid (burning xids and holding back everyone's xmin).
        {
            let mut conn = self.pool.acquire().await?;
            let seen = load_checkpoint(&mut conn, SELECT_CHECKPOINT, &self.name).await?;
            if !peek(&mut conn, seen).await? {
                return Ok(BatchOutcome::Idle);
            }
        }

        let mut tx = self.pool.begin().await?;
        let select = match self.config.fencing {
            Fencing::ForUpdate => SELECT_CHECKPOINT_FOR_UPDATE,
            Fencing::Unfenced => SELECT_CHECKPOINT,
        };
        let from = load_checkpoint(&mut tx, select, &self.name).await?;
        let mut batch = read_batch(&mut tx, from, self.config.batch_size).await?;
        if batch.is_empty() {
            tx.rollback().await?;
            return Ok(BatchOutcome::Contended);
        }
        if self.config.ordering_guard
            && let Err((index, violation)) = check_batch(&batch)
        {
            if index == 0 {
                tx.rollback().await?;
                return Err(FlowError::Parked {
                    subscription: self.name.clone(),
                    violation,
                });
            }
            // Deliver the safe prefix; the next call parks on the offender,
            // with the checkpoint just before it.
            batch.truncate(index);
        }
        let Some(last) = batch.last().map(LogEvent::cursor) else {
            tx.rollback().await?;
            return Ok(BatchOutcome::Contended);
        };
        if let Err(e) = handler.handle(&mut tx, &batch).await {
            tx.rollback().await?;
            return Err(FlowError::Handler(e));
        }
        sqlx::query(UPDATE_CHECKPOINT)
            .bind(&self.name)
            .bind(last.tx.to_string())
            .bind(last.position)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(BatchOutcome::Delivered {
            events: batch.len(),
            cursor: last,
        })
    }

    /// Runs until `shutdown` becomes `true` (or its sender is dropped), or an
    /// error (including [`FlowError::Parked`]) stops it.
    pub async fn run<H: Handler>(
        &self,
        handler: &mut H,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<RunStats, FlowError> {
        let mut listener = PgListener::connect_with(&self.pool).await?;
        listener.listen(NOTIFY_CHANNEL).await?;
        let mut stats = RunStats::default();
        loop {
            if *shutdown.borrow() {
                return Ok(stats);
            }
            // Drop notifications that arrived before this read: the read below
            // covers them. Ones arriving later stay queued and wake us at once.
            while listener.next_buffered().is_some() {}
            match self.run_once(handler).await? {
                BatchOutcome::Delivered { events, .. } => {
                    stats.batches += 1;
                    stats.events += events as u64;
                    continue;
                }
                BatchOutcome::Contended => {
                    stats.empty_locked_batches += 1;
                    continue;
                }
                BatchOutcome::Idle => {}
            }
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() {
                        return Ok(stats);
                    }
                }
                n = listener.recv() => {
                    n?;
                    stats.notify_wakeups += 1;
                }
                () = tokio::time::sleep(self.config.poll_interval) => {
                    stats.poll_wakeups += 1;
                }
            }
        }
    }
}

async fn load_checkpoint(
    conn: &mut PgConnection,
    sql: &str,
    name: &str,
) -> Result<Cursor, FlowError> {
    let (tx, position): (String, i64) = sqlx::query_as(sql).bind(name).fetch_one(conn).await?;
    Ok(Cursor {
        tx: parse_xid(&tx)?,
        position,
    })
}
