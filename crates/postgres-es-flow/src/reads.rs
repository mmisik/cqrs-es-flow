//! Explicit projection reads on one primary and an optional physical standby.
//! Use [PgReadRouter::fenced] for receipts that can survive promotion.
//! The local-token API requires one externally fenced, pinned history.

mod lineage;
pub use lineage::{Issued, LineageToken, advance_generation, current_generation};
pub(crate) use lineage::{check_endpoint, primary_snapshot};

/// Proof required by a fenced read. Both forms share the request deadline.
#[derive(Clone, Copy)]
pub enum Receipt<'a> {
    /// Resolve the send on the selected primary.
    Issued(&'a Issued),
    /// Recheck a transported position and its write identity.
    Token(LineageToken),
}

#[derive(Clone, Copy)]
enum Target<'a> {
    Local(ConsistencyToken),
    Proven(&'a [Receipt<'a>]),
}

use std::time::Duration;

use cqrs_es_flow::{ConsistencyToken, Sources};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use crate::subscription::COVERAGE;

/// A projection query scoped to the verified read-only repeatable-read transaction.
/// Use only the supplied connection, without transaction control, other pools,
/// caches or external effects. Declare every subscription whose outputs you read.
pub trait PgRead: Send {
    /// Fully materialized result.
    type Output: Send;
    /// Required projection subscriptions for a strict read.
    fn sources(&self) -> Sources;
    /// Read all parts of the result from this snapshot.
    fn read(
        self,
        connection: &mut PgConnection,
    ) -> impl Future<Output = Result<Self::Output, sqlx::Error>> + Send;
}

/// What to do when a replica cannot verify a serving snapshot.
#[derive(Clone, Copy, Debug)]
pub enum Fallback {
    /// Never spend primary capacity on this read.
    Never,
    /// Try the primary on unavailability or after this much time.
    /// A detected endpoint identity mismatch fails closed.
    /// The original request deadline still applies.
    PrimaryAfter(Duration),
}

/// A read could not safely complete.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReadError {
    /// No replica has been configured.
    #[error("no replica configured")]
    NoReplica,
    /// Strict reads require at least one declared source.
    #[error("no projection sources")]
    NoSources,
    /// The primary has no complete checkpoint for this physical subscription.
    #[error("missing projection source: {0}")]
    MissingSource(&'static str),
    /// A parked checkpoint on the primary blocks this target.
    #[error("parked projection source: {0}")]
    ParkedSource(&'static str),
    /// Endpoint role or physical database identity changed.
    #[error("unexpected PostgreSQL endpoint")]
    Endpoint,
    /// Unknown history, legacy input, or no matching surviving write.
    #[error("unproven consistency receipt")]
    Unproven,
    /// The caller retired this topology.
    #[error("read router retired")]
    Retired,
    /// One deadline covers checkout, verification, fallback and query execution.
    #[error("read deadline exceeded")]
    Timeout,
    /// A connection, verification or transaction operation failed.
    #[error("read transaction: {0}")]
    Database(#[from] sqlx::Error),
    /// A started handler is never retried.
    #[error("projection query: {0}")]
    Handler(#[source] sqlx::Error),
}

tokio::task_local! {
    static READ_DEADLINE: tokio::time::Instant;
}

/// Refresh the transaction-local timeout before each additional SQL statement
/// in a multi-statement [PgRead]. Call from the handler on its supplied connection.
pub async fn refresh_read_timeout(conn: &mut PgConnection) -> Result<(), sqlx::Error> {
    let deadline = READ_DEADLINE
        .try_with(|deadline| *deadline)
        .map_err(|_| sqlx::Error::Protocol("outside a routed read".into()))?;
    limit_statement(conn, deadline).await
}

// A cancelled Rust future alone leaves PostgreSQL busy until the query ends.
pub(crate) async fn limit_statement(
    tx: &mut PgConnection,
    deadline: tokio::time::Instant,
) -> Result<(), sqlx::Error> {
    let ms = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .as_millis();
    if ms == 0 {
        return Err(sqlx::Error::Io(std::io::ErrorKind::TimedOut.into()));
    }
    sqlx::query(
        "SELECT set_config('statement_timeout',
        least(nullif(extract(epoch from current_setting('statement_timeout')::interval)*1000,0),
              $1::integer)::bigint::text, true)",
    )
    .bind(i32::try_from(ms).unwrap_or(i32::MAX))
    .execute(tx)
    .await?;
    Ok(())
}

pub(crate) fn read_timed_out(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut)
        || error.as_database_error().and_then(|e| e.code()).as_deref() == Some("57014")
}

type Identity = (i64, String, i64);

pub(crate) async fn identity(
    conn: &mut PgConnection,
) -> Result<(bool, i64, String, i64), sqlx::Error> {
    sqlx::query_as(
        "SELECT pg_is_in_recovery(), system_identifier, current_database()::text, d.oid::bigint
         FROM pg_control_system(), pg_database d WHERE d.datname=current_database()",
    )
    .fetch_one(conn)
    .await
}

/// A projection-only router. Keep command handling, token resolution and
/// workers on their existing primary store. Use bounded pools and a separate
/// SELECT-only role for the replica.
#[derive(Clone)]
pub struct PgReadRouter {
    primary: PgPool,
    replica: Option<(PgPool, Identity)>,
    retired: CancellationToken,
    fence: Option<lineage::Fence>,
}

type Snapshot = Transaction<'static, Postgres>;

impl PgReadRouter {
    /// Primary-only by default.
    pub fn new(primary: PgPool) -> Self {
        Self {
            primary,
            replica: None,
            retired: CancellationToken::new(),
            fence: None,
        }
    }

    /// Pin the expected physical database identity from the primary.
    /// Both roles need EXECUTE on pg_control_system(). The standby is
    /// checked in each serving transaction so startup tolerates an outage.
    pub async fn with_replica(mut self, pool: PgPool) -> Result<Self, ReadError> {
        let mut conn = self.primary.acquire().await?;
        let (recovery, system, name, oid) = identity(&mut conn).await?;
        if recovery {
            return Err(ReadError::Endpoint);
        }
        self.replica = Some((pool, (system, name, oid)));
        Ok(self)
    }

    /// Permanently stop this router and all clones, including pending reads.
    pub fn retire(&self) {
        self.retired.cancel();
    }

    /// Ordinary primary read.
    pub async fn ask<Q: PgRead>(&self, query: Q, budget: Duration) -> Result<Q::Output, ReadError> {
        self.run(query, None, None, budget).await
    }

    /// Primary read after a token resolved on this primary in the current history.
    pub async fn ask_after<Q: PgRead>(
        &self,
        query: Q,
        target: ConsistencyToken,
        budget: Duration,
    ) -> Result<Q::Output, ReadError> {
        self.run(query, Some(Target::Local(target)), None, budget)
            .await
    }

    /// Explicitly tolerate unbounded staleness on a physical replica.
    pub async fn ask_relaxed<Q: PgRead>(
        &self,
        query: Q,
        fallback: Fallback,
        budget: Duration,
    ) -> Result<Q::Output, ReadError> {
        self.run(query, None, Some(fallback), budget).await
    }

    /// Opt in to a verified replica snapshot. Resolve the token on the primary
    /// first. Only tokens from this live, externally fenced history are eligible.
    pub async fn ask_replica_after<Q: PgRead>(
        &self,
        query: Q,
        target: ConsistencyToken,
        fallback: Fallback,
        budget: Duration,
    ) -> Result<Q::Output, ReadError> {
        self.run(query, Some(Target::Local(target)), Some(fallback), budget)
            .await
    }

    /// Verify a receipt on the primary and in the serving snapshot.
    /// None selects the primary. Some selects the configured replica policy.
    pub async fn ask_receipt<Q: PgRead>(
        &self,
        query: Q,
        receipt: Receipt<'_>,
        route: Option<Fallback>,
        budget: Duration,
    ) -> Result<Q::Output, ReadError> {
        self.ask_receipts(query, &[receipt], route, budget).await
    }

    /// Resolve a nonempty set of receipts from one fenced history together.
    /// Verify every event proof in the serving snapshot and require all physical
    /// sources to cover the greatest position. Empty writes add no position.
    pub async fn ask_receipts<Q: PgRead>(
        &self,
        query: Q,
        receipts: &[Receipt<'_>],
        route: Option<Fallback>,
        budget: Duration,
    ) -> Result<Q::Output, ReadError> {
        self.run(query, Some(Target::Proven(receipts)), route, budget)
            .await
    }

    async fn run<Q: PgRead>(
        &self,
        query: Q,
        target: Option<Target<'_>>,
        route: Option<Fallback>,
        budget: Duration,
    ) -> Result<Q::Output, ReadError> {
        if budget.is_zero() {
            return Err(ReadError::Timeout);
        }
        let start = tokio::time::Instant::now();
        let deadline = start.checked_add(budget).ok_or(ReadError::Timeout)?;
        let request = async {
            let sources = query.sources();
            if target.is_some() && sources.is_empty() {
                return Err(ReadError::NoSources);
            }
            self.authorize().await?;
            let mut proofs = Vec::new();
            let target = match target {
                None => None,
                Some(Target::Local(token)) if self.fence.is_none() => Some(token),
                Some(Target::Local(_) | Target::Proven([])) => return Err(ReadError::Unproven),
                Some(Target::Proven(receipts)) => {
                    let generation = self.fence.as_ref().ok_or(ReadError::Unproven)?.generation;
                    let mut tx = primary_snapshot(&self.primary, generation).await?;
                    for &receipt in receipts {
                        limit_statement(&mut tx, deadline).await?;
                        match receipt {
                            Receipt::Issued(sent) => proofs.extend(sent.resolve_on(&mut tx).await?),
                            Receipt::Token(token) => {
                                token.verify(&mut tx).await?;
                                proofs.push(token);
                            }
                        }
                    }
                    tx.commit().await?;
                    proofs.iter().copied().map(LineageToken::local).max()
                }
            };
            let primary = || self.snapshot(false, &sources, target, &proofs, deadline);
            let mut tx = match route {
                None => primary().await?,
                Some(Fallback::Never) => {
                    self.snapshot(true, &sources, target, &proofs, deadline)
                        .await?
                }
                Some(Fallback::PrimaryAfter(wait)) => {
                    // A successful replica snapshot also serves the handler.
                    // Keep the SQL cap tied to the request, not the fallback delay.
                    match timeout(
                        wait,
                        self.snapshot(true, &sources, target, &proofs, deadline),
                    )
                    .await
                    {
                        Ok(Ok(tx)) => tx,
                        Ok(Err(error @ (ReadError::Endpoint | ReadError::Retired))) => {
                            return Err(error);
                        }
                        _ => {
                            metrics::counter!("flow_read_fallback_total").increment(1);
                            primary().await?
                        }
                    }
                }
            };
            self.authorize().await?;
            limit_statement(&mut tx, deadline).await?;
            let output = READ_DEADLINE
                .scope(deadline, query.read(&mut tx))
                .await
                .map_err(ReadError::Handler)?;
            tx.commit().await?;
            self.authorize().await?;
            if start.elapsed() >= budget {
                return Err(ReadError::Timeout);
            }
            Ok(output)
        };
        tokio::select! {
            biased;
            () = self.retired.cancelled() => Err(ReadError::Retired),
            () = sleep(budget) => Err(ReadError::Timeout),
            result = request => match result {
                Err(ReadError::Database(e) | ReadError::Handler(e)) if read_timed_out(&e) => Err(ReadError::Timeout),
                Err(ReadError::Endpoint) if self.fence.is_some() => {
                    self.retire();
                    Err(ReadError::Endpoint)
                }
                other => other,
            },
        }
    }

    async fn snapshot(
        &self,
        standby: bool,
        sources: &Sources,
        target: Option<ConsistencyToken>,
        proofs: &[LineageToken],
        deadline: tokio::time::Instant,
    ) -> Result<Snapshot, ReadError> {
        let pool = if standby {
            &self.replica.as_ref().ok_or(ReadError::NoReplica)?.0
        } else {
            &self.primary
        };
        'poll: loop {
            let mut tx = begin_snapshot(pool, true).await?;
            limit_statement(&mut tx, deadline).await?;
            if let Some((_, expected)) = &self.replica {
                let (recovery, system, name, oid) = identity(&mut tx).await?;
                if recovery != standby || (system, name, oid) != *expected {
                    return Err(ReadError::Endpoint);
                }
            }
            if let Some(fence) = &self.fence {
                self.authorize().await?;
                lineage::check_endpoint(&mut tx, fence.generation, standby).await?;
            } else if sqlx::query_scalar::<_, bool>(
                "SELECT pg_is_in_recovery() <> $1 OR
                    CASE WHEN pg_is_in_recovery() THEN to_regclass('flow_rebase_rows') IS NOT NULL
                         ELSE flow_restore_pending() END",
            )
            .bind(standby)
            .fetch_one(&mut *tx)
            .await?
            {
                return Err(ReadError::Endpoint);
            }
            for proof in proofs {
                limit_statement(&mut tx, deadline).await?;
                match proof.verify(&mut tx).await {
                    Err(ReadError::Unproven) if standby => {
                        tx.rollback().await?;
                        sleep(Duration::from_millis(10)).await;
                        continue 'poll;
                    }
                    result => result?,
                }
            }
            let Some(token) = target else {
                return Ok(tx);
            };
            let position = token.position();
            let sql = format!(
                "SELECT (tx,position)>=($2::text::xid8,$3)
                    AND EXISTS(SELECT FROM flow_log WHERE tx=$2::text::xid8 AND position=$3),
                    parked AND (tx,position)<($2::text::xid8,$3)
                      AND (parked_tx IS NULL OR (parked_tx,parked_pos)<($2::text::xid8,$3))
                 FROM ({COVERAGE}) progress"
            );
            let mut ready = true;
            for name in sources.iter() {
                limit_statement(&mut tx, deadline).await?;
                let progress: Option<(bool, bool)> = sqlx::query_as(&sql)
                    .bind(name)
                    .bind(position.tx.to_string())
                    .bind(position.position)
                    .fetch_optional(&mut *tx)
                    .await?;
                // Standby registration and unpark operations may still be in WAL.
                // On the primary, inspect later sources even if an earlier one lags.
                match progress {
                    None if !standby => return Err(ReadError::MissingSource(name)),
                    Some((_, true)) if !standby => return Err(ReadError::ParkedSource(name)),
                    Some((true, _)) => {}
                    _ if standby => {
                        ready = false;
                        break;
                    }
                    _ => ready = false,
                }
            }
            if ready {
                return Ok(tx);
            }
            tx.rollback().await?;
            sleep(Duration::from_millis(10)).await;
        }
    }
}

// A caller may cancel between sending BEGIN and SQLx recording the
// transaction depth. Finish that handshake even if the receiver disappears.
// Dropping the resulting Transaction then queues the matching rollback.
// Pool acquisition remains cancellable and only checked-out connections
// can have a handshake in flight.
pub(crate) async fn begin_snapshot(
    pool: &PgPool,
    read_only: bool,
) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    let connection = pool.acquire().await?;
    let statement = if read_only {
        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    } else {
        "BEGIN ISOLATION LEVEL REPEATABLE READ"
    };
    tokio::spawn(Transaction::begin(connection, Some(statement.into())))
        .await
        .map_err(|err| sqlx::Error::Protocol(err.to_string()))?
}
