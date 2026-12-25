//! Explicit projection reads on one primary and an optional physical standby.
//! Pools must be pinned to a single trusted history. Fence the router before
//! failover, restore or projection replacement. Never carry old tokens across
//! that boundary. Physical identity alone cannot detect divergent timelines.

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
    /// Endpoint role or physical database identity changed.
    #[error("unexpected PostgreSQL endpoint")]
    Endpoint,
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

type Identity = (i64, String, i64);

async fn identity(conn: &mut PgConnection) -> Result<(bool, i64, String, i64), sqlx::Error> {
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
}

type Snapshot = Transaction<'static, Postgres>;

impl PgReadRouter {
    /// Primary-only by default.
    pub fn new(primary: PgPool) -> Self {
        Self {
            primary,
            replica: None,
            retired: CancellationToken::new(),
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
        self.run(query, Some(target), None, budget).await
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
        self.run(query, Some(target), Some(fallback), budget).await
    }

    async fn run<Q: PgRead>(
        &self,
        query: Q,
        target: Option<ConsistencyToken>,
        route: Option<Fallback>,
        budget: Duration,
    ) -> Result<Q::Output, ReadError> {
        if budget.is_zero() {
            return Err(ReadError::Timeout);
        }
        let start = tokio::time::Instant::now();
        let request = async {
            let sources = query.sources();
            if target.is_some() && sources.is_empty() {
                return Err(ReadError::NoSources);
            }
            let primary = || self.snapshot(false, &sources, target);
            let mut tx = match route {
                None => primary().await?,
                Some(Fallback::Never) => self.snapshot(true, &sources, target).await?,
                Some(Fallback::PrimaryAfter(wait)) => {
                    match timeout(wait, self.snapshot(true, &sources, target)).await {
                        Ok(Ok(tx)) => tx,
                        Ok(Err(ReadError::Endpoint)) => return Err(ReadError::Endpoint),
                        _ => {
                            metrics::counter!("flow_read_fallback_total").increment(1);
                            primary().await?
                        }
                    }
                }
            };
            if start.elapsed() >= budget {
                return Err(ReadError::Timeout);
            }
            let output = query.read(&mut tx).await.map_err(ReadError::Handler)?;
            tx.commit().await?;
            if start.elapsed() >= budget {
                return Err(ReadError::Timeout);
            }
            Ok(output)
        };
        tokio::select! {
            biased;
            () = self.retired.cancelled() => Err(ReadError::Retired),
            () = sleep(budget) => Err(ReadError::Timeout),
            result = request => result,
        }
    }

    async fn snapshot(
        &self,
        standby: bool,
        sources: &Sources,
        target: Option<ConsistencyToken>,
    ) -> Result<Snapshot, ReadError> {
        let pool = if standby {
            &self.replica.as_ref().ok_or(ReadError::NoReplica)?.0
        } else {
            &self.primary
        };
        loop {
            let mut tx = pool.begin().await?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                .execute(&mut *tx)
                .await?;
            if let Some((_, expected)) = &self.replica {
                let (recovery, system, name, oid) = identity(&mut tx).await?;
                if recovery != standby || (system, name, oid) != *expected {
                    return Err(ReadError::Endpoint);
                }
            } else if sqlx::query_scalar::<_, bool>("SELECT pg_is_in_recovery()")
                .fetch_one(&mut *tx)
                .await?
            {
                return Err(ReadError::Endpoint);
            }
            let Some(token) = target else {
                return Ok(tx);
            };
            let position = token.position();
            let sql = format!(
                "SELECT EXISTS(SELECT FROM ({COVERAGE}) progress
                   WHERE (tx,position)>=($2::text::xid8,$3))
                 AND EXISTS(SELECT FROM flow_log WHERE tx=$2::text::xid8 AND position=$3)"
            );
            let mut ready = true;
            for name in sources.iter() {
                ready = sqlx::query_scalar(&sql)
                    .bind(name)
                    .bind(position.tx.to_string())
                    .bind(position.position)
                    .fetch_one(&mut *tx)
                    .await?;
                if !ready {
                    break;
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
