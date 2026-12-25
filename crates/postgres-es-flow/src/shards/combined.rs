use super::{Router, ShardSent, ShardToken, invalid, valid};
use crate::log;
use cqrs_es_flow::{FlowError, LogEvent, LogPosition};
use serde_json::Value;
use sqlx::PgPool;
use std::{collections::BTreeMap, time::Duration};
use tokio::time::{sleep, timeout};

/// Install once on the destination primary before opening a combined view.
pub const COMBINED_DDL: &str = "
CREATE TABLE flow_imports (
    projection text NOT NULL, shard text NOT NULL, identity jsonb NOT NULL,
    tx xid8 NOT NULL DEFAULT '0', position bigint NOT NULL DEFAULT 0,
    parked boolean NOT NULL DEFAULT false,
    PRIMARY KEY (projection, shard)
);
CREATE TABLE flow_import_rows (
    projection text NOT NULL, shard text NOT NULL, aggregate_type text NOT NULL,
    aggregate_id text NOT NULL, state jsonb NOT NULL,
    PRIMARY KEY (projection, shard, aggregate_type, aggregate_id),
    FOREIGN KEY (projection, shard) REFERENCES flow_imports
)";

/// Deterministic per-stream fold. No external effects. Each source owns
/// disjoint rows. Use a fresh name when changing the fold or rebuilding.
pub trait CombinedView {
    /// Stable projection name.
    const NAME: &'static str;
    /// Return the replacement state, or None for an absent row.
    fn apply(previous: Option<Value>, event: &LogEvent) -> Result<Option<Value>, FlowError>;
}

/// A prerequisite for a combined read.
pub enum Target<'a> {
    /// A target already resolved on the issuing primary.
    Token(&'a ShardToken),
    /// Resolve within the same budget as polling.
    Sent(&'a ShardSent),
}

/// Failure to import or prove coverage.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CombinedError {
    /// Unknown source, stale manifest, fold error or log failure.
    #[error(transparent)]
    Flow(#[from] FlowError),
    /// Database unavailable or destination schema invalid.
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    /// Source was explicitly parked before reaching the target.
    #[error("parked source {0}")]
    Parked(String),
    /// Overall deadline elapsed.
    #[error("combined projection deadline elapsed")]
    Timeout,
}

/// A destination projection over the immutable sources of one router.
/// Drive each source independently. All destination reads must use the
/// same primary. No total ordering or distributed snapshot is implied.
pub struct Combined<'a, T, V> {
    router: &'a Router<T>,
    pool: PgPool,
    identities: BTreeMap<String, Value>,
    view: std::marker::PhantomData<V>,
}

impl<'a, T, V: CombinedView> Combined<'a, T, V> {
    /// Register each source or resume its existing durable progress. Refuse
    /// to reuse a projection across a different history or owner generation.
    pub async fn open(router: &'a Router<T>, pool: PgPool) -> Result<Self, CombinedError> {
        if !valid(V::NAME) {
            return Err(invalid().into());
        }
        let mut tx = pool.begin().await?;
        let mut identities = BTreeMap::new();
        for (name, shard) in &router.map.shards {
            let identity =
                serde_json::json!([shard.system, shard.database, router.map.entries(name)]);
            sqlx::query(
                "INSERT INTO flow_imports(projection,shard,identity) VALUES ($1,$2,$3)
                         ON CONFLICT DO NOTHING",
            )
            .bind(V::NAME)
            .bind(name)
            .bind(&identity)
            .execute(&mut *tx)
            .await?;
            identities.insert(name.clone(), identity);
        }
        let existing: Vec<(String, Value)> =
            sqlx::query_as("SELECT shard,identity FROM flow_imports WHERE projection=$1")
                .bind(V::NAME)
                .fetch_all(&mut *tx)
                .await?;
        if existing.into_iter().collect::<BTreeMap<_, _>>() != identities {
            return Err(invalid().into());
        }
        tx.commit().await?;
        Ok(Self {
            router,
            pool,
            identities,
            view: std::marker::PhantomData,
        })
    }

    fn identity(&self, shard: &str) -> Result<&Value, FlowError> {
        self.identities.get(shard).ok_or_else(invalid)
    }

    async fn progress(&self, shard: &str) -> Result<(LogPosition, bool), CombinedError> {
        let (tx, pos, parked): (String, i64, bool) = sqlx::query_as(
            "SELECT tx::text,position,parked FROM flow_imports
             WHERE projection=$1 AND shard=$2 AND identity=$3",
        )
        .bind(V::NAME)
        .bind(shard)
        .bind(self.identity(shard)?)
        .fetch_one(&self.pool)
        .await?;
        Ok((LogPosition::new(log::parse_xid(&tx)?, pos), parked))
    }

    /// Pause or resume this input, serialized with destination commits.
    pub async fn set_parked(&self, shard: &str, parked: bool) -> Result<(), CombinedError> {
        sqlx::query(
            "UPDATE flow_imports SET parked=$4 WHERE projection=$1 AND shard=$2
                     AND identity=$3 RETURNING shard",
        )
        .bind(V::NAME)
        .bind(shard)
        .bind(self.identity(shard)?)
        .bind(parked)
        .fetch_one(&self.pool)
        .await?;
        Ok(())
    }

    /// Fetch one safe batch without holding a destination connection.
    /// A competing importer that has already advanced the cursor wins.
    /// Returns zero when idle or superseded. Errors leave the cursor intact.
    pub async fn import(&self, shard: &str, limit: usize) -> Result<usize, CombinedError> {
        if !(1..=10000).contains(&limit) {
            return Err(invalid().into());
        }
        let (after, parked) = self.progress(shard).await?;
        if parked {
            return Err(CombinedError::Parked(shard.into()));
        }
        let store = self.router.stores.get(shard).ok_or_else(invalid)?;
        let batch = {
            let mut conn = store.pool().acquire().await?;
            log::read_batch(&mut conn, after, limit, None, None).await?
        };
        let Some(last) = batch.events.last() else {
            if let Some(reason) = batch.violation {
                return Err(FlowError::OrderingViolation(reason).into());
            }
            return Ok(0);
        };
        let mut tx = self.pool.begin().await?;
        // Compare and advance first. This acquires the per-input lock and
        // remains invisible until the entire fold commits.
        let claimed = sqlx::query(
            "UPDATE flow_imports SET tx=$6::text::xid8,position=$7
             WHERE projection=$1 AND shard=$2 AND identity=$3 AND NOT parked
               AND (tx,position)=($4::text::xid8,$5)",
        )
        .bind(V::NAME)
        .bind(shard)
        .bind(self.identity(shard)?)
        .bind(after.tx.to_string())
        .bind(after.position)
        .bind(last.position.tx.to_string())
        .bind(last.position.position)
        .execute(&mut *tx)
        .await?;
        if claimed.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(0);
        }
        for event in &batch.events {
            let previous: Option<Value> = sqlx::query_scalar(
                "SELECT state FROM flow_import_rows WHERE projection=$1 AND shard=$2
                 AND aggregate_type=$3 AND aggregate_id=$4",
            )
            .bind(V::NAME)
            .bind(shard)
            .bind(&event.aggregate_type)
            .bind(&event.aggregate_id)
            .fetch_optional(&mut *tx)
            .await?;
            let existed = previous.is_some();
            if let Some(state) = V::apply(previous, event)? {
                sqlx::query("INSERT INTO flow_import_rows(projection,shard,aggregate_type,aggregate_id,state)
                             VALUES ($1,$2,$3,$4,$5) ON CONFLICT (projection,shard,aggregate_type,aggregate_id)
                             DO UPDATE SET state=excluded.state")
                    .bind(V::NAME).bind(shard).bind(&event.aggregate_type).bind(&event.aggregate_id)
                    .bind(state).execute(&mut *tx).await?;
            } else if existed {
                sqlx::query(
                    "DELETE FROM flow_import_rows WHERE projection=$1 AND shard=$2
                             AND aggregate_type=$3 AND aggregate_id=$4",
                )
                .bind(V::NAME)
                .bind(shard)
                .bind(&event.aggregate_type)
                .bind(&event.aggregate_id)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(batch.events.len())
    }

    /// Require every requested input under one wall-clock budget. Previously
    /// resolved tokens need only destination progress, even during an outage.
    pub async fn wait(
        &self,
        targets: &[Target<'_>],
        budget: Duration,
    ) -> Result<(), CombinedError> {
        if targets.is_empty() {
            return Err(invalid().into());
        }
        if budget.is_zero() {
            return Err(CombinedError::Timeout);
        }
        timeout(budget, async {
            let mut required = BTreeMap::new();
            for target in targets {
                let token = match target {
                    Target::Token(token) => (*token).clone(),
                    Target::Sent(sent) => {
                        let Some(token) = self.router.token(sent).await? else {
                            continue;
                        };
                        token
                    }
                };
                self.router.validate(&token)?;
                let position = token.local().position();
                let key = (token.shard().to_owned(), token.generation());
                let high = required.entry(key).or_insert(LogPosition::START);
                *high = (*high).max(position);
            }
            loop {
                let mut ready = true;
                for ((shard, _), target) in &required {
                    let (cursor, parked) = self.progress(shard).await?;
                    if cursor < *target {
                        if parked {
                            return Err(CombinedError::Parked(shard.clone()));
                        }
                        ready = false;
                    }
                }
                if ready {
                    return Ok(());
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| CombinedError::Timeout)?
    }
}
