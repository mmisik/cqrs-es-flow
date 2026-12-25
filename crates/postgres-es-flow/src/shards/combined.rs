use super::{Router, ShardSent, ShardToken, invalid, valid};
use crate::log;
use cqrs_es_flow::{FlowError, LogEvent, LogPosition};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use std::{collections::BTreeMap, time::Duration};
use tokio::time::{sleep, timeout};

mod erasure;
mod query;
pub use query::CombinedRow;

/// Install once on the destination primary before opening a combined view.
pub const COMBINED_DDL: &str = "
CREATE TABLE flow_imports (
    projection text NOT NULL, shard text NOT NULL, identity jsonb NOT NULL,
    tx xid8 NOT NULL DEFAULT '0', position bigint NOT NULL DEFAULT 0,
    consumer uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    revision bigint NOT NULL DEFAULT 0,
    rebuilding boolean NOT NULL DEFAULT false,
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
///
/// The importer fixes the row key to the source, aggregate type and ID.
/// A handler cannot redirect writes to a shared "last arrival" row.
///
/// ```compile_fail,E0053
/// use cqrs_es_flow::{FlowError, LogEvent};
/// use postgres_es_flow::shards::CombinedView;
/// use serde_json::Value;
///
/// struct LastArrival;
/// impl CombinedView for LastArrival {
///     const NAME: &'static str = "last_arrival";
///     fn apply(_: Option<Value>, event: &LogEvent)
///         -> Result<Option<(String, Value)>, FlowError>
///     {
///         Ok(Some(("global".into(), Value::String(event.event_type.clone()))))
///     }
/// }
/// ```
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
    /// Require every nested prerequisite. An empty group adds no constraint.
    All(Vec<Target<'a>>),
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
    /// Erasure or recovery has made the stored contribution unsafe to serve.
    #[error("combined projection needs replay for {0}")]
    Replay(String),
    /// The serving endpoint is not a physical standby of this destination.
    #[error("unexpected combined read endpoint")]
    Endpoint,
    /// Overall deadline elapsed.
    #[error("combined projection deadline elapsed")]
    Timeout,
}

struct Progress {
    cursor: LogPosition,
    parked: bool,
    revision: i64,
    rebuilding: bool,
    consumer: Uuid,
}

/// A destination projection over the immutable sources of one router.
/// Drive each source independently. Use ask_replica for verified
/// reads from a physical standby of this destination. No total ordering or distributed snapshot is implied.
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
        Self::register(router, pool, None).await
    }

    /// After isolating and reconciling a restored primary, replace just its
    /// previous history. Requires the exact retired generation and unchanged
    /// database name and ownership. Supply the last independently recorded
    /// erasure revision of the retired source. Drain old processes first.
    pub async fn recover(
        router: &'a Router<T>,
        pool: PgPool,
        shard: &str,
        retired: Uuid,
        expected_revision: i64,
    ) -> Result<Self, CombinedError> {
        if !router.histories.contains_key(shard) || router.histories[shard] == retired {
            return Err(invalid().into());
        }
        Self::register(router, pool, Some((shard, retired, expected_revision))).await
    }

    async fn register(
        router: &'a Router<T>,
        pool: PgPool,
        recovery: Option<(&str, Uuid, i64)>,
    ) -> Result<Self, CombinedError> {
        if !valid(V::NAME) {
            return Err(invalid().into());
        }
        let mut revisions = BTreeMap::new();
        for (name, store) in &router.stores {
            let revision: i64 =
                sqlx::query_scalar("SELECT revision FROM flow_erasure_revision WHERE singleton")
                    .fetch_one(store.pool())
                    .await?;
            revisions.insert(name, revision);
        }
        let mut tx = pool.begin().await?;
        let mut identities = BTreeMap::new();
        for (name, shard) in &router.map.shards {
            let identity = serde_json::json!([
                shard.system,
                shard.database,
                router.map.entries(name),
                router.histories[name]
            ]);
            let revision = revisions[name];
            if let Some((_, retired, expected)) = recovery.filter(|(target, _, _)| *target == name)
            {
                if revision != expected {
                    return Err(invalid().into());
                }
                sqlx::query(
                    "UPDATE flow_imports SET identity=$3,tx='0',position=0,revision=$5,rebuilding=true
                     WHERE projection=$1 AND shard=$2 AND identity->>3=$4 AND revision <= $5
                     AND identity->1=($3::jsonb)->1 AND identity->2=($3::jsonb)->2 RETURNING consumer",
                )
                .bind(V::NAME)
                .bind(name)
                .bind(&identity)
                .bind(retired.to_string())
                .bind(revision)
                .fetch_one(&mut *tx)
                .await?;
                erasure::clear(&mut tx, V::NAME, name).await?;
            }
            sqlx::query(
                "INSERT INTO flow_imports(projection,shard,identity,revision) VALUES ($1,$2,$3,$4)
                         ON CONFLICT DO NOTHING",
            )
            .bind(V::NAME)
            .bind(name)
            .bind(&identity)
            .bind(revision)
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
        let view = Self {
            router,
            pool,
            identities,
            view: std::marker::PhantomData,
        };
        for name in view.identities.keys() {
            view.register_consumer(name).await?;
        }
        Ok(view)
    }

    fn identity(&self, shard: &str) -> Result<&Value, FlowError> {
        self.identities.get(shard).ok_or_else(invalid)
    }

    async fn progress(&self, shard: &str) -> Result<Progress, CombinedError> {
        let mut conn = self.pool.acquire().await?;
        self.progress_on(&mut conn, V::NAME, shard).await
    }

    async fn progress_on(
        &self,
        conn: &mut sqlx::PgConnection,
        projection: &str,
        shard: &str,
    ) -> Result<Progress, CombinedError> {
        let (tx, pos, parked, revision, rebuilding, consumer): (
            String,
            i64,
            bool,
            i64,
            bool,
            Uuid,
        ) = sqlx::query_as(
            "SELECT tx::text,position,parked,revision,rebuilding,consumer FROM flow_imports
             WHERE projection=$1 AND shard=$2 AND identity=$3",
        )
        .bind(projection)
        .bind(shard)
        .bind(self.identity(shard)?)
        .fetch_one(conn)
        .await?;
        Ok(Progress {
            cursor: LogPosition::new(log::parse_xid(&tx)?, pos),
            parked,
            revision,
            rebuilding,
            consumer,
        })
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
    /// Returns zero when idle or superseded. A revision change clears the
    /// contribution and resets its cursor before returning Replay. Retry
    /// to rebuild. A failed fold leaves the current batch uncommitted.
    pub async fn import(&self, shard: &str, limit: usize) -> Result<usize, CombinedError> {
        if !(1..=10000).contains(&limit) {
            return Err(invalid().into());
        }
        let Progress {
            cursor: after,
            parked,
            revision,
            rebuilding,
            consumer,
        } = self.progress(shard).await?;
        let mut source = self.source_snapshot(shard).await?;
        let active = self.revision(shard, &mut source).await?;
        if active != revision {
            source.rollback().await?;
            if active < revision {
                return Err(invalid().into());
            }
            self.invalidate(shard, revision, active, consumer).await?;
            return Err(CombinedError::Replay(shard.into()));
        }
        // Retry acknowledgements even if a crash followed the destination commit.
        self.acknowledge(shard, consumer, revision, &mut source)
            .await?;
        if parked {
            source.commit().await?;
            return Err(CombinedError::Parked(shard.into()));
        }
        let shared: bool =
            sqlx::query_scalar("SELECT to_regclass('public.flow_transfer_progress') IS NOT NULL")
                .fetch_one(&mut *source)
                .await?;
        let batch = log::read_batch(&mut source, after, limit, None, shared.then_some("")).await?;
        let end = batch.events.last().map_or(after, |event| event.position);
        let caught_up = rebuilding
            && !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM flow_log WHERE (tx,position)>($1::text::xid8,$2))",
            )
            .bind(end.tx.to_string())
            .bind(end.position)
            .fetch_one(&mut *source)
            .await?;
        source.commit().await?;
        let Some(last) = batch.events.last() else {
            if let Some(reason) = batch.violation {
                return Err(FlowError::OrderingViolation(reason).into());
            }
            if caught_up {
                sqlx::query(
                    "UPDATE flow_imports SET rebuilding=false WHERE projection=$1 AND shard=$2
                   AND identity=$3 AND revision=$4 AND rebuilding AND NOT parked",
                )
                .bind(V::NAME)
                .bind(shard)
                .bind(self.identity(shard)?)
                .bind(revision)
                .execute(&self.pool)
                .await?;
            }
            return Ok(0);
        };
        let mut tx = self.pool.begin().await?;
        // Compare and advance first. This acquires the per-input lock and
        // remains invisible until the entire fold commits.
        let claimed = sqlx::query(
            "UPDATE flow_imports SET tx=$6::text::xid8,position=$7,rebuilding=rebuilding AND NOT $9
             WHERE projection=$1 AND shard=$2 AND identity=$3 AND NOT parked
               AND revision=$8 AND (tx,position)=($4::text::xid8,$5)",
        )
        .bind(V::NAME)
        .bind(shard)
        .bind(self.identity(shard)?)
        .bind(after.tx.to_string())
        .bind(after.position)
        .bind(last.position.tx.to_string())
        .bind(last.position.position)
        .bind(revision)
        .bind(caught_up)
        .execute(&mut *tx)
        .await?;
        if claimed.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(0);
        }
        for event in batch.events.iter().filter(|event| !event.erased) {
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
    /// This proves cursor coverage only. Use load for erasure-safe reads.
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
            let required = self.resolve(targets).await?;
            loop {
                let mut ready = true;
                for ((shard, _), target) in &required {
                    let Progress {
                        cursor,
                        parked,
                        rebuilding,
                        ..
                    } = self.progress(shard).await?;
                    if rebuilding || cursor < *target {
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
