//! Online publication of independent registered projections on one primary.

use crate::subscription::{COVERAGE, validate_routing};
use crate::{PgFlowStore, PgViewHandler, install, log, restore};
use cqrs_es::Aggregate;
use cqrs_es_flow::query::ProjectedView;
use cqrs_es_flow::{FlowError, LogPosition};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

/// A read-only repeatable-read transaction pinned to one published generation.
/// Drop it promptly so the snapshot does not hold back the readable log.
pub struct ProjectionSnapshot {
    tx: Transaction<'static, Postgres>,
    table: String,
    generation: i64,
    epoch: i64,
    revision: i64,
}

impl ProjectionSnapshot {
    /// Publication sequence, increasing even on rollback.
    pub fn epoch(&self) -> i64 {
        self.epoch
    }

    /// The physical projection generation that supplies every row.
    pub fn generation(&self) -> i64 {
        self.generation
    }

    /// Application revision for decoding this generation's payload.
    pub fn revision(&self) -> i64 {
        self.revision
    }

    /// Read a row's version and JSON payload in this snapshot.
    pub async fn load(&mut self, id: &str) -> Result<Option<(i64, serde_json::Value)>, FlowError> {
        sqlx::query_as(&format!(
            "SELECT version, payload::jsonb FROM {} WHERE view_id=$1",
            self.table
        ))
        .bind(id)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(FlowError::storage)
    }
}

async fn coverage(conn: &mut PgConnection, name: &str) -> Result<(LogPosition, bool), FlowError> {
    let (tx, pos, parked): (String, i64, bool) = sqlx::query_as(&format!(
        "SELECT tx::text, position, parked FROM ({COVERAGE}) progress"
    ))
    .bind(name)
    .fetch_optional(conn)
    .await
    .map_err(FlowError::storage)?
    .ok_or_else(|| FlowError::Invalid("incomplete projection checkpoints".into()))?;
    Ok((LogPosition::new(log::parse_xid(&tx)?, pos), parked))
}

impl PgFlowStore {
    /// Select the active generation and check its coverage in the serving snapshot.
    /// Returns None when behind the requested local position. Retry with a fresh
    /// snapshot within the caller's deadline. Unknown routes and damaged progress fail.
    pub async fn projection_snapshot(
        &self,
        logical: &str,
        through: LogPosition,
    ) -> Result<Option<ProjectionSnapshot>, FlowError> {
        let mut tx = self.pool.begin().await.map_err(FlowError::storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(FlowError::storage)?;
        if restore::restore_pending(&mut tx).await? {
            return Err(FlowError::Invalid(restore::RESTORE_PENDING.into()));
        }
        let (name, table, generation, epoch, revision): (String, String, i64, i64, i64) =
            sqlx::query_as(
                "SELECT c.name,c.view_table,c.generation,g.active_epoch,c.projection_revision
             FROM flow_projection_generations g JOIN flow_checkpoints c
               ON (c.name,c.generation)=(g.subscription,g.generation)
             WHERE g.logical_name=$1 AND g.active_epoch IS NOT NULL",
            )
            .bind(logical)
            .fetch_optional(&mut *tx)
            .await
            .map_err(FlowError::storage)?
            .ok_or_else(|| FlowError::NotFound(logical.into()))?;
        install::parse_table_name(&table)?;
        if coverage(&mut tx, &name).await?.0 < through {
            return Ok(None);
        }
        Ok(Some(ProjectionSnapshot {
            tx,
            table,
            generation,
            epoch,
            revision,
        }))
    }
}

impl<A: Aggregate, V: ProjectedView<A>> PgViewHandler<A, V> {
    /// Publish this registered subscription under a stable logical read name.
    /// Use epoch zero for first publication. Both generations must cover
    /// `through` and the candidate must cover every visible old partition.
    /// A rollback is another publication with the current epoch.
    pub async fn publish_generation(
        &self,
        pool: &PgPool,
        logical: &str,
        expected_epoch: i64,
        through: LogPosition,
    ) -> Result<i64, FlowError> {
        let route = self
            .routing
            .as_ref()
            .ok_or_else(|| FlowError::Invalid("unregistered projection".into()))?;
        let name = V::SUBSCRIPTION;
        if logical.trim().is_empty() {
            return Err(FlowError::Invalid("empty logical projection name".into()));
        }
        let mut tx = pool.begin().await.map_err(FlowError::storage)?;
        // Serialize first publication as well as switches, even when no route exists.
        sqlx::query("SELECT pg_advisory_xact_lock(1718382456,hashtext($1))")
            .bind(logical)
            .execute(&mut *tx)
            .await
            .map_err(FlowError::storage)?;
        let current: Option<(String, i64)> = sqlx::query_as(
            "SELECT subscription,active_epoch FROM flow_projection_generations
             WHERE logical_name=$1 AND active_epoch IS NOT NULL FOR UPDATE",
        )
        .bind(logical)
        .fetch_optional(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        if current.as_ref().map_or(0, |(_, e)| *e) != expected_epoch {
            return Err(FlowError::Invalid(
                "stale projection publication epoch".into(),
            ));
        }
        let epoch = expected_epoch
            .checked_add(1)
            .ok_or_else(|| FlowError::Invalid("projection epoch exhausted".into()))?;
        let old = current.as_ref().map(|(s, _)| s.as_str());
        // Freeze both sets of cursors until publication commits. Event appends
        // remain live. A minimum alone could regress a faster old partition.
        sqlx::query(
            "SELECT name FROM flow_checkpoints WHERE name IN ($1,$2)
                OR projection_name IN ($1,$2) ORDER BY name FOR UPDATE",
        )
        .bind(name)
        .bind(old)
        .fetch_all(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        if restore::restore_pending(&mut tx).await? {
            return Err(FlowError::Invalid(restore::RESTORE_PENDING.into()));
        }
        let row = sqlx::query(
            "SELECT partition_count,routing_version,generation,source_type,
                 view_table,projection_revision,event_types FROM flow_checkpoints WHERE name=$1",
        )
        .bind(name)
        .fetch_one(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        validate_routing(&row, route)?;
        let (candidate, parked) = coverage(&mut tx, name).await?;
        if parked || candidate < through {
            return Err(FlowError::Invalid(
                "candidate is parked or behind cutover".into(),
            ));
        }
        if let Some(old) = old {
            check_previous(&mut tx, old, &route.source, through, candidate).await?;
            sqlx::query(
                "UPDATE flow_projection_generations SET active_epoch=NULL WHERE subscription=$1",
            )
            .bind(old)
            .execute(&mut *tx)
            .await
            .map_err(FlowError::storage)?;
        }
        let published = sqlx::query("INSERT INTO flow_projection_generations
                (logical_name,generation,subscription,active_epoch) VALUES ($1,$2,$3,$4)
                ON CONFLICT (logical_name,generation) DO UPDATE SET active_epoch=excluded.active_epoch
                WHERE flow_projection_generations.subscription=excluded.subscription")
            .bind(logical).bind(route.generation).bind(name).bind(epoch)
            .execute(&mut *tx).await.map_err(FlowError::storage)?;
        if published.rows_affected() != 1 {
            return Err(FlowError::Invalid(
                "projection generation already assigned".into(),
            ));
        }
        tx.commit().await.map_err(FlowError::storage)?;
        Ok(epoch)
    }
}

async fn check_previous(
    conn: &mut PgConnection,
    old: &str,
    source: &str,
    through: LogPosition,
    candidate: LogPosition,
) -> Result<(), FlowError> {
    if coverage(conn, old).await?.0 < through {
        return Err(FlowError::Invalid(
            "serving generation behind cutover".into(),
        ));
    }
    let safe: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM flow_checkpoints WHERE name=$1 AND source_type=$2)
         AND NOT EXISTS(SELECT FROM flow_checkpoints WHERE (name=$1 OR projection_name=$1)
             AND (tx,position)>($3::text::xid8,$4))",
    )
    .bind(old)
    .bind(source)
    .bind(candidate.tx.to_string())
    .bind(candidate.position)
    .fetch_one(conn)
    .await
    .map_err(FlowError::storage)?;
    if !safe {
        return Err(FlowError::Invalid(
            "source mismatch or candidate behind serving rows".into(),
        ));
    }
    Ok(())
}
