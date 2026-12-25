use crate::PgFlowStore;
use cqrs_es_flow::FlowError;
use cqrs_es_flow::store::SubscriptionInfo;
use sha2::{Digest, Sha256};
use sqlx::PgConnection;

/// Selects a zero-based stream partition, matching SQL `flow_partition_v1`.
/// Frame both UTF-8 fields with big-endian byte lengths, then reduce the
/// first unsigned big-endian SHA-256 word modulo the count (1 through 1024).
pub fn partition_v1(kind: &str, id: &str, count: i32) -> Result<i32, FlowError> {
    if !(1..=1024).contains(&count) {
        return Err(FlowError::Invalid("invalid partition count".into()));
    }
    let mut hash = Sha256::new();
    for field in [kind, id] {
        let size = i32::try_from(field.len())
            .map_err(|_| FlowError::Invalid("oversized routing field".into()))?;
        if field.contains('\0') {
            return Err(FlowError::Invalid("NUL in routing field".into()));
        }
        hash.update(size.to_be_bytes());
        hash.update(field.as_bytes());
    }
    let d = hash.finalize();
    let word = u32::from_be_bytes([d[0], d[1], d[2], d[3]]);
    Ok((word % count as u32) as i32)
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Partition {
    pub(crate) count: i32,
    pub(crate) generation: i64,
    pub(crate) id: i32,
}

// One expression index shared by all subscriptions of a given count.
// Check the keys, expression and predicate rather than trusting a name.
pub(crate) async fn indexed(conn: &mut PgConnection, count: i32) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (
        SELECT FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
        JOIN pg_am am ON am.oid=c.relam
        WHERE i.indrelid='flow_log'::regclass AND c.relname=$1 AND am.amname='btree'
          AND i.indisvalid AND i.indisready AND i.indpred IS NULL AND i.indnkeyatts=3
          AND pg_get_indexdef(c.oid,1,true)=$2
          AND i.indkey[1]=(SELECT attnum FROM pg_attribute WHERE attrelid=i.indrelid AND attname='tx')
          AND i.indkey[2]=(SELECT attnum FROM pg_attribute WHERE attrelid=i.indrelid AND attname='position')
          AND i.indoption[1]=0 AND i.indoption[2]=0)",
    )
    .bind(format!("flow_log_v1_{count}"))
    .bind(format!(
        "flow_partition_v1(aggregate_type, aggregate_id, {count})"
    ))
    .fetch_one(conn)
    .await
}

pub(crate) async fn provision(
    conn: &mut PgConnection,
    name: &str,
    generation: i64,
    count: i32,
) -> Result<(), FlowError> {
    let ready: bool = sqlx::query_scalar(
        "SELECT partitions_ready FROM flow_checkpoints WHERE name=$1 FOR UPDATE",
    )
    .bind(name)
    .fetch_one(&mut *conn)
    .await
    .map_err(FlowError::storage)?;
    if !ready {
        // Serialize first use of a count. CREATE INDEX includes existing rows
        // and holds off concurrent inserts until the index and cursors commit.
        sqlx::query("SELECT pg_advisory_xact_lock(1718382455,$1)")
            .bind(count)
            .execute(&mut *conn)
            .await
            .map_err(FlowError::storage)?;
        if !indexed(conn, count).await.map_err(FlowError::storage)? {
            sqlx::query(&format!(
                "CREATE INDEX flow_log_v1_{count} ON flow_log
                (flow_partition_v1(aggregate_type,aggregate_id,{count}),tx,position)"
            ))
            .execute(&mut *conn)
            .await
            .map_err(FlowError::storage)?;
        }
        sqlx::query("INSERT INTO flow_checkpoints(name,projection_name,projection_generation,partition_id)
            SELECT 'flow.partition.' || gen_random_uuid()::text,$1,$2,n FROM generate_series(0,$3::integer-1) n")
            .bind(name).bind(generation).bind(count).execute(&mut *conn).await.map_err(FlowError::storage)?;
        sqlx::query("UPDATE flow_checkpoints SET partitions_ready=true WHERE name=$1")
            .bind(name)
            .execute(&mut *conn)
            .await
            .map_err(FlowError::storage)?;
    }
    let complete: bool = sqlx::query_scalar(
        "SELECT flow_complete_partitions(array_agg(partition_id ORDER BY partition_id),$3) FROM flow_checkpoints
        WHERE projection_name=$1 AND projection_generation=$2",
    )
    .bind(name)
    .bind(generation)
    .bind(count)
    .fetch_one(&mut *conn)
    .await
    .map_err(FlowError::storage)?;
    if !complete || !indexed(conn, count).await.map_err(FlowError::storage)? {
        return Err(FlowError::Invalid(
            "incomplete projection partitions or index".into(),
        ));
    }
    Ok(())
}

pub(crate) async fn resolve(
    conn: &mut PgConnection,
    name: &str,
    generation: i64,
    id: i32,
) -> Result<String, FlowError> {
    sqlx::query_scalar(
        "SELECT p.name FROM flow_checkpoints p JOIN flow_checkpoints c
            ON c.name=p.projection_name AND c.generation=p.projection_generation
         WHERE p.projection_name=$1 AND p.projection_generation=$2 AND p.partition_id=$3
           AND c.partitions_ready AND p.partition_id<c.partition_count",
    )
    .bind(name)
    .bind(generation)
    .bind(id)
    .fetch_optional(conn)
    .await
    .map_err(FlowError::storage)?
    .ok_or_else(|| FlowError::NotFound(format!("partition {name}/{generation}/{id}")))
}

impl PgFlowStore {
    /// Reads the independent checkpoint and retry state for one active partition.
    pub async fn partition_status(
        &self,
        name: &str,
        generation: i64,
        id: i32,
    ) -> Result<SubscriptionInfo, FlowError> {
        let key = resolve(
            &mut *self.pool.acquire().await.map_err(FlowError::storage)?,
            name,
            generation,
            id,
        )
        .await?;
        let mut info = crate::subscription::info(self, &key)
            .await?
            .ok_or_else(|| FlowError::NotFound(name.into()))?;
        info.name = name.into();
        Ok(info)
    }

    /// Clears parking and backoff only on the chosen generation and partition.
    pub async fn resume_partition(
        &self,
        name: &str,
        generation: i64,
        id: i32,
    ) -> Result<(), FlowError> {
        let mut tx = self.pool.begin().await.map_err(FlowError::storage)?;
        let key = resolve(&mut tx, name, generation, id).await?;
        sqlx::query("UPDATE flow_checkpoints SET parked=false,parked_at=NULL,attempts=0,retry_at=NULL WHERE name=$1")
            .bind(key).execute(&mut *tx).await.map_err(FlowError::storage)?;
        tx.commit().await.map_err(FlowError::storage)
    }
}
