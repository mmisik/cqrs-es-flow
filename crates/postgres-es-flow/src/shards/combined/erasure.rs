use super::{Combined, CombinedError, CombinedView, Uuid, Value, invalid};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

impl<T, V: CombinedView> Combined<'_, T, V> {
    pub(super) async fn source_snapshot(
        &self,
        shard: &str,
    ) -> Result<Transaction<'static, Postgres>, CombinedError> {
        let pool = self.router.stores.get(shard).ok_or_else(invalid)?.pool();
        let mut tx = crate::reads::begin_snapshot(pool, false).await?;
        let owners: Vec<(String, i64)> =
            sqlx::query_as("SELECT owner,generation FROM public.flow_owners")
                .fetch_all(&mut *tx)
                .await?;
        if owners
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>()
            != self.router.map.entries(shard)
        {
            return Err(invalid().into());
        }
        Ok(tx)
    }

    pub(super) async fn revision(
        &self,
        shard: &str,
        conn: &mut PgConnection,
    ) -> Result<i64, CombinedError> {
        Ok(sqlx::query_scalar(
            "SELECT revision FROM flow_erasure_revision WHERE singleton
            AND NOT pg_is_in_recovery() AND NOT flow_restore_pending()
            AND (SELECT generation FROM flow_read_generations ORDER BY ordinal DESC LIMIT 1)=$1",
        )
        .bind(self.router.histories[shard])
        .fetch_one(conn)
        .await?)
    }

    pub(super) async fn register_consumer(&self, shard: &str) -> Result<(), CombinedError> {
        let super::Progress {
            revision, consumer, ..
        } = self.progress(shard).await?;
        let mut tx = self.source_snapshot(shard).await?;
        if self.revision(shard, &mut tx).await? < revision {
            return Err(invalid().into());
        }
        // Reopening an older destination backup must reopen any outstanding debt.
        sqlx::query(
            "INSERT INTO flow_erasure_consumers(consumer,projection,history,acknowledged)
          VALUES ($1,$2,$3,$4) ON CONFLICT(consumer) DO UPDATE SET
          history=excluded.history,acknowledged=excluded.acknowledged
          WHERE flow_erasure_consumers.projection=excluded.projection RETURNING consumer",
        )
        .bind(consumer)
        .bind(V::NAME)
        .bind(self.router.histories[shard])
        .bind(revision)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(super) async fn acknowledge(
        &self,
        shard: &str,
        consumer: Uuid,
        revision: i64,
        conn: &mut PgConnection,
    ) -> Result<(), CombinedError> {
        let previous: i64 = sqlx::query_scalar(
            "SELECT acknowledged FROM flow_erasure_consumers
            WHERE consumer=$1 AND projection=$2 AND history=$3",
        )
        .bind(consumer)
        .bind(V::NAME)
        .bind(self.router.histories[shard])
        .fetch_one(&mut *conn)
        .await?;
        if previous < revision {
            sqlx::query("UPDATE flow_erasure_consumers SET acknowledged=$2 WHERE consumer=$1 AND acknowledged<$2")
                .bind(consumer).bind(revision).execute(conn).await?;
        }
        Ok(())
    }

    pub(super) async fn invalidate(
        &self,
        shard: &str,
        old: i64,
        new: i64,
        consumer: Uuid,
    ) -> Result<(), CombinedError> {
        if reset(
            &self.pool,
            V::NAME,
            shard,
            self.identity(shard)?,
            consumer,
            old,
            new,
        )
        .await?
        {
            let mut source = self.source_snapshot(shard).await?;
            self.acknowledge(shard, consumer, new, &mut source).await?;
            source.commit().await?;
        }
        Ok(())
    }

    /// Record independently after each source erasure and before retiring a primary.
    pub async fn erasure_revision(&self, shard: &str) -> Result<i64, CombinedError> {
        let mut tx = self.source_snapshot(shard).await?;
        let revision = self.revision(shard, &mut tx).await?;
        tx.commit().await?;
        Ok(revision)
    }

    /// Check every registered destination for this source, including offline ones.
    /// Completion covers removal of old contributions, independent of replay lag.
    pub async fn pending_erasure(&self, shard: &str) -> Result<Vec<Uuid>, CombinedError> {
        let mut tx = self.source_snapshot(shard).await?;
        let revision = self.revision(shard, &mut tx).await?;
        let pending = sqlx::query_scalar(
            "SELECT consumer FROM flow_erasure_consumers
            WHERE history<>$1 OR acknowledged<>$2 ORDER BY consumer",
        )
        .bind(self.router.histories[shard])
        .bind(revision)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(pending)
    }

    /// Fetch one stream contribution and validate it against the live source
    /// after reading the destination. Fails closed during outage or replay.
    pub async fn load(
        &self,
        shard: &str,
        aggregate_type: &str,
        id: &str,
    ) -> Result<Option<Value>, CombinedError> {
        let (revision, rebuilding, state): (i64, bool, Option<Value>) = sqlx::query_as(
            "SELECT i.revision,i.rebuilding,r.state FROM flow_imports i
             LEFT JOIN flow_import_rows r ON r.projection=i.projection AND r.shard=i.shard
                AND r.aggregate_type=$4 AND r.aggregate_id=$5
             WHERE i.projection=$1 AND i.shard=$2 AND i.identity=$3",
        )
        .bind(V::NAME)
        .bind(shard)
        .bind(self.identity(shard)?)
        .bind(aggregate_type)
        .bind(id)
        .fetch_one(&self.pool)
        .await?;
        let mut tx = self.source_snapshot(shard).await?;
        if rebuilding || self.revision(shard, &mut tx).await? != revision {
            return Err(CombinedError::Replay(shard.into()));
        }
        tx.commit().await?;
        Ok(state)
    }
}

pub(super) async fn clear(
    conn: &mut PgConnection,
    projection: &str,
    shard: &str,
) -> Result<(), CombinedError> {
    sqlx::query("DELETE FROM flow_import_rows WHERE projection=$1 AND shard=$2")
        .bind(projection)
        .bind(shard)
        .execute(conn)
        .await?;
    Ok(())
}

async fn reset(
    pool: &PgPool,
    projection: &str,
    shard: &str,
    identity: &Value,
    consumer: Uuid,
    old: i64,
    new: i64,
) -> Result<bool, CombinedError> {
    let mut tx = pool.begin().await?;
    // A late reset must never purge rows replayed at a newer revision.
    let changed = sqlx::query(
        "UPDATE flow_imports SET tx='0',position=0,revision=$5,rebuilding=true
            WHERE projection=$1 AND shard=$2 AND identity=$3 AND revision=$4 AND revision<$5 AND consumer=$6",
    )
    .bind(projection)
    .bind(shard)
    .bind(identity)
    .bind(old)
    .bind(new)
    .bind(consumer)
    .execute(&mut *tx)
    .await?;
    if changed.rows_affected() == 1 {
        clear(&mut tx, projection, shard).await?;
        tx.commit().await?;
        return Ok(true);
    }
    tx.rollback().await?;
    Ok(false)
}

#[cfg(test)]
#[sqlx::test(migrations = false)]
async fn late_and_duplicate_resets_preserve_recreated_rows(
    pool: PgPool,
) -> Result<(), CombinedError> {
    sqlx::raw_sql(super::COMBINED_DDL).execute(&pool).await?;
    let identity = serde_json::json!(["source"]);
    let consumer: Uuid = sqlx::query_scalar(
        "INSERT INTO flow_imports(projection,shard,identity) VALUES ('orders','A',$1) RETURNING consumer",
    )
    .bind(&identity)
    .fetch_one(&pool)
    .await?;
    let deliver = |old, new| reset(&pool, "orders", "A", &identity, consumer, old, new);
    assert!(deliver(0, 2).await?);
    sqlx::query("INSERT INTO flow_import_rows VALUES ('orders','A','Order','42','1')")
        .execute(&pool)
        .await?;
    for (old, new) in [(0, 1), (0, 2), (1, 2), (2, 1), (2, 2)] {
        assert!(!deliver(old, new).await?);
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT state::bigint FROM flow_import_rows")
            .fetch_one(&pool)
            .await?,
        1
    );
    Ok(())
}
