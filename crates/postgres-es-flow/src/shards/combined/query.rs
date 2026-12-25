use super::{Combined, CombinedError, CombinedView, Progress, Target, invalid};
use crate::reads::{identity, limit_statement, read_timed_out};
use cqrs_es_flow::LogPosition;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout_at};

// Each validated source has one log and one import cursor, even when
// different owners on that source have different placement generations.
type Required = BTreeMap<String, LogPosition>;
type Keys<'a> = BTreeSet<(&'static str, &'a str)>;
type Inputs<'a> = BTreeMap<(&'static str, &'a str), Progress>;

impl<'a> Target<'a> {
    /// Require every part, including nested groups.
    pub fn all(parts: impl IntoIterator<Item = Self>) -> Self {
        Self::All(parts.into_iter().collect())
    }
}

/// A row in a combined projection on the queried destination.
pub struct CombinedRow<'a> {
    projection: &'static str,
    shard: &'a str,
    kind: &'a str,
    id: &'a str,
}

impl<'a> CombinedRow<'a> {
    /// Declare the projection dependency and scoped stream key together.
    pub fn of<V: CombinedView>(shard: &'a str, kind: &'a str, id: &'a str) -> Self {
        Self {
            projection: V::NAME,
            shard,
            kind,
            id,
        }
    }
}

impl<T, V: CombinedView> Combined<'_, T, V> {
    pub(super) async fn resolve(&self, targets: &[Target<'_>]) -> Result<Required, CombinedError> {
        let mut required = Required::new();
        let mut pending: Vec<_> = targets.iter().rev().collect();
        while let Some(part) = pending.pop() {
            let token = match part {
                Target::All(parts) => {
                    pending.extend(parts.iter().rev());
                    continue;
                }
                Target::Token(token) => (*token).clone(),
                Target::Sent(sent) => {
                    let Some(token) = self.router.token(sent).await? else {
                        continue;
                    };
                    token
                }
            };
            self.router.validate(&token)?;
            let high = required
                .entry(token.shard().to_owned())
                .or_insert(LogPosition::START);
            *high = (*high).max(token.local().position());
        }
        Ok(required)
    }

    /// Check all targets for every declared projection and materialize the rows
    /// in order from one primary snapshot. Run a pure synchronous handler once
    /// after all live erasure checks. The budget covers database work.
    pub async fn ask<R>(
        &self,
        targets: &[Target<'_>],
        rows: &[CombinedRow<'_>],
        budget: Duration,
        handler: impl FnOnce(Vec<Option<Value>>) -> R,
    ) -> Result<R, CombinedError> {
        self.read(None, targets, rows, budget).await.map(handler)
    }

    /// As in [Self::ask], serving only from a pinned physical standby.
    /// The destination primary verifies identity and current input status.
    /// Never falls back. Retire both pools before promotion or restore.
    pub async fn ask_replica<R>(
        &self,
        standby: &PgPool,
        targets: &[Target<'_>],
        rows: &[CombinedRow<'_>],
        budget: Duration,
        handler: impl FnOnce(Vec<Option<Value>>) -> R,
    ) -> Result<R, CombinedError> {
        self.read(Some(standby), targets, rows, budget)
            .await
            .map(handler)
    }

    async fn read(
        &self,
        standby: Option<&PgPool>,
        targets: &[Target<'_>],
        rows: &[CombinedRow<'_>],
        budget: Duration,
    ) -> Result<Vec<Option<Value>>, CombinedError> {
        if targets.is_empty() || rows.is_empty() {
            return Err(invalid().into());
        }
        if budget.is_zero() {
            return Err(CombinedError::Timeout);
        }
        let deadline = Instant::now().checked_add(budget).ok_or_else(invalid)?;
        let result = timeout_at(deadline, async {
            let required = self.resolve(targets).await?;
            let mut keys = Keys::new();
            for row in rows {
                self.identity(row.shard)?;
                keys.insert((row.projection, row.shard));
                for shard in required.keys() {
                    keys.insert((row.projection, shard.as_str()));
                }
            }
            loop {
                if Instant::now() >= deadline {
                    return Err(CombinedError::Timeout);
                }
                if let Some(values) = self
                    .try_read(standby, &required, &keys, rows, deadline)
                    .await?
                {
                    return Ok(values);
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| CombinedError::Timeout)?;
        match result {
            _ if Instant::now() >= deadline => Err(CombinedError::Timeout),
            Err(CombinedError::Database(e)) if read_timed_out(&e) => Err(CombinedError::Timeout),
            other => other,
        }
    }

    async fn try_read(
        &self,
        standby: Option<&PgPool>,
        required: &Required,
        keys: &Keys<'_>,
        rows: &[CombinedRow<'_>],
        deadline: Instant,
    ) -> Result<Option<Vec<Option<Value>>>, CombinedError> {
        let mut tx = snapshot(&self.pool, deadline).await?;
        let (recovery, system, database, oid) = identity(&mut tx).await?;
        if recovery {
            return Err(CombinedError::Endpoint);
        }
        let primary = self.inputs(&mut tx, keys, deadline).await?;
        if !covered(&primary, required, true)? {
            tx.rollback().await?;
            return Ok(None);
        }
        let serving = if let Some(pool) = standby {
            tx.commit().await?;
            tx = snapshot(pool, deadline).await?;
            if identity(&mut tx).await? != (true, system, database, oid) {
                return Err(CombinedError::Endpoint);
            }
            let replica = self.inputs(&mut tx, keys, deadline).await?;
            if !covered(&replica, required, false)?
                || replica.iter().any(|(key, p)| {
                    p.consumer != primary[key].consumer || p.revision < primary[key].revision
                })
            {
                tx.rollback().await?;
                return Ok(None);
            }
            replica
        } else {
            primary
        };
        let values = read_rows(&mut tx, rows, deadline).await?;
        tx.commit().await?;
        // Release the destination before checking sources. It may share a pool with one.
        let mut revisions = BTreeMap::new();
        for ((_, shard), progress) in serving {
            if !revisions.contains_key(shard) {
                revisions.insert(shard, self.erasure_revision(shard).await?);
            }
            if revisions[shard] != progress.revision {
                return Err(CombinedError::Replay(shard.into()));
            }
        }
        Ok(Some(values))
    }

    async fn inputs<'a>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        keys: &Keys<'a>,
        deadline: Instant,
    ) -> Result<Inputs<'a>, CombinedError> {
        let mut inputs = Inputs::new();
        for &(name, shard) in keys {
            limit_statement(tx, deadline).await?;
            inputs.insert((name, shard), self.progress_on(tx, name, shard).await?);
        }
        Ok(inputs)
    }
}

fn covered(inputs: &Inputs<'_>, required: &Required, primary: bool) -> Result<bool, CombinedError> {
    let mut ready = true;
    for ((_, shard), progress) in inputs {
        if progress.rebuilding
            || required
                .get(*shard)
                .is_some_and(|target| progress.cursor < *target)
        {
            if primary && progress.parked {
                return Err(CombinedError::Parked((*shard).into()));
            }
            ready = false;
        }
    }
    Ok(ready)
}

async fn snapshot(
    pool: &PgPool,
    deadline: Instant,
) -> Result<Transaction<'static, Postgres>, CombinedError> {
    let mut tx = crate::reads::begin_snapshot(pool, true).await?;
    limit_statement(&mut tx, deadline).await?;
    Ok(tx)
}

async fn read_rows(
    tx: &mut sqlx::PgConnection,
    rows: &[CombinedRow<'_>],
    deadline: Instant,
) -> Result<Vec<Option<Value>>, CombinedError> {
    let mut values = Vec::with_capacity(rows.len());
    for row in rows {
        limit_statement(tx, deadline).await?;
        values.push(
            sqlx::query_scalar(
                "SELECT state FROM flow_import_rows
                        WHERE projection=$1 AND shard=$2 AND aggregate_type=$3 AND aggregate_id=$4",
            )
            .bind(row.projection)
            .bind(row.shard)
            .bind(row.kind)
            .bind(row.id)
            .fetch_optional(&mut *tx)
            .await?,
        );
    }
    Ok(values)
}
