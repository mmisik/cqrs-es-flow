use super::{Owner, Routed, Router, invalid, valid};
use crate::reads::{Issued, LineageToken, ReadError, primary_snapshot};
use cqrs_es::{Aggregate, AggregateError};
use cqrs_es_flow::{ConsistencyToken, Executed, FlowError, Handle, Sent};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use std::{fmt, str::FromStr};
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Origin {
    shard: String,
    system: i64,
    database: String,
    owner: Owner,
    generation: i64,
}

impl Origin {
    // No-op and duplicate sends may never hit the event ownership trigger.
    // Read the live owner in the same snapshot as the receipt proof.
    async fn snapshot(
        &self,
        pool: &PgPool,
        history: Uuid,
    ) -> Result<Transaction<'static, Postgres>, ReadError> {
        let mut tx = primary_snapshot(pool, history).await?;
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM public.flow_owners, pg_control_system()
             WHERE owner=$1 AND generation=$2 AND system_identifier=$3
               AND current_database()=$4 AND current_schema()='public')",
        )
        .bind(self.owner.key())
        .bind(self.generation)
        .bind(self.system)
        .bind(&self.database)
        .fetch_one(&mut *tx)
        .await?;
        if !active {
            return Err(ReadError::Retired);
        }
        Ok(tx)
    }

    async fn capture(
        &self,
        pool: &PgPool,
        history: Uuid,
        sent: Sent,
        command_id: Uuid,
    ) -> Result<Issued, ReadError> {
        let mut tx = self.snapshot(pool, history).await?;
        // A log head alone cannot prove capture of the whole write. A retry
        // has a new attempt UUID, so find its original events by command ID.
        let (key, id) = match sent.executed {
            Executed::Applied => ("flow.write_id", sent.write_id.ok_or(ReadError::Unproven)?),
            Executed::Duplicate => ("flow.command_id", command_id),
            _ => return Err(ReadError::Unproven),
        };
        let missing: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM public.events e
             WHERE e.aggregate_type=$1 AND e.aggregate_id=$2 AND e.metadata->>($3::text)=$4
               AND NOT EXISTS(SELECT FROM public.flow_log l
                   WHERE (l.aggregate_type,l.aggregate_id,l.sequence)=
                         (e.aggregate_type,e.aggregate_id,e.sequence)
                     AND l.metadata->>'flow.write_id'=e.metadata->>'flow.write_id'
                     AND NOT l.erased))",
        )
        .bind(sent.aggregate_type)
        .bind(&sent.aggregate_id)
        .bind(key)
        .bind(id.to_string())
        .fetch_one(&mut *tx)
        .await?;
        if missing {
            return Err(ReadError::Unproven);
        }
        let issued = Issued::capture_on(&mut tx, history, sent).await?;
        tx.commit().await?;
        Ok(issued)
    }
}

/// A command result tied to its issuing application before any lookup.
#[derive(Clone, Debug)]
pub struct ShardSent {
    origin: Origin,
    sent: Issued,
}

impl ShardSent {
    /// Original execution outcome, stream and write ID.
    pub fn local(&self) -> &Sent {
        self.sent.local()
    }

    /// Issuing primary's stable name.
    pub fn shard(&self) -> &str {
        &self.origin.shard
    }

    /// Placement unit captured before command execution.
    pub fn owner(&self) -> &Owner {
        &self.origin.owner
    }

    /// Ownership generation at send time.
    pub fn generation(&self) -> i64 {
        self.origin.generation
    }

    /// Issuing database history, independent of the ownership generation.
    pub fn history(&self) -> Uuid {
        self.sent.generation
    }
}

impl<T> Routed<'_, T> {
    // Routed exposes the local application and ID for direct use. Recheck
    // them together before a handle can issue a receipt under this owner.
    fn checked_origin(&self, kind: &str) -> Result<Origin, FlowError> {
        let origin = Origin {
            shard: self.source.name.clone(),
            system: self.source.system,
            database: self.source.database.clone(),
            owner: self.placement.owner.clone(),
            generation: self.placement.generation,
        };
        let id = self.id.rsplit('/').next().ok_or_else(invalid)?;
        let route = match &origin.owner {
            Owner::Group(group) => {
                self.router
                    .group(self.router.map.revision, group, origin.generation, id)
            }
            Owner::Bucket(_) => {
                self.router
                    .independent(self.router.map.revision, kind, origin.generation, id)
            }
        }?;
        if route.id != self.id
            || route.source != self.source
            || !std::ptr::eq(route.app, self.app)
            || !std::ptr::eq(route.placement, self.placement)
        {
            return Err(invalid());
        }
        Ok(origin)
    }

    /// Begin local maintenance with a shared lock on the expected ownership
    /// generation through commit. Use this transaction and the exact routed ID
    /// for all application row changes, snapshot cleanup and erasure.
    pub async fn maintenance(
        &self,
        kind: &str,
    ) -> Result<Transaction<'static, Postgres>, FlowError> {
        let origin = self.checked_origin(kind)?;
        let store = self.router.stores.get(&origin.shard).ok_or_else(invalid)?;
        let mut tx = store.pool().begin().await.map_err(super::storage)?;
        crate::reads::check_endpoint(&mut tx, self.router.histories[&origin.shard], false)
            .await
            .map_err(super::storage)?;
        sqlx::query("SELECT public.flow_lock_owner($1,$2)")
            .bind(kind)
            .bind(&self.id)
            .execute(&mut *tx)
            .await
            .map_err(super::storage)?;
        Ok(tx)
    }

    /// Send through the selected application's local handle. Keep the same
    /// command ID on retries. The handle must use this application's pool.
    pub async fn send<A: Aggregate + 'static>(
        &self,
        handle: impl FnOnce(&T) -> Handle<A>,
        command: A::Command,
        command_id: Uuid,
    ) -> Result<ShardSent, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        let origin = self
            .checked_origin(A::TYPE)
            .map_err(|e| AggregateError::UnexpectedError(Box::new(e)))?;
        let error = || AggregateError::UnexpectedError(Box::new(invalid()));
        let history = *self.router.histories.get(&origin.shard).ok_or_else(error)?;
        let pool = self
            .router
            .stores
            .get(&origin.shard)
            .ok_or_else(error)?
            .pool();
        let failure = |e: ReadError| AggregateError::UnexpectedError(Box::new(e));
        origin
            .snapshot(pool, history)
            .await
            .map_err(failure)?
            .commit()
            .await
            .map_err(ReadError::from)
            .map_err(failure)?;
        let local = handle(self.app)
            .send_to_with_id(&self.id, command, command_id)
            .await?;
        let sent = origin
            .capture(pool, history, local, command_id)
            .await
            .map_err(failure)?;
        Ok(ShardSent { origin, sent })
    }
}

/// A versioned, source-specific target. Deliberately has no global ordering.
/// Transport only trusted tokens. The encoding is not authenticated.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardToken {
    origin: Origin,
    local: LineageToken,
}

impl ShardToken {
    /// Compare only within this source and generation.
    pub fn local(&self) -> ConsistencyToken {
        self.local.local()
    }

    /// Issuing shard.
    pub fn shard(&self) -> &str {
        &self.origin.shard
    }

    /// Ownership generation at send time.
    pub fn generation(&self) -> i64 {
        self.origin.generation
    }
}

impl fmt::Display for ShardToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let body = serde_json::to_string(&(&self.origin, self.local)).map_err(|_| fmt::Error)?;
        write!(f, "s2:{body}")
    }
}

impl FromStr for ShardToken {
    type Err = FlowError;

    fn from_str(text: &str) -> Result<Self, FlowError> {
        if text.len() > 2048 {
            return Err(invalid());
        }
        let (origin, local): (Origin, LineageToken) =
            serde_json::from_str(text.strip_prefix("s2:").ok_or_else(invalid)?)
                .map_err(|_| invalid())?;
        if !valid(&origin.shard)
            || !super::valid_database(&origin.database)
            || origin.system == 0
            || matches!(&origin.owner, Owner::Group(name) if !valid(name))
            || origin.generation <= 0
        {
            return Err(invalid());
        }
        let token = Self { origin, local };
        if token.to_string() != text {
            return Err(invalid());
        }
        Ok(token)
    }
}

impl Serialize for ShardToken {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ShardToken {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl<T> Router<T> {
    fn validate_origin(&self, origin: &Origin) -> Result<(), FlowError> {
        let shard = self.map.shards.get(&origin.shard).ok_or_else(invalid)?;
        let route = self.map.routes.get(&origin.owner).ok_or_else(invalid)?;
        if route.shard != origin.shard || route.generation != origin.generation {
            return Err(FlowError::Invalid("stale ownership generation".into()));
        }
        if shard.system != origin.system || shard.database != origin.database {
            return Err(invalid());
        }
        Ok(())
    }

    /// Validate a transported target against this fixed deployment.
    pub fn validate(&self, token: &ShardToken) -> Result<(), FlowError> {
        if self.histories.get(token.shard()) != Some(&token.local.generation) {
            return Err(invalid());
        }
        self.validate_origin(&token.origin)
    }

    /// Resolve on the issuing primary only. Preserve local duplicate and
    /// zero-event semantics. An unavailable source returns an error.
    pub async fn token(&self, receipt: &ShardSent) -> Result<Option<ShardToken>, FlowError> {
        self.validate_origin(&receipt.origin)?;
        let store = self.stores.get(receipt.shard()).ok_or_else(invalid)?;
        let generation = *self.histories.get(receipt.shard()).ok_or_else(invalid)?;
        if receipt.sent.generation != generation {
            return Err(invalid());
        }
        let mut tx = receipt
            .origin
            .snapshot(store.pool(), generation)
            .await
            .map_err(super::storage)?;
        let local = receipt
            .sent
            .resolve_on(&mut tx)
            .await
            .map_err(super::storage)?;
        tx.commit().await.map_err(super::storage)?;
        Ok(local.map(|local| ShardToken {
            origin: receipt.origin.clone(),
            local,
        }))
    }
}
