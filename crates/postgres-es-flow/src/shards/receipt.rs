use super::{Owner, Routed, Router, invalid, valid};
use cqrs_es::{Aggregate, AggregateError};
use cqrs_es_flow::{Consistency, ConsistencyToken, FlowError, Handle, Sent};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr, sync::Arc};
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

/// A command result tied to its issuing application before any lookup.
#[derive(Clone, Debug)]
pub struct ShardSent {
    origin: Origin,
    sent: Sent,
}

impl ShardSent {
    /// Original execution outcome, stream and write ID.
    pub fn local(&self) -> &Sent {
        &self.sent
    }

    /// Issuing primary's stable name.
    pub fn shard(&self) -> &str {
        &self.origin.shard
    }
}

impl<T> Routed<'_, T> {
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
        let origin = Origin {
            shard: self.source.name.clone(),
            system: self.source.system,
            database: self.source.database.clone(),
            owner: self.placement.owner.clone(),
            generation: self.placement.generation,
        };
        let sent = handle(self.app)
            .send_to_with_id(&self.id, command, command_id)
            .await?;
        Ok(ShardSent { origin, sent })
    }
}

/// A versioned, source-specific target. Deliberately has no global ordering.
/// Transport only trusted tokens. The encoding is not authenticated.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShardToken {
    origin: Origin,
    local: ConsistencyToken,
}

impl ShardToken {
    /// Compare only within this source and generation.
    pub fn local(&self) -> ConsistencyToken {
        self.local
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
        write!(f, "s1:{body}")
    }
}

impl FromStr for ShardToken {
    type Err = FlowError;

    fn from_str(text: &str) -> Result<Self, FlowError> {
        if text.len() > 2048 {
            return Err(invalid());
        }
        let (origin, local): (Origin, ConsistencyToken) =
            serde_json::from_str(text.strip_prefix("s1:").ok_or_else(invalid)?)
                .map_err(|_| invalid())?;
        if !valid(&origin.shard)
            || origin.database.is_empty()
            || origin.database.len() > 63
            || matches!(&origin.owner, Owner::Group(name) if !valid(name))
            || origin.generation <= 0
            || local.position().tx == 0
            || local.position().position <= 0
        {
            return Err(invalid());
        }
        Ok(Self { origin, local })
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
        if shard.system != origin.system
            || shard.database != origin.database
            || route.shard != origin.shard
            || route.generation != origin.generation
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Validate a transported target against this fixed deployment.
    pub fn validate(&self, token: &ShardToken) -> Result<(), FlowError> {
        self.validate_origin(&token.origin)
    }

    /// Resolve on the issuing primary only. Preserve local duplicate and
    /// zero-event semantics. An unavailable source returns an error.
    pub async fn token(&self, receipt: &ShardSent) -> Result<Option<ShardToken>, FlowError> {
        self.validate_origin(&receipt.origin)?;
        let store = self.stores.get(receipt.shard()).ok_or_else(invalid)?;
        let local = Consistency::new(Arc::new(store.clone()))
            .token(receipt.local())
            .await?;
        Ok(local.map(|local| ShardToken {
            origin: receipt.origin.clone(),
            local,
        }))
    }
}
