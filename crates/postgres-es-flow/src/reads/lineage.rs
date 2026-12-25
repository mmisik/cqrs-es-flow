use super::{PgReadRouter, ReadError, Snapshot};
use cqrs_es::{Aggregate, AggregateError};
use cqrs_es_flow::{ConsistencyToken, Executed, Handle, LogPosition, Sent};
use sqlx::{PgConnection, PgPool};
use std::{fmt, str::FromStr};
use uuid::Uuid;

/// Read the primary's marker for operator provisioning. This alone grants no authority.
pub async fn current_generation(pool: &PgPool) -> Result<Uuid, ReadError> {
    sqlx::query_scalar(
        "SELECT generation FROM flow_read_generations
         WHERE NOT pg_is_in_recovery() AND NOT flow_restore_pending()
         ORDER BY ordinal DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?
    .ok_or(ReadError::Endpoint)
}

/// Run once on the selected primary after revocation and promotion, before
/// publishing the returned marker to the independent routing authority.
pub async fn advance_generation(pool: &PgPool, expected: Uuid) -> Result<Uuid, ReadError> {
    let mut tx = pool.begin().await?;
    sqlx::query("LOCK TABLE flow_read_generations IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    check_endpoint(&mut tx, expected, false).await?;
    let next = sqlx::query_scalar(
        "INSERT INTO flow_read_generations (ordinal)
        SELECT max(ordinal)+1 FROM flow_read_generations RETURNING generation",
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(next)
}

pub(crate) async fn check_endpoint(
    conn: &mut PgConnection,
    expected: Uuid,
    standby: bool,
) -> Result<(), ReadError> {
    let (generation, recovery, pending): (Uuid, bool, bool) = sqlx::query_as(
        "SELECT generation, pg_is_in_recovery(), CASE WHEN pg_is_in_recovery()
          THEN to_regclass('flow_rebase_rows') IS NOT NULL ELSE flow_restore_pending() END
         FROM flow_read_generations ORDER BY ordinal DESC LIMIT 1",
    )
    .fetch_one(conn)
    .await?;
    if generation != expected || recovery != standby || pending {
        return Err(ReadError::Endpoint);
    }
    Ok(())
}

#[derive(Clone)]
pub(super) struct Fence {
    authority: PgPool,
    pub(super) generation: Uuid,
}

impl Fence {
    async fn check(&self) -> Result<(), ReadError> {
        let active: Option<Uuid> = sqlx::query_scalar(
            "SELECT generation FROM flow_read_authority WHERE singleton AND NOT pg_is_in_recovery()")
            .fetch_optional(&self.authority).await?.flatten();
        if active != Some(self.generation) {
            return Err(ReadError::Retired);
        }
        Ok(())
    }
}

/// A successful send whose last event identity (or verified empty result)
/// was observed on the issuing primary. No log position has been resolved.
#[derive(Clone, Debug)]
pub struct Issued {
    sent: Sent,
    pub(crate) generation: Uuid,
    event: Option<(i64, Uuid)>,
}

impl Issued {
    /// Local command result, without the failover proof.
    pub fn local(&self) -> &Sent {
        &self.sent
    }

    pub(crate) async fn send<A: Aggregate + 'static>(
        pool: &PgPool,
        generation: Uuid,
        handle: &Handle<A>,
        id: &str,
        command: A::Command,
        command_id: Uuid,
    ) -> Result<Self, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        let error = |e: ReadError| AggregateError::UnexpectedError(Box::new(e));
        if current_generation(pool).await.map_err(error)? != generation {
            return Err(error(ReadError::Endpoint));
        }
        let sent = handle.send_to_with_id(id, command, command_id).await?;
        let mut tx = primary_snapshot(pool, generation).await.map_err(error)?;
        let issued = Self::capture_on(&mut tx, generation, sent, command_id)
            .await
            .map_err(error)?;
        tx.commit().await.map_err(ReadError::from).map_err(error)?;
        Ok(issued)
    }

    pub(crate) async fn capture_on(
        conn: &mut PgConnection,
        generation: Uuid,
        sent: Sent,
        command_id: Uuid,
    ) -> Result<Self, ReadError> {
        let write = sent.write_id.ok_or(ReadError::Unproven)?;
        let (key, id) = match sent.executed {
            Executed::Applied => ("flow.write_id", write),
            Executed::Duplicate => ("flow.command_id", command_id),
            _ => return Err(ReadError::Unproven),
        };
        sqlx::query("SELECT flow_check_write_receipt($1,$2,$3,$4)")
            .bind(sent.aggregate_type)
            .bind(&sent.aggregate_id)
            .bind(id.to_string())
            .bind(key)
            .execute(&mut *conn)
            .await?;
        let duplicate = sent.executed == Executed::Duplicate;
        // A duplicate targets the aggregate head. For a fresh send, only
        // this write's final sequence is relevant, even after another append.
        let row: Option<(i64, Option<String>)> = sqlx::query_as(
            "SELECT sequence, metadata->>'flow.write_id' FROM flow_log
             WHERE aggregate_type=$1 AND aggregate_id=$2
             AND ($3 OR metadata->>'flow.write_id'=$4) ORDER BY sequence DESC LIMIT 1",
        )
        .bind(sent.aggregate_type)
        .bind(&sent.aggregate_id)
        .bind(duplicate)
        .bind(write.to_string())
        .fetch_optional(&mut *conn)
        .await?;
        if duplicate {
            let sequence = row.as_ref().ok_or(ReadError::Unproven)?.0;
            sqlx::query("SELECT flow_check_capture_of($1,$2,$3)")
                .bind(sent.aggregate_type)
                .bind(&sent.aggregate_id)
                .bind(sequence)
                .execute(&mut *conn)
                .await?;
        }
        let event = match row {
            Some((seq, Some(id))) => Some((seq, id.parse().map_err(|_| ReadError::Unproven)?)),
            Some(_) => return Err(ReadError::Unproven),
            None => None,
        };
        Ok(Self {
            sent,
            generation,
            event,
        })
    }

    pub(crate) async fn resolve(
        &self,
        pool: &PgPool,
        current: Uuid,
    ) -> Result<Option<LineageToken>, ReadError> {
        let mut tx = primary_snapshot(pool, current).await?;
        let token = self.resolve_on(&mut tx).await?;
        tx.commit().await?;
        Ok(token)
    }

    pub(crate) async fn resolve_on(
        &self,
        conn: &mut PgConnection,
    ) -> Result<Option<LineageToken>, ReadError> {
        ancestry(conn, self.generation).await?;
        let Some((seq, write)) = self.event else {
            return Ok(None);
        };
        let (xid, pos): (String, i64) = sqlx::query_as(
            "SELECT tx::text, position FROM flow_log WHERE aggregate_type=$1 AND aggregate_id=$2
             AND sequence=$3 AND metadata->>'flow.write_id'=$4 AND NOT erased",
        )
        .bind(self.sent.aggregate_type)
        .bind(&self.sent.aggregate_id)
        .bind(seq)
        .bind(write.to_string())
        .fetch_optional(conn)
        .await?
        .ok_or(ReadError::Unproven)?;
        let local = LogPosition::new(xid.parse().map_err(|_| ReadError::Unproven)?, pos).into();
        Ok(Some(LineageToken {
            generation: self.generation,
            write,
            local,
        }))
    }
}

pub(crate) async fn primary_snapshot(
    pool: &PgPool,
    generation: Uuid,
) -> Result<Snapshot, ReadError> {
    let mut tx = super::begin_snapshot(pool, true).await?;
    check_endpoint(&mut tx, generation, false).await?;
    Ok(tx)
}

async fn ancestry(conn: &mut PgConnection, generation: Uuid) -> Result<(), ReadError> {
    if !sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT FROM flow_read_generations WHERE generation=$1)",
    )
    .bind(generation)
    .fetch_one(conn)
    .await?
    {
        return Err(ReadError::Unproven);
    }
    Ok(())
}

/// Versioned trusted transport. The UUIDs identify the issuing generation
/// and unique send attempt. This encoding does not authenticate the caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LineageToken {
    pub(crate) generation: Uuid,
    write: Uuid,
    local: ConsistencyToken,
}

impl LineageToken {
    /// Position for use only within the proven history.
    pub fn local(self) -> ConsistencyToken {
        self.local
    }

    pub(super) async fn verify(self, conn: &mut PgConnection) -> Result<(), ReadError> {
        ancestry(conn, self.generation).await?;
        let pos = self.local.position();
        let found: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM flow_log
            WHERE tx=$1::text::xid8 AND position=$2 AND metadata->>'flow.write_id'=$3 AND NOT erased)")
            .bind(pos.tx.to_string()).bind(pos.position).bind(self.write.to_string()).fetch_one(conn).await?;
        if !found {
            return Err(ReadError::Unproven);
        }
        Ok(())
    }
}

impl fmt::Display for LineageToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "r1:{}:{}:{}", self.generation, self.write, self.local)
    }
}

impl FromStr for LineageToken {
    type Err = ReadError;
    fn from_str(text: &str) -> Result<Self, ReadError> {
        if text.len() > 128 {
            return Err(ReadError::Unproven);
        }
        let mut fields = text
            .strip_prefix("r1:")
            .ok_or(ReadError::Unproven)?
            .split(':');
        let mut next = || fields.next().ok_or(ReadError::Unproven);
        let token = Self {
            generation: next()?.parse().map_err(|_| ReadError::Unproven)?,
            write: next()?.parse().map_err(|_| ReadError::Unproven)?,
            local: next()?.parse().map_err(|_| ReadError::Unproven)?,
        };
        let pos = token.local.position();
        if token.generation.is_nil()
            || token.write.is_nil()
            || pos.tx == 0
            || pos.position <= 0
            || token.to_string() != text
        {
            return Err(ReadError::Unproven);
        }
        Ok(token)
    }
}

impl serde::Serialize for LineageToken {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}
impl<'de> serde::Deserialize<'de> for LineageToken {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        <String as serde::Deserialize>::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl PgReadRouter {
    /// Pin this router to the current decision of an independent, strongly
    /// consistent control database. See the deployment contract in the README.
    pub async fn fenced(primary: PgPool, authority: PgPool) -> Result<Self, ReadError> {
        let generation = current_generation(&primary).await?;
        let fence = Fence {
            authority,
            generation,
        };
        fence.check().await?;
        let mut router = Self::new(primary);
        router.fence = Some(fence);
        Ok(router)
    }

    pub(super) async fn authorize(&self) -> Result<(), ReadError> {
        if self.retired.is_cancelled() {
            return Err(ReadError::Retired);
        }
        let Some(fence) = &self.fence else {
            return Ok(());
        };
        let result = fence.check().await;
        if matches!(result, Err(ReadError::Retired)) {
            self.retire();
        }
        result
    }

    /// Issue through a handle built exclusively on this pinned primary.
    /// A failed post-send check can mean the command committed. Retry with
    /// the same command ID only after reconciling the authoritative history.
    pub async fn send<A: Aggregate + 'static>(
        &self,
        handle: &Handle<A>,
        id: &str,
        command: A::Command,
        command_id: Uuid,
    ) -> Result<Issued, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        let error = |e: ReadError| AggregateError::UnexpectedError(Box::new(e));
        let generation = self
            .fence
            .as_ref()
            .ok_or_else(|| error(ReadError::Unproven))?
            .generation;
        self.authorize().await.map_err(error)?;
        let issued =
            Issued::send(&self.primary, generation, handle, id, command, command_id).await?;
        self.authorize().await.map_err(error)?;
        Ok(issued)
    }

    /// Resolve on the authoritative primary. Only a proven no-op returns None.
    pub async fn token(&self, issued: &Issued) -> Result<Option<LineageToken>, ReadError> {
        let generation = self.fence.as_ref().ok_or(ReadError::Unproven)?.generation;
        self.authorize().await?;
        let token = issued.resolve(&self.primary, generation).await?;
        self.authorize().await?;
        Ok(token)
    }
}
