//! Transactional publication and operator actions.
use super::{PgMessaging, PgOutbox};
use cqrs_es_flow::{
    EventHandler, EventHandlerError, Filter, FlowError, FlowTx, LogEvent, LogPosition,
    messaging::{BoxError, Envelope, Outbox, Registry, Violation, publication::*},
};
use sha2::{Digest, Sha256};
use sqlx::{
    Connection, Database, PgConnection, PgPool, Postgres, Row, TransactionManager, postgres::PgRow,
};
use std::time::Duration;

fn repair_lock_key(subscription: &str, aggregate_type: &str, aggregate_id: &str) -> i64 {
    let mut hasher = Sha256::new();
    hasher.update(b"cqrs_es_flow:ordered_repair:v1");
    for part in [subscription, aggregate_type, aggregate_id] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    let digest = hasher.finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(bytes)
}

async fn require_read_committed(conn: &mut PgConnection) -> Result<(), BoxError> {
    let isolation: String = sqlx::query_scalar("SELECT current_setting('transaction_isolation')")
        .fetch_one(conn)
        .await?;
    if isolation != "read committed" {
        return Err("ordered repair requires READ COMMITTED isolation".into());
    }
    Ok(())
}

const LOG_EVENT: &str =
    "SELECT l.tx::text AS tx, l.position, l.aggregate_type, l.aggregate_id, l.sequence,
                l.event_type, l.event_version, l.payload, l.metadata, l.occurred_at,
                l.erased, l.event_id
            FROM flow_log l
            WHERE l.aggregate_type = $1 AND l.aggregate_id = $2";

fn log_event(row: &PgRow) -> Result<LogEvent, sqlx::Error> {
    let decode = |error: Box<dyn std::error::Error + Send + Sync>| sqlx::Error::Decode(error);
    let tx: String = row.try_get("tx")?;
    let position = LogPosition::new(
        tx.parse().map_err(|error| decode(Box::new(error)))?,
        row.try_get("position")?,
    );
    let sequence: i64 = row.try_get("sequence")?;
    Ok(LogEvent::new(
        position,
        row.try_get::<String, _>("aggregate_type")?,
        row.try_get::<String, _>("aggregate_id")?,
        u64::try_from(sequence).map_err(|error| decode(Box::new(error)))?,
        row.try_get::<String, _>("event_type")?,
        row.try_get("payload")?,
        row.try_get("occurred_at")?,
    )
    .with_event_id(row.try_get("event_id")?)
    .with_event_version(row.try_get::<String, _>("event_version")?)
    .with_metadata(row.try_get("metadata")?)
    .with_erased(row.try_get("erased")?))
}

fn record(row: &PgRow) -> Result<Record, BoxError> {
    let resolution = match row.try_get::<Option<&str>, _>("resolution")? {
        None => None,
        Some(resolution_name) => Some((
            match resolution_name {
                "repaired" => Resolution::Repaired,
                "dismissed" => Resolution::Dismissed,
                _ => return Err("unknown resolution".into()),
            },
            row.try_get("resolved_at")?,
            row.try_get("resolution_reason")?,
        )),
    };
    Ok(Record {
        id: row.try_get("id")?,
        subscription: row.try_get("subscription")?,
        event_id: row.try_get("event_id")?,
        aggregate_type: row.try_get("aggregate_type")?,
        aggregate_id: row.try_get("aggregate_id")?,
        sequence: row.try_get::<i64, _>("sequence")?.try_into()?,
        event_type: row.try_get("event_type")?,
        reason: row.try_get("reason")?,
        detected_at: row.try_get("recorded_at")?,
        resolution,
    })
}

impl ViolationStore for PgMessaging {
    type Connection = PgConnection;

    async fn record(
        &self,
        conn: &mut PgConnection,
        violation: Violation<'_>,
    ) -> Result<bool, BoxError> {
        Ok(super::record_violation(conn, &violation).await?)
    }

    async fn list(&self, open_only: bool, limit: u32) -> Result<Vec<Record>, BoxError> {
        sqlx::query(
            "SELECT *
            FROM flow_integration_violations
            WHERE NOT $1 OR resolution IS NULL
            ORDER BY id
            LIMIT $2",
        )
        .bind(open_only)
        .bind(i64::from(limit))
        .fetch_all(&self.0)
        .await?
        .iter()
        .map(record)
        .collect()
    }

    async fn lock(&self, conn: &mut PgConnection, id: i64) -> Result<Option<Record>, BoxError> {
        sqlx::query("SELECT * FROM flow_integration_violations WHERE id=$1 FOR UPDATE")
            .bind(id)
            .fetch_optional(conn)
            .await?
            .as_ref()
            .map(record)
            .transpose()
    }

    async fn lock_aggregate(
        &self,
        conn: &mut PgConnection,
        record: &Record,
        subscription: &str,
    ) -> Result<(), BoxError> {
        require_read_committed(conn).await?;
        let key = repair_lock_key(subscription, &record.aggregate_type, &record.aggregate_id);
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(key)
            .execute(conn)
            .await?;
        Ok(())
    }

    async fn source(
        &self,
        conn: &mut PgConnection,
        record: &Record,
    ) -> Result<Option<LogEvent>, BoxError> {
        let row = sqlx::query(&format!("{LOG_EVENT} AND l.sequence=$3 FOR SHARE"))
            .bind(&record.aggregate_type)
            .bind(&record.aggregate_id)
            .bind(i64::try_from(record.sequence)?)
            .fetch_optional(conn)
            .await?;
        Ok(row.as_ref().map(log_event).transpose()?)
    }

    async fn later_fact(
        &self,
        _: &mut PgConnection,
        _: &Record,
        _: &Envelope,
    ) -> Result<LaterFact, BoxError> {
        Ok(LaterFact::Unknown)
    }

    async fn later_events(
        &self,
        conn: &mut PgConnection,
        record: &Record,
        subscription: &str,
        after: u64,
        limit: u32,
    ) -> Result<Vec<LogEvent>, BoxError> {
        let rows = sqlx::query(&format!(
            "{LOG_EVENT} AND l.sequence>$3
            AND NOT EXISTS (
                SELECT FROM flow_integration_violations v
                WHERE v.subscription=$4
                  AND v.event_id=l.event_id
                  AND v.resolution IS DISTINCT FROM 'repaired'
            )
            ORDER BY l.sequence
            LIMIT $5"
        ))
        .bind(&record.aggregate_type)
        .bind(&record.aggregate_id)
        .bind(i64::try_from(after)?)
        .bind(subscription)
        .bind(i64::from(limit))
        .fetch_all(conn)
        .await?;
        Ok(rows.iter().map(log_event).collect::<Result<_, _>>()?)
    }

    async fn resolve(
        &self,
        conn: &mut PgConnection,
        id: i64,
        resolution: Resolution,
        reason: &str,
    ) -> Result<(), BoxError> {
        let resolution_name = match resolution {
            Resolution::Repaired => "repaired",
            Resolution::Dismissed => "dismissed",
        };
        if sqlx::query(
            "UPDATE flow_integration_violations
            SET resolution=$2, resolution_reason=$3, resolved_at=clock_timestamp()
            WHERE id=$1 AND resolution IS NULL",
        )
        .bind(id)
        .bind(resolution_name)
        .bind(reason)
        .execute(conn)
        .await?
        .rows_affected()
            != 1
        {
            return Err("resolution conflict".into());
        }
        Ok(())
    }
}

/// One publication definition for checkpoint, drain and repair.
pub struct Publication<M, R, V = PgMessaging> {
    /// Mapping and contract list.
    pub translator: Translator<M, R>,
    /// Violation history in the same database.
    pub store: V,
}

impl<
    M: Mapping<Connection = PgConnection>,
    R: FactRegistry + Registry,
    V: ViolationStore<Connection = PgConnection>,
> Publication<M, R, V>
{
    async fn stage(&self, conn: &mut PgConnection, facts: &[Envelope]) -> Result<(), BoxError> {
        let mut tx = conn
            .begin()
            .await
            .map_err(|error| Unavailable::new("fact stage begin failed", error))?;
        for fact in facts {
            if let Err(error) = PgOutbox(&mut tx).stage(&self.translator.facts, fact).await {
                let reason = match &error {
                    FlowError::Invalid(message)
                        if matches!(
                            message.as_str(),
                            "unregistered or invalid message"
                                | "codec does not preserve the message"
                                | "outbox identity conflict"
                        ) =>
                    {
                        return Err(message.as_str().into());
                    }
                    FlowError::Invalid(_) => "fact stage rejected",
                    FlowError::Storage(_) => "fact stage storage failed",
                    FlowError::Serde(_) => "fact stage serialization failed",
                    _ => "fact stage failed",
                };
                return Err(Unavailable::new(reason, error).into());
            }
        }
        tx.commit()
            .await
            .map_err(|error| Unavailable::new("fact stage commit failed", error))?;
        Ok(())
    }

    /// Apply inside the caller's checkpoint transaction. The error includes the backend or
    /// mapping cause, because the worker stores it in `flow_checkpoints.last_error` as the
    /// only record of why a subscription failed.
    pub async fn apply(&self, conn: &mut PgConnection, event: &LogEvent) -> Result<(), BoxError> {
        self.publish(conn, event)
            .await
            .map_err(Unavailable::with_cause)
    }

    async fn publish(&self, conn: &mut PgConnection, event: &LogEvent) -> Result<(), BoxError> {
        match self.translator.translate(conn, event).await? {
            Translation::Facts(facts) => self.stage(conn, &facts).await?,
            Translation::Invalid(reason) => {
                if self
                    .store
                    .record(conn, Violation::mapped(M::SUBSCRIPTION, event, reason))
                    .await
                    .map_err(|error| Unavailable::new("violation record failed", error))?
                {
                    tracing::error!(
                        subscription = M::SUBSCRIPTION,
                        aggregate_type = %event.aggregate_type,
                        sequence = event.sequence,
                        event_type = %event.event_type,
                        reason,
                        "public event skipped, no fact published"
                    );
                }
            }
            Translation::Nothing(_) | Translation::Erased => {}
        }
        Ok(())
    }

    /// Repair or dismiss an open violation. Lock, stage and resolve atomically.
    pub async fn resolve(
        &self,
        conn: &mut PgConnection,
        id: i64,
        action: Resolution,
        reason: &str,
    ) -> Result<Result<usize, Refusal>, BoxError> {
        let reason = reason.trim();
        if !(1..=500).contains(&reason.chars().count()) || reason.contains('\0') {
            return Err("invalid resolution reason".into());
        }
        let outer_tx = <Postgres as Database>::TransactionManager::get_transaction_depth(conn) > 0;
        let mut tx = conn.begin().await?;
        if !outer_tx {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                .execute(&mut *tx)
                .await?;
        } else if matches!(action, Resolution::Repaired) {
            require_read_committed(&mut tx).await?;
        }
        let Some(row) = self.store.lock(&mut tx, id).await? else {
            return Ok(Err(Refusal::Missing));
        };
        if row.resolution.is_some() {
            return Ok(Err(Refusal::Closed));
        }
        let staged = if matches!(action, Resolution::Repaired) {
            match self.translator.plan(&mut tx, &self.store, &row).await? {
                Err(refusal) => return Ok(Err(refusal)),
                Ok(facts) => {
                    self.stage(&mut tx, &facts).await?;
                    facts.len()
                }
            }
        } else {
            0
        };
        self.store.resolve(&mut tx, id, action, reason).await?;
        tx.commit().await?;
        Ok(Ok(staged))
    }
}

impl<
    M: Mapping<Connection = PgConnection>,
    R: FactRegistry + Registry + 'static,
    V: ViolationStore<Connection = PgConnection> + Send + 'static,
> EventHandler for Publication<M, R, V>
{
    const NAME: &'static str = M::SUBSCRIPTION;

    fn filter(&self) -> Filter {
        self.translator.mapping.filter()
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let conn = tx
            .backend::<crate::PgTx>()
            .ok_or_else(|| EventHandlerError::Other("expected PostgreSQL".into()))?
            .sqlx();
        self.apply(conn, event)
            .await
            .map_err(EventHandlerError::Other)
    }
}

/// Remove a bounded batch of old acknowledged rows only.
pub async fn purge_published(pool: &PgPool, age: Duration, limit: u32) -> Result<u64, BoxError> {
    if age.is_zero() || limit == 0 {
        return Err("invalid retention policy".into());
    }
    Ok(sqlx::query(
        "DELETE
            FROM flow_integration_outbox
            WHERE logical_id IN (SELECT logical_id
            FROM flow_integration_outbox
            WHERE published_at < clock_timestamp()-make_interval(secs=>$1)
            ORDER BY published_at
            LIMIT $2 FOR UPDATE SKIP LOCKED)",
    )
    .bind(age.as_secs_f64())
    .bind(i64::from(limit))
    .execute(pool)
    .await?
    .rows_affected())
}
