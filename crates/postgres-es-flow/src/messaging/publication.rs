//! Transactional publication and operator actions.
use super::{PgMessaging, PgOutbox};
use cqrs_es_flow::{
    EventHandler, EventHandlerError, Filter, FlowTx, LogEvent, LogPosition,
    messaging::{BoxError, Envelope, Outbox, Registry, Violation, publication::*},
};
use sqlx::{Connection, PgConnection, PgPool, Row, postgres::PgRow};
use std::time::Duration;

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

fn record(r: &PgRow) -> Result<Record, BoxError> {
    let resolution = match r.try_get::<Option<&str>, _>("resolution")? {
        None => None,
        Some(s) => Some((
            match s {
                "repaired" => Resolution::Repaired,
                "dismissed" => Resolution::Dismissed,
                _ => return Err("unknown resolution".into()),
            },
            r.try_get("resolved_at")?,
            r.try_get("resolution_reason")?,
        )),
    };
    Ok(Record {
        id: r.try_get("id")?,
        subscription: r.try_get("subscription")?,
        event_id: r.try_get("event_id")?,
        aggregate_type: r.try_get("aggregate_type")?,
        aggregate_id: r.try_get("aggregate_id")?,
        sequence: r.try_get::<i64, _>("sequence")?.try_into()?,
        event_type: r.try_get("event_type")?,
        reason: r.try_get("reason")?,
        detected_at: r.try_get("recorded_at")?,
        resolution,
    })
}
impl ViolationStore for PgMessaging {
    type Connection = PgConnection;
    async fn record(&self, c: &mut PgConnection, v: Violation<'_>) -> Result<(), BoxError> {
        Ok(super::record_violation(c, &v).await?)
    }
    async fn list(&self, open: bool, n: u32) -> Result<Vec<Record>, BoxError> {
        sqlx::query(
            "SELECT *
            FROM flow_integration_violations
            WHERE NOT $1 OR resolution IS NULL
            ORDER BY id
            LIMIT $2",
        )
        .bind(open)
        .bind(n as i64)
        .fetch_all(&self.0)
        .await?
        .iter()
        .map(record)
        .collect()
    }
    async fn lock(&self, c: &mut PgConnection, id: i64) -> Result<Option<Record>, BoxError> {
        sqlx::query("SELECT * FROM flow_integration_violations WHERE id=$1 FOR UPDATE")
            .bind(id)
            .fetch_optional(c)
            .await?
            .as_ref()
            .map(record)
            .transpose()
    }
    async fn source(&self, c: &mut PgConnection, r: &Record) -> Result<Option<LogEvent>, BoxError> {
        let row = sqlx::query(&format!("{LOG_EVENT} AND l.sequence=$3 FOR SHARE"))
            .bind(&r.aggregate_type)
            .bind(&r.aggregate_id)
            .bind(i64::try_from(r.sequence)?)
            .fetch_optional(c)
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
        c: &mut PgConnection,
        r: &Record,
        subscription: &str,
        after: u64,
        n: u32,
    ) -> Result<Vec<LogEvent>, BoxError> {
        let rows=sqlx::query(&format!("{LOG_EVENT} AND l.sequence>$3 AND NOT EXISTS (SELECT FROM flow_integration_violations v WHERE v.subscription=$4 AND v.event_id=l.event_id AND v.resolution IS DISTINCT FROM 'repaired') ORDER BY l.sequence LIMIT $5"))
        .bind(&r.aggregate_type)
            .bind(&r.aggregate_id)
            .bind(i64::try_from(after)?)
            .bind(subscription)
            .bind(n as i64)
            .fetch_all(c).await?;
        Ok(rows.iter().map(log_event).collect::<Result<_, _>>()?)
    }
    async fn resolve(
        &self,
        c: &mut PgConnection,
        id: i64,
        res: Resolution,
        reason: &str,
    ) -> Result<(), BoxError> {
        let name = match res {
            Resolution::Repaired => "repaired",
            Resolution::Dismissed => "dismissed",
        };
        if sqlx::query(
            "UPDATE flow_integration_violations
            SET resolution=$2, resolution_reason=$3, resolved_at=clock_timestamp()
            WHERE id=$1 AND resolution IS NULL",
        )
        .bind(id)
        .bind(name)
        .bind(reason)
        .execute(c)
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
    async fn stage(&self, c: &mut PgConnection, facts: &[Envelope]) -> Result<(), BoxError> {
        let mut tx = c.begin().await?;
        for m in facts {
            PgOutbox(&mut tx)
                .stage(&self.translator.facts, m)
                .await
                .map_err(|_| "fact stage failed")?
        }
        tx.commit().await?;
        Ok(())
    }
    /// Apply inside the caller's checkpoint transaction.
    pub async fn apply(&self, c: &mut PgConnection, e: &LogEvent) -> Result<(), BoxError> {
        match self.translator.translate(c, e).await? {
            Translation::Facts(v) => self.stage(c, &v).await?,
            Translation::Invalid(reason) => {
                self.store
                    .record(c, Violation::mapped(M::SUBSCRIPTION, e, reason))
                    .await?
            }
            _ => {}
        }
        Ok(())
    }
    /// Repair or dismiss an open violation. Lock, stage and resolve atomically.
    pub async fn resolve(
        &self,
        c: &mut PgConnection,
        id: i64,
        action: Resolution,
        reason: &str,
    ) -> Result<Result<(), Refusal>, BoxError> {
        let reason = reason.trim();
        if !(1..=500).contains(&reason.chars().count()) || reason.contains('\0') {
            return Err("invalid resolution reason".into());
        }
        let mut tx = c.begin().await?;
        let Some(row) = self.store.lock(&mut tx, id).await? else {
            return Ok(Err(Refusal::Missing));
        };
        if row.resolution.is_some() {
            return Ok(Err(Refusal::Closed));
        }
        if matches!(action, Resolution::Repaired) {
            match self.translator.plan(&mut tx, &self.store, &row).await? {
                Err(r) => return Ok(Err(r)),
                Ok(v) => self.stage(&mut tx, &v).await?,
            }
        }
        self.store.resolve(&mut tx, id, action, reason).await?;
        tx.commit().await?;
        Ok(Ok(()))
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
    async fn handle(&self, tx: &mut FlowTx<'_>, e: &LogEvent) -> Result<(), EventHandlerError> {
        let c = tx
            .backend::<crate::PgTx>()
            .ok_or_else(|| EventHandlerError::Other("expected PostgreSQL".into()))?
            .sqlx();
        self.apply(c, e)
            .await
            .map_err(|_| EventHandlerError::Other("publication failed".into()))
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
    .bind(limit as i64)
    .execute(pool)
    .await?
    .rows_affected())
}

impl cqrs_es_flow::messaging::observation::PublicationHealth for PgMessaging {
    async fn health(&self) -> Result<(Duration, u64), BoxError> {
        let (age, open): (f64, i64) = sqlx::query_as(
            "SELECT coalesce(extract(epoch
            FROM clock_timestamp()-min(created_at)), 0)::float8, (SELECT count(*)
            FROM flow_integration_violations
            WHERE resolution IS NULL)
            FROM flow_integration_outbox
            WHERE published_at IS NULL",
        )
        .fetch_one(&self.0)
        .await?;
        Ok((Duration::try_from_secs_f64(age.max(0.))?, open.try_into()?))
    }
}
