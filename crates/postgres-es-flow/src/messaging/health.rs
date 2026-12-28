pub use cqrs_es_flow::messaging::health::SubscriptionStatus;
use sqlx::PgPool;
#[derive(sqlx::FromRow)]
struct Row {
    name: String,
    parked: bool,
    in_backoff: bool,
    cp_tx: String,
    cp_position: i64,
    backlog: i64,
    oldest_pending_secs: f64,
}

const SUBSCRIPTIONS: &str = r#"
SELECT w.name,
       COALESCE(c.parked, false) AS parked,
       COALESCE(c.retry_at > now(), false) AS in_backoff,
       COALESCE(c.tx, '0'::xid8)::text AS cp_tx,
       COALESCE(c.position, 0)::bigint AS cp_position,
       b.backlog,
       COALESCE(EXTRACT(EPOCH FROM (now() - b.oldest)), 0)::float8 AS oldest_pending_secs
FROM unnest($1::text[]) AS w(name)
LEFT JOIN flow_checkpoints c ON c.name = w.name
CROSS JOIN LATERAL (
    SELECT count(*)::bigint AS backlog, min(p.occurred_at) AS oldest
    FROM (
        SELECT l.occurred_at
        FROM flow_log l
        WHERE (l.tx, l.position) > (COALESCE(c.tx, '0'::xid8), COALESCE(c.position, 0))
        ORDER BY l.tx, l.position
        LIMIT $2
    ) p
) b
ORDER BY w.name
"#;

/// Reads the registered subscriptions' state in one statement.
pub async fn subscription_health(
    pool: &PgPool,
    names: &[String],
    cap: i64,
) -> Result<Vec<SubscriptionStatus>, sqlx::Error> {
    let rows: Vec<Row> = sqlx::query_as(SUBSCRIPTIONS)
        .bind(names)
        .bind(cap)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| SubscriptionStatus {
            name: row.name,
            parked: row.parked,
            in_backoff: row.in_backoff,
            cursor: (row.cp_tx, row.cp_position),
            backlog: row.backlog,
            oldest_pending_secs: row.oldest_pending_secs,
        })
        .collect())
}

use cqrs_es_flow::messaging::{
    BoxError,
    observation::{OutboxHealth, OutboxSnapshot, PublicationHealth, ViolationCounts},
};
use std::time::Duration;

impl PublicationHealth for super::PgMessaging {
    async fn health(&self) -> Result<(Duration, u64), BoxError> {
        let (age, open): (f64, i64) = sqlx::query_as(
            "SELECT coalesce(extract(epoch FROM statement_timestamp() - min(created_at)), 0)::float8,
                    (SELECT count(*) FROM flow_integration_violations WHERE resolution IS NULL)
             FROM flow_integration_outbox
             WHERE published_at IS NULL",
        )
        .fetch_one(&self.0)
        .await?;
        Ok((Duration::try_from_secs_f64(age.max(0.0))?, open.try_into()?))
    }
}

#[derive(sqlx::FromRow)]
struct Sample {
    pending: i64,
    age: f64,
    reason: Option<String>,
    recorded: Option<i64>,
    unresolved: Option<i64>,
}

impl OutboxHealth for super::PgMessaging {
    async fn snapshot(&self) -> Result<OutboxSnapshot, BoxError> {
        // One statement keeps both aggregates on the same MVCC snapshot.
        let rows = sqlx::query_as::<_, Sample>(
            "SELECT pending,age,reason,recorded,unresolved
             FROM (SELECT count(*) AS pending,
                coalesce(extract(epoch FROM statement_timestamp()-min(created_at)),0)::float8 AS age
                FROM flow_integration_outbox WHERE published_at IS NULL) backlog
             LEFT JOIN (SELECT reason,count(*) AS recorded,
                count(*) FILTER (WHERE resolution IS NULL) AS unresolved
                FROM flow_integration_violations GROUP BY reason) reasons ON true",
        )
        .fetch_all(&self.0)
        .await?;
        let totals = rows.first().ok_or("missing outbox sample")?;
        let mut sample = OutboxSnapshot {
            unpublished: totals.pending.try_into()?,
            oldest: Duration::try_from_secs_f64(totals.age.max(0.))?,
            ..Default::default()
        };
        for row in rows {
            if let Some(reason) = row.reason {
                sample.reasons.insert(
                    reason,
                    ViolationCounts {
                        recorded: row.recorded.ok_or("missing recorded count")?.try_into()?,
                        open: row.unresolved.ok_or("missing open count")?.try_into()?,
                    },
                );
            }
        }
        Ok(sample)
    }
}
