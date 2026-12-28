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
        .map(|r| SubscriptionStatus {
            name: r.name,
            parked: r.parked,
            in_backoff: r.in_backoff,
            cursor: (r.cp_tx, r.cp_position),
            backlog: r.backlog,
            oldest_pending_secs: r.oldest_pending_secs,
        })
        .collect())
}
