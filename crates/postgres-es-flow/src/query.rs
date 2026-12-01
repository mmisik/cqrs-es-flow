//! The instance query API — [`FlowStore::list_instances`](cqrs_es_flow::store::FlowStore::
//! list_instances), [`FlowStore::instance_view`](cqrs_es_flow::store::FlowStore::instance_view)
//! and [`FlowStore::instance_summary`](cqrs_es_flow::store::FlowStore::instance_summary) — as
//! plain reads of committed rows.
//!
//! Every statement here is a short `SELECT` with a server-side `LIMIT` where a result set can
//! grow: no `FOR UPDATE`, no advisory locks, nothing the wait matcher or the due queue contend
//! on. Committed rows are safe to read under MVCC; a query never holds a transaction open (no
//! xmin horizon held back), so reads cannot fight the worker. Two statements of one
//! `instance_view` call each take their own snapshot.
//!
//! The SQL lives in this one module; the filter semantics it expresses are the ones
//! [`InstanceFilter::matches`](cqrs_es_flow::store::InstanceFilter::matches) defines.

use std::collections::HashMap;

use cqrs_es_flow::FlowError;
use cqrs_es_flow::store::{
    HistoryEntry, InstanceCounts, InstanceCursor, InstanceFilter, InstanceMeta, InstancePage,
    InstanceView, InstanceViewOptions,
};
use serde_json::Value;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use uuid::Uuid;

use crate::queue::{SAGA_COLUMNS, SAGA_META_COLUMNS, meta_from_row};
use crate::store::PgFlowStore;

fn storage(err: sqlx::Error) -> FlowError {
    FlowError::storage(err)
}

/// Pushes `WHERE` before the first clause and `AND` before the rest.
fn clause(qb: &mut QueryBuilder<'_, Postgres>, first: &mut bool, sql: &str) {
    qb.push(if *first { " WHERE " } else { " AND " });
    qb.push(sql);
    *first = false;
}

/// The listing: filtered rows in `(created_at DESC, id DESC)` order, one row more than the
/// limit fetched so the page can tell whether a next one exists.
pub(crate) async fn list_instances(
    store: &PgFlowStore,
    filter: &InstanceFilter,
) -> Result<InstancePage, FlowError> {
    let limit = filter.page_size();
    let fetch = i64::try_from(limit).unwrap_or(i64::MAX).saturating_add(1);
    let mut qb: QueryBuilder<'_, Postgres> =
        QueryBuilder::new(format!("SELECT {SAGA_META_COLUMNS} FROM flow_sagas"));
    let mut first = true;
    if let Some(workflow) = &filter.workflow {
        clause(&mut qb, &mut first, "saga =");
        qb.push_bind(workflow.clone());
    }
    if !filter.statuses.is_empty() {
        let statuses: Vec<String> = filter
            .statuses
            .iter()
            .map(|status| status.as_str().to_owned())
            .collect();
        clause(&mut qb, &mut first, "status = ANY(");
        qb.push_bind(statuses);
        qb.push(")");
    }
    if let Some(from) = filter.created_from {
        clause(&mut qb, &mut first, "created_at >=");
        qb.push_bind(from);
    }
    if let Some(until) = filter.created_until {
        clause(&mut qb, &mut first, "created_at <");
        qb.push_bind(until);
    }
    if let Some(from) = filter.updated_from {
        clause(&mut qb, &mut first, "updated_at >=");
        qb.push_bind(from);
    }
    if let Some(until) = filter.updated_until {
        clause(&mut qb, &mut first, "updated_at <");
        qb.push_bind(until);
    }
    if let Some(cursor) = &filter.after {
        // The keyset: the listing is newest first, so the next page is everything ordered
        // strictly before the previous page's last row.
        clause(&mut qb, &mut first, "(created_at, id) < (");
        qb.push_bind(cursor.created_at);
        qb.push(", ");
        qb.push_bind(cursor.id);
        qb.push(")");
    }
    qb.push(" ORDER BY created_at DESC, id DESC LIMIT ");
    qb.push_bind(fetch);

    let rows = qb.build().fetch_all(&store.pool).await.map_err(storage)?;
    let mut instances: Vec<InstanceMeta> =
        rows.iter().map(meta_from_row).collect::<Result<_, _>>()?;
    let mut next_cursor = None;
    if instances.len() > limit {
        instances.truncate(limit);
        if let Some(last) = instances.last() {
            next_cursor = Some(InstanceCursor::new(last.created_at, last.id));
        }
    }
    Ok(InstancePage::new(instances, next_cursor))
}

/// One instance's view: envelope, state, wake kind and bounded history.
pub(crate) async fn instance_view(
    store: &PgFlowStore,
    id: Uuid,
    options: &InstanceViewOptions,
) -> Result<Option<InstanceView>, FlowError> {
    let Some(row) = sqlx::query(&format!(
        "SELECT {SAGA_COLUMNS} FROM flow_sagas WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(&store.pool)
    .await
    .map_err(storage)?
    else {
        return Ok(None);
    };
    let meta = meta_from_row(&row)?;
    let state: Value = row.try_get("state").map_err(storage)?;
    // The kind of the stored wake only: the value itself can carry the waking event's payload,
    // which this API never exposes (see the `store::query` privacy stance).
    let wake: Value = row.try_get("wake").map_err(storage)?;
    let wake_kind = wake
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let history = recent_history(&store.pool, id, options).await?;
    Ok(Some(InstanceView::new(meta, state, wake_kind, history)))
}

/// The instance's most recent history entries, newest first. Without `history_detail` the
/// `detail` column is not read at all and every entry carries `detail = null`.
async fn recent_history(
    pool: &PgPool,
    subject: Uuid,
    options: &InstanceViewOptions,
) -> Result<Vec<HistoryEntry>, FlowError> {
    let limit = i64::try_from(options.history_size()).unwrap_or(i64::MAX);
    if options.history_detail {
        let rows = sqlx::query(
            "SELECT at, subject_id, kind, step, detail, operation_id FROM flow_history
              WHERE subject_id = $1 ORDER BY id DESC LIMIT $2",
        )
        .bind(subject)
        .bind(limit)
        .fetch_all(pool)
        .await
        .map_err(storage)?;
        return rows
            .iter()
            .map(|r| {
                Ok(HistoryEntry::new(
                    r.try_get("at").map_err(storage)?,
                    r.try_get("subject_id").map_err(storage)?,
                    r.try_get::<String, _>("kind").map_err(storage)?,
                )
                .with_step(r.try_get("step").map_err(storage)?)
                .with_detail(r.try_get("detail").map_err(storage)?)
                .with_operation_id(r.try_get("operation_id").map_err(storage)?))
            })
            .collect();
    }
    let rows = sqlx::query(
        "SELECT at, subject_id, kind, step, operation_id FROM flow_history
          WHERE subject_id = $1 ORDER BY id DESC LIMIT $2",
    )
    .bind(subject)
    .bind(limit)
    .fetch_all(pool)
    .await
    .map_err(storage)?;
    rows.iter()
        .map(|r| {
            Ok(HistoryEntry::new(
                r.try_get("at").map_err(storage)?,
                r.try_get("subject_id").map_err(storage)?,
                r.try_get::<String, _>("kind").map_err(storage)?,
            )
            .with_step(r.try_get("step").map_err(storage)?)
            .with_operation_id(r.try_get("operation_id").map_err(storage)?))
        })
        .collect()
}

/// Per-status counts per workflow, ordered by workflow name.
pub(crate) async fn instance_summary(
    store: &PgFlowStore,
    workflow: Option<&str>,
) -> Result<Vec<InstanceCounts>, FlowError> {
    let mut sql = String::from("SELECT saga, status, count(*) AS n FROM flow_sagas");
    if workflow.is_some() {
        sql.push_str(" WHERE saga = $1");
    }
    sql.push_str(" GROUP BY saga, status");
    let query = sqlx::query(&sql);
    let rows = match workflow {
        Some(workflow) => query.bind(workflow).fetch_all(&store.pool).await,
        None => query.fetch_all(&store.pool).await,
    }
    .map_err(storage)?;
    let mut per_workflow: HashMap<String, [u64; 6]> = HashMap::new();
    for row in &rows {
        let workflow: String = row.try_get("saga").map_err(storage)?;
        let status: String = row.try_get("status").map_err(storage)?;
        let n: i64 = row.try_get("n").map_err(storage)?;
        let slot = match status.as_str() {
            "ready" => 0,
            "running" => 1,
            "waiting" => 2,
            "completed" => 3,
            "failed" => 4,
            "cancelled" => 5,
            // Unreachable while the CHECK constraint stands; never reported as a count.
            _ => {
                return Err(FlowError::Invalid(format!(
                    "unknown workflow status `{status}`"
                )));
            }
        };
        per_workflow.entry(workflow).or_default()[slot] += u64::try_from(n).unwrap_or(0);
    }
    let mut counts: Vec<InstanceCounts> = per_workflow
        .into_iter()
        .map(|(workflow, c)| InstanceCounts::new(workflow, c[0], c[1], c[2], c[3], c[4], c[5]))
        .collect();
    counts.sort_by(|a, b| a.workflow.cmp(&b.workflow));
    Ok(counts)
}

/// A bounded diagnostic scan executed on the caller's transaction snapshot.
#[derive(Clone, Debug, Default)]
pub struct DiagnosticScan {
    /// Optional workflow name.
    pub workflow: Option<String>,
    /// Optional native status names.
    pub statuses: Vec<String>,
    /// Optional correlation ID.
    pub correlation_id: Option<String>,
    /// Inclusive creation lower bound.
    pub created_from: Option<chrono::DateTime<chrono::Utc>>,
    /// Inclusive creation upper bound.
    pub created_to: Option<chrono::DateTime<chrono::Utc>>,
    /// Inclusive update lower bound.
    pub updated_from: Option<chrono::DateTime<chrono::Utc>>,
    /// Inclusive update upper bound.
    pub updated_to: Option<chrono::DateTime<chrono::Utc>>,
    /// Restrict ready instances to those with (or without) retry evidence.
    pub ready_retry: Option<bool>,
    /// Match an exact last-error value.
    pub error_exact: Option<String>,
    /// Also match the bounded located-panic format when matching "panic".
    pub include_located_panic: bool,
    /// Sort by creation instead of update time.
    pub sort_created: bool,
    /// Sort primary key ascending instead of descending.
    pub ascending: bool,
    /// Use descending ID as the only tie-breaker (legacy live queue order).
    pub id_descending_tie: bool,
    /// Compute the exact total beyond the returned bound (live pages).
    pub count_total: bool,
    /// Maximum number of returned rows.
    pub limit: usize,
}

pub(crate) async fn diagnostic_scan(
    conn: &mut sqlx::PgConnection,
    filter: &DiagnosticScan,
) -> Result<(Vec<InstanceMeta>, i64), FlowError> {
    let projection = if filter.count_total {
        ", count(*) OVER () AS diagnostic_total"
    } else {
        ""
    };
    let mut qb: QueryBuilder<'_, Postgres> = QueryBuilder::new(format!(
        "SELECT {SAGA_META_COLUMNS}{projection} FROM flow_sagas"
    ));
    let mut first = true;
    if let Some(value) = &filter.workflow {
        clause(&mut qb, &mut first, "saga =");
        qb.push_bind(value.clone());
    }
    if !filter.statuses.is_empty() {
        clause(&mut qb, &mut first, "status = ANY(");
        qb.push_bind(filter.statuses.clone());
        qb.push(")");
    }
    if let Some(value) = &filter.correlation_id {
        clause(&mut qb, &mut first, "correlation_id =");
        qb.push_bind(value.clone());
    }
    if let Some(value) = filter.created_from {
        clause(&mut qb, &mut first, "created_at >=");
        qb.push_bind(value);
    }
    if let Some(value) = filter.created_to {
        clause(&mut qb, &mut first, "created_at <=");
        qb.push_bind(value);
    }
    if let Some(value) = filter.updated_from {
        clause(&mut qb, &mut first, "updated_at >=");
        qb.push_bind(value);
    }
    if let Some(value) = filter.updated_to {
        clause(&mut qb, &mut first, "updated_at <=");
        qb.push_bind(value);
    }
    if let Some(retry) = filter.ready_retry {
        clause(
            &mut qb,
            &mut first,
            if retry {
                "(status <> 'ready' OR (attempts > 0 AND last_error IS NOT NULL))"
            } else {
                "(status <> 'ready' OR NOT (attempts > 0 AND last_error IS NOT NULL))"
            },
        );
    }
    if let Some(error) = &filter.error_exact {
        clause(&mut qb, &mut first, "(last_error = ");
        qb.push_bind(error.clone());
        if filter.include_located_panic {
            qb.push(" OR last_error ~ '^panic in [A-Za-z0-9_/?]+$'");
        }
        qb.push(")");
    }
    qb.push(if filter.sort_created {
        " ORDER BY created_at"
    } else {
        " ORDER BY updated_at"
    });
    qb.push(if filter.ascending { " ASC" } else { " DESC" });
    qb.push(if filter.id_descending_tie {
        ", id DESC LIMIT "
    } else {
        ", saga COLLATE \"C\" ASC, id ASC LIMIT "
    });
    qb.push_bind(i64::try_from(filter.limit).unwrap_or(i64::MAX));
    let rows = qb.build().fetch_all(conn).await.map_err(storage)?;
    let total = if filter.count_total {
        match rows.first() {
            Some(row) => row.try_get("diagnostic_total").map_err(storage)?,
            None => 0,
        }
    } else {
        rows.len() as i64
    };
    let instances = rows.iter().map(meta_from_row).collect::<Result<_, _>>()?;
    Ok((instances, total))
}
