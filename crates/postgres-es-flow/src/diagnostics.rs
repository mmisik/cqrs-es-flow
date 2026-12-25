//! Worker diagnostics. Keep the sampling query out of polling and checkpoint transactions.
use std::time::Instant;

use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use cqrs_es_flow::log::LogPosition;
use sqlx::Postgres;
use sqlx::pool::PoolConnection;

use crate::{PgFlowStore, log};

/// Log frontiers in a single PostgreSQL snapshot. Compare pairs in log order.
/// These are observations only. They do not check predecessor integrity or certify a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkerProgress {
    /// Last visible capture, including rows held back by the transaction horizon.
    pub captured: LogPosition,
    /// Last capture below the horizon. Both log heads use START on an empty range.
    pub readable: LogPosition,
    /// Last committed subscription checkpoint, or None before registration.
    pub handled: Option<LogPosition>,
    /// Whether any active checkpoint is parked. None means missing or incomplete coverage.
    pub parked: Option<bool>,
}

// Preserve xid8 ordering until after each LIMIT. Bound the skew probe regardless of log size.
// The queue minima follow the same four partial indexes as claim_due, across all routes.
const SAMPLE: &str = "
WITH recent AS (
    SELECT aggregate_type, aggregate_id FROM flow_log
    ORDER BY tx DESC, position DESC LIMIT 1000
), streams AS (
    SELECT count(*) AS n FROM recent GROUP BY aggregate_type, aggregate_id
)
SELECT captured.tx::text AS captured_tx, captured.position AS captured_pos,
       readable.tx::text AS readable_tx, readable.position AS readable_pos,
       c.tx::text AS handled_tx, c.position AS handled_pos, c.parked,
       ARRAY(SELECT p.parked FROM flow_checkpoints parent JOIN flow_checkpoints p
             ON p.projection_name=parent.name AND p.projection_generation=parent.generation
             WHERE parent.name=$1 AND parent.partition_count>1 AND c.position IS NOT NULL
             ORDER BY p.partition_id) AS partition_parks,
       coalesce($2::timestamptz, clock_timestamp()) AS sampled_at,
       least((SELECT min(run_at) FROM flow_sagas WHERE status IN ('ready','waiting')),
             (SELECT min(claimed_until) FROM flow_sagas WHERE status='running')) AS saga,
       least((SELECT min(run_at) FROM flow_deadlines WHERE status='scheduled'),
             (SELECT min(claimed_until) FROM flow_deadlines WHERE status='delivering')) AS deadline,
       sample.share, sample.size
FROM (SELECT coalesce(max(n)::float8 / sum(n)::float8, 0) AS share,
             coalesce(sum(n),0)::bigint AS size FROM streams) sample
LEFT JOIN (SELECT tx, position FROM flow_log ORDER BY tx DESC, position DESC LIMIT 1) captured ON true
LEFT JOIN (SELECT tx, position FROM flow_log WHERE tx < pg_snapshot_xmin(pg_current_snapshot())
           ORDER BY tx DESC, position DESC LIMIT 1) readable ON true
";

#[derive(sqlx::FromRow)]
struct Sample {
    captured_tx: Option<String>,
    captured_pos: Option<i64>,
    readable_tx: Option<String>,
    readable_pos: Option<i64>,
    handled_tx: Option<String>,
    handled_pos: Option<i64>,
    parked: Option<bool>,
    partition_parks: Vec<bool>,
    sampled_at: DateTime<Utc>,
    saga: Option<DateTime<Utc>>,
    deadline: Option<DateTime<Utc>>,
    share: f64,
    size: i64,
}

fn position(tx: Option<String>, pos: Option<i64>) -> Result<Option<LogPosition>, FlowError> {
    tx.zip(pos)
        .map(|(tx, pos)| Ok(LogPosition::new(log::parse_xid(&tx)?, pos)))
        .transpose()
}

struct PoolWait(metrics::Gauge);

impl Drop for PoolWait {
    fn drop(&mut self) {
        self.0.decrement(1.0);
    }
}

impl PgFlowStore {
    pub(crate) async fn worker_connection(&self) -> Result<PoolConnection<Postgres>, FlowError> {
        // Observe pressure before awaiting a connection: the sampler itself may be blocked.
        let _wait = (self.pool.num_idle() == 0
            && self.pool.size() >= self.pool.options().get_max_connections())
        .then(|| {
            let gauge = metrics::gauge!("flow_pool_waiters");
            gauge.increment(1.0);
            PoolWait(gauge)
        });
        let start = Instant::now();
        let result = self.pool.acquire().await;
        metrics::histogram!("flow_pool_acquire_seconds").record(start.elapsed().as_secs_f64());
        if matches!(result, Err(sqlx::Error::PoolTimedOut)) {
            metrics::counter!("flow_pool_timeouts_total").increment(1);
        }
        result.map_err(FlowError::storage)
    }

    /// Sample log frontiers, recent stream concentration and overdue work through `metrics`.
    ///
    /// Call periodically from an independent task, even when workers are paused. Pass a fixed
    /// registered subscription name. The database clock is used unless `use_worker_clock`
    /// is enabled. No locks are taken on queue or checkpoint rows. The stream sample includes
    /// at most 1,000 captures. It never exports individual stream keys.
    pub async fn sample_worker_metrics(
        &self,
        subscription: &'static str,
        now: DateTime<Utc>,
    ) -> Result<WorkerProgress, FlowError> {
        let mut conn = self.worker_connection().await?;
        let sql = format!(
            "{SAMPLE} LEFT JOIN ({}) c ON true",
            crate::subscription::COVERAGE
        );
        let row: Sample = sqlx::query_as(&sql)
            .bind(subscription)
            .bind(self.options.use_worker_clock.then_some(now))
            .fetch_one(&mut *conn)
            .await
            .map_err(FlowError::storage)?;
        let progress = WorkerProgress {
            captured: position(row.captured_tx, row.captured_pos)?.unwrap_or(LogPosition::START),
            readable: position(row.readable_tx, row.readable_pos)?.unwrap_or(LogPosition::START),
            handled: position(row.handled_tx, row.handled_pos)?,
            parked: row.parked,
        };
        metrics::gauge!("flow_subscription_checkpoint_present", "subscription" => subscription)
            .set(f64::from(progress.handled.is_some()));
        // COVERAGE proves the IDs are exactly 0..count. Match the worker's
        // partition labels so another worker's resume clears the same series.
        let parked = cqrs_es_flow::worker::metric::SUBSCRIPTION_PARKED;
        if row.partition_parks.is_empty() {
            metrics::gauge!(parked, "subscription" => subscription)
                .set(f64::from(progress.parked.unwrap_or(false)));
        } else {
            for (id, value) in row.partition_parks.into_iter().enumerate() {
                metrics::gauge!(parked, "subscription" => subscription, "partition" => id.to_string())
                    .set(f64::from(value));
            }
        }
        let handled = progress.handled.unwrap_or(LogPosition::START);
        metrics::gauge!("flow_horizon_blocked")
            .set(f64::from(progress.captured > progress.readable));
        metrics::gauge!("flow_subscription_behind", "subscription" => subscription)
            .set(f64::from(progress.readable > handled));
        for (stage, head) in [
            ("captured", progress.captured),
            ("readable", progress.readable),
            ("handled", handled),
        ] {
            metrics::gauge!("flow_log_tx", "stage" => stage, "subscription" => subscription)
                .set(head.tx as f64);
            metrics::gauge!("flow_log_position", "stage" => stage, "subscription" => subscription)
                .set(head.position as f64);
        }
        metrics::gauge!("flow_hot_stream_ratio").set(row.share);
        metrics::gauge!("flow_stream_sample_events").set(row.size as f64);
        for (queue, due) in [("saga", row.saga), ("deadline", row.deadline)] {
            let late = due
                .and_then(|at| (row.sampled_at - at).to_std().ok())
                .unwrap_or_default();
            metrics::gauge!("flow_due_overdue_seconds", "queue" => queue).set(late.as_secs_f64());
        }
        Ok(progress)
    }
}
