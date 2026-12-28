use cqrs_es_flow::{
    FlowError,
    messaging::{BoxError, recoverable::*},
};
use sqlx::{PgConnection, PgPool, Row, postgres::PgRow};
use std::time::Duration;
use uuid::Uuid;

/// Recoverable commands on validated application or managed tables.
#[derive(Clone)]
pub struct Commands {
    pool: PgPool,
    table: String,
    violations: String,
    json: bool,
}
fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && !s.as_bytes()[0].is_ascii_digit()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b == b'_' || b.is_ascii_digit())
}
impl Commands {
    /// Check the managed tables without provisioning them.
    pub async fn new(pool: PgPool) -> Result<Self, FlowError> {
        Self::open(pool, "flow_command_inbox", "flow_command_violations").await
    }
    /// Read-only verification. Application tables may store JSONB instead of exact bytea.
    pub async fn open(pool: PgPool, table: &str, violations: &str) -> Result<Self, FlowError> {
        if !identifier(table) || !identifier(violations) || table == violations {
            return Err(FlowError::Invalid("invalid command table".into()));
        }
        let mut conn = pool.acquire().await.map_err(FlowError::storage)?;
        Self::verify_tables(&mut conn, table, violations).await?;
        let json = sqlx::query_scalar(
            "SELECT atttypid='jsonb'::regtype
            FROM pg_attribute
            WHERE attrelid=to_regclass($1) AND attname='result_envelope'",
        )
        .bind(table)
        .fetch_one(&mut *conn)
        .await
        .map_err(FlowError::storage)?;
        Ok(Self {
            pool,
            table: format!("\"{table}\""),
            violations: format!("\"{violations}\""),
            json,
        })
    }
    pub(super) async fn verify_tables(
        conn: &mut PgConnection,
        t: &str,
        v: &str,
    ) -> Result<(), FlowError> {
        let valid: bool = sqlx::query_scalar(include_str!("verify_commands.sql"))
            .bind(t)
            .bind(v)
            .fetch_one(conn)
            .await
            .map_err(FlowError::storage)?;
        if !valid {
            return Err(FlowError::Invalid("incompatible command tables".into()));
        }
        Ok(())
    }
    fn sql(&self, statement: &str) -> String {
        statement
            .replace("@rows", &self.table)
            .replace("@violations", &self.violations)
    }
}
fn result(r: &PgRow) -> Result<Option<StoredResult>, BoxError> {
    let state = match r.try_get::<&str, _>("state")? {
        "completed" => Terminal::Completed,
        "failed" => Terminal::Failed,
        "expired" => Terminal::Expired,
        "rejected" => Terminal::Rejected,
        "running" | "received" => return Ok(None),
        _ => return Err("unknown command state".into()),
    };
    let bytes = if let Ok(bytes) = r.try_get::<Vec<u8>, _>("result_envelope") {
        bytes
    } else {
        serde_json::to_vec(&r.try_get::<serde_json::Value, _>("result_envelope")?)?
    };
    Ok(Some(StoredResult {
        message_id: r.try_get("message_id")?,
        result_id: r.try_get("result_logical_id")?,
        route: r.try_get("result_subject")?,
        answer: Answer { state, bytes },
        completed_at: r.try_get("completed_at")?,
    }))
}
const FENCE: &str = " WHERE message_id=$1 AND lease_owner=$2 AND state='running' AND NOT poisoned AND lease_expires_at>clock_timestamp()";
fn written(n: u64) -> Write {
    if n == 1 { Write::Applied } else { Write::Lost }
}
impl Commit for Commands {
    async fn commit(&self, l: Lease, id: Uuid, a: &Answer) -> Result<Write, BoxError> {
        let mut tx = self.pool.begin().await?;
        let w = self.finalize(&mut tx, l, id, a).await?;
        tx.commit().await?;
        Ok(w)
    }
}
impl CommandStore for Commands {
    type Connection = PgConnection;
    async fn claim(&self, q: &Claim) -> Result<Decision, BoxError> {
        let i = &q.identity;
        let mut tx = self.pool.begin().await?;
        sqlx::query(&self.sql(
            "INSERT INTO @rows(message_id, logical_message_id, message_type, schema_version,
                subject, payload_hash, command_hash, business_idempotency_key,
                source_service, ordering_key, correlation_id, causation_id,
                result_subject, state)
            VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 'received')
            ON CONFLICT DO NOTHING",
        ))
        .bind(i.message_id)
        .bind(i.logical_id)
        .bind(&i.kind)
        .bind(i.version as i32)
        .bind(&i.route)
        .bind(q.payload_hash.as_slice())
        .bind(q.command_hash.as_slice())
        .bind(&q.business_key)
        .bind(&i.source)
        .bind(&q.ordering_key)
        .bind(i.correlation_id)
        .bind(i.causation_id)
        .bind(q.result_route)
        .execute(&mut *tx)
        .await?;
        let row = sqlx::query(&self.sql(
            "SELECT *
            FROM @rows
            WHERE message_id=$1 OR (message_type=$2 AND business_idempotency_key=$3)
            ORDER BY (message_id=$1) DESC
            LIMIT 1 FOR UPDATE",
        ))
        .bind(i.message_id)
        .bind(&i.kind)
        .bind(&q.business_key)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(r) = row else {
            return Ok(Decision::Defer);
        };
        let same = r.try_get::<Uuid, _>("message_id")? == i.message_id;
        let stored = r.try_get::<Vec<u8>, _>("payload_hash")?;
        let conflict = if same {
            stored != q.payload_hash
        } else {
            r.try_get::<Vec<u8>, _>("command_hash")? != q.command_hash
                || r.try_get::<&str, _>("source_service")? != i.source
                || r.try_get::<&str, _>("subject")? != i.route
                || r.try_get::<i32, _>("schema_version")? != i.version as i32
        };
        let decision = if conflict {
            sqlx::query(&self.sql(
                "INSERT INTO @violations(violation_kind, message_id, message_type, subject,
                source_service, stored_payload_hash, observed_payload_hash)
            VALUES('payload_hash_mismatch', $1, $2, $3, $4, $5, $6)",
            ))
            .bind(i.message_id)
            .bind(&i.kind)
            .bind(&i.route)
            .bind(&i.source)
            .bind(stored)
            .bind(q.payload_hash.as_slice())
            .execute(&mut *tx)
            .await?;
            Decision::Conflict
        } else if r.try_get("poisoned")? {
            Decision::Poisoned
        } else if let Some(answer) = result(&r)? {
            Decision::Replay(
                answer,
                r.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("result_published_at")?
                    .is_some(),
            )
        } else if !same {
            Decision::Defer
        } else {
            let claim: Option<(i32, i32, bool)> = sqlx::query_as(&self.sql(
                "UPDATE @rows
            SET state='running', attempts=attempts+1, delivery_count=delivery_count+1,
                lease_owner=$2,
                lease_expires_at=clock_timestamp()+make_interval(secs=>$3),
                started_at=coalesce(started_at, clock_timestamp()),
                next_attempt_at=NULL, poisoned=attempts >= $4,
                last_safe_error_code=CASE WHEN attempts >= $4 THEN 'lease_exhausted'
                END, updated_at=clock_timestamp()
            WHERE message_id=$1 AND (lease_owner IS NULL OR lease_expires_at<=clock_timestamp())
                AND (next_attempt_at IS NULL OR next_attempt_at<=clock_timestamp())
            RETURNING attempts, delivery_count, poisoned",
            ))
            .bind(i.message_id)
            .bind(q.owner)
            .bind(q.ttl.as_secs_f64())
            .bind(i32::try_from(q.limit)?)
            .fetch_optional(&mut *tx)
            .await?;
            match claim {
                None => Decision::Defer,
                Some((_, _, true)) => Decision::Poisoned,
                Some((a, d, false)) => Decision::Run(Attempt {
                    lease: Lease {
                        message_id: i.message_id,
                        owner: q.owner,
                    },
                    limit: q.limit,
                    attempt: a.try_into()?,
                    delivery_count: d.try_into()?,
                }),
            }
        };
        tx.commit().await?;
        Ok(decision)
    }
    async fn renew(&self, l: Lease, d: Duration) -> Result<Write, BoxError> {
        Ok(written(
            sqlx::query(
                &(self.sql(
                    "UPDATE @rows
            SET lease_expires_at=clock_timestamp()+make_interval(secs=>$3),
                updated_at=clock_timestamp()",
                ) + FENCE),
            )
            .bind(l.message_id)
            .bind(l.owner)
            .bind(d.as_secs_f64())
            .execute(&self.pool)
            .await?
            .rows_affected(),
        ))
    }
    async fn finalize(
        &self,
        c: &mut PgConnection,
        l: Lease,
        id: Uuid,
        a: &Answer,
    ) -> Result<Write, BoxError> {
        let value = if self.json {
            "convert_from($5,'UTF8')::jsonb"
        } else {
            "$5"
        };
        let sql = self.sql(&format!(
            "UPDATE @rows
            SET state=$3, result_logical_id=$4, result_envelope={value},
                completed_at=clock_timestamp(), updated_at=clock_timestamp(),
                lease_owner=NULL, lease_expires_at=NULL{FENCE}"
        ));
        Ok(written(
            sqlx::query(&sql)
                .bind(l.message_id)
                .bind(l.owner)
                .bind(a.state.as_str())
                .bind(id)
                .bind(&a.bytes)
                .execute(c)
                .await?
                .rows_affected(),
        ))
    }
    async fn release(&self, l: Lease, d: Duration) -> Result<Write, BoxError> {
        Ok(written(
            sqlx::query(
                &(self.sql(
                    "UPDATE @rows
            SET attempts=0, lease_owner=NULL, lease_expires_at=NULL, last_safe_error_code=NULL,
                next_attempt_at=clock_timestamp()+make_interval(secs=>$3),
                updated_at=clock_timestamp()",
                ) + FENCE),
            )
            .bind(l.message_id)
            .bind(l.owner)
            .bind(d.as_secs_f64())
            .execute(&self.pool)
            .await?
            .rows_affected(),
        ))
    }
    async fn fail(
        &self,
        l: Lease,
        code: &'static str,
        d: Duration,
        limit: u32,
    ) -> Result<Write, BoxError> {
        let res: Option<bool> = sqlx::query_scalar(
            &(self.sql(
                "UPDATE @rows
            SET lease_owner=NULL, lease_expires_at=NULL, last_safe_error_code=$3,
                next_attempt_at=clock_timestamp()+make_interval(secs=>$4),
                poisoned=attempts >= $5, updated_at=clock_timestamp()",
            ) + FENCE
                + " RETURNING poisoned"),
        )
        .bind(l.message_id)
        .bind(l.owner)
        .bind(code)
        .bind(d.as_secs_f64())
        .bind(i32::try_from(limit)?)
        .fetch_optional(&self.pool)
        .await?;
        Ok(match res {
            None => Write::Lost,
            Some(false) => Write::Applied,
            Some(true) => Write::Poisoned,
        })
    }
    async fn sweep(&self, n: u32) -> Result<Vec<StoredResult>, BoxError> {
        let rows = sqlx::query(&self.sql(
            "SELECT *
            FROM @rows
            WHERE state IN ('completed', 'rejected', 'expired', 'failed') AND result_published_at
                IS NULL
            ORDER BY completed_at, message_id
            LIMIT $1",
        ))
        .bind(n as i64)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| result(r)?.ok_or_else(|| "missing result".into()))
            .collect()
    }
    async fn published(&self, id: Uuid) -> Result<(), BoxError> {
        sqlx::query(&self.sql(
            "UPDATE @rows
            SET result_published_at=clock_timestamp(), updated_at=clock_timestamp()
            WHERE message_id=$1 AND result_envelope IS NOT NULL AND result_published_at IS NULL",
        ))
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
    async fn poisoned(&self, id: Uuid, h: [u8; 32]) -> Result<Option<String>, BoxError> {
        Ok(sqlx::query_scalar(&self.sql(
            "SELECT coalesce(last_safe_error_code, 'lease_exhausted')
            FROM @rows
            WHERE message_id=$1 AND payload_hash=$2 AND poisoned",
        ))
        .bind(id)
        .bind(h.as_slice())
        .fetch_optional(&self.pool)
        .await?)
    }
    async fn redrive(&self, id: Uuid, h: [u8; 32], code: &str) -> Result<bool, BoxError> {
        Ok(sqlx::query(&self.sql(
            "UPDATE @rows
            SET poisoned=false, attempts=0, redrive_count=redrive_count+1,
                last_safe_error_code=NULL, lease_owner=NULL, lease_expires_at=NULL,
                next_attempt_at=NULL, updated_at=clock_timestamp()
            WHERE message_id=$1 AND payload_hash=$2 AND coalesce(last_safe_error_code,
                'lease_exhausted')=$3 AND poisoned AND state IN ('running',
                'received')",
        ))
        .bind(id)
        .bind(h.as_slice())
        .bind(code)
        .execute(&self.pool)
        .await?
        .rows_affected()
            == 1)
    }
    async fn recovery(&self, id: Uuid, h: [u8; 32]) -> Result<Recovery, BoxError> {
        let Some(r) = sqlx::query(&self.sql(
            "SELECT *, coalesce(lease_owner IS NOT NULL AND lease_expires_at>clock_timestamp(),
                false) AS busy
            FROM @rows
            WHERE message_id=$1",
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(Recovery::Missing);
        };
        if r.try_get::<Vec<u8>, _>("payload_hash")? != h {
            return Err("archive identity mismatch".into());
        }
        if r.try_get("poisoned")? {
            return Ok(Recovery::Ready(
                r.try_get("subject")?,
                r.try_get::<i32, _>("redrive_count")?.try_into()?,
                Some(
                    r.try_get::<Option<String>, _>("last_safe_error_code")?
                        .unwrap_or_else(|| "lease_exhausted".into()),
                ),
            ));
        }
        if r.try_get("busy")? {
            return Ok(Recovery::Busy);
        }
        Ok(Recovery::Ready(
            r.try_get("subject")?,
            r.try_get::<i32, _>("redrive_count")?.try_into()?,
            None,
        ))
    }
    async fn inspect(&self, n: u32) -> Result<Vec<Inspection>, BoxError> {
        sqlx::query(&self.sql("SELECT * FROM @rows ORDER BY received_at DESC,message_id LIMIT $1"))
            .bind(n as i64)
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(|r| {
                Ok(Inspection {
                    identity: Identity {
                        message_id: r.try_get("message_id")?,
                        logical_id: r.try_get("logical_message_id")?,
                        kind: r.try_get("message_type")?,
                        source: r.try_get("source_service")?,
                        route: r.try_get("subject")?,
                        version: r.try_get::<i32, _>("schema_version")?.try_into()?,
                        correlation_id: r.try_get("correlation_id")?,
                        causation_id: r.try_get("causation_id")?,
                        replay_id: None,
                    },
                    payload_hash: r
                        .try_get::<Vec<u8>, _>("payload_hash")?
                        .try_into()
                        .map_err(|_| "invalid digest")?,
                    ordering_key: r.try_get("ordering_key")?,
                    state: r.try_get("state")?,
                    attempts: r.try_get::<i32, _>("attempts")?.try_into()?,
                    poisoned: r.try_get("poisoned")?,
                    owner: r.try_get("lease_owner")?,
                    last_code: r.try_get("last_safe_error_code")?,
                    received_at: r.try_get("received_at")?,
                    redrives: r.try_get::<i32, _>("redrive_count")?.try_into()?,
                    result: result(r)?,
                    published_at: r.try_get("result_published_at")?,
                })
            })
            .collect()
    }
    async fn counts(&self) -> Result<Gauges, BoxError> {
        let rows = sqlx::query(&self.sql(
            "SELECT message_type, state, count(*) AS total, count(*) FILTER(WHERE poisoned) AS
                poisons, count(*) FILTER(WHERE state IN ('running', 'received') AND
                NOT poisoned AND (lease_owner IS NULL OR
                lease_expires_at<clock_timestamp())) AS expired, extract(epoch
            FROM clock_timestamp()-min(received_at) FILTER(WHERE state='running' AND NOT poisoned
                AND delivery_count>attempts))::float8 AS age
            FROM @rows
            GROUP BY message_type, state",
        ))
        .fetch_all(&self.pool)
        .await?;
        let mut g = Gauges {
            states: vec![],
            poisoned: vec![],
            oldest_pending: vec![],
            expired_leases: 0,
        };
        let mut totals = std::collections::BTreeMap::new();
        for r in rows {
            let kind: String = r.try_get("message_type")?;
            g.expired_leases += r.try_get::<i64, _>("expired")? as u64;
            let n = r.try_get::<i64, _>("poisons")?;
            if n > 0 {
                *totals.entry(kind.clone()).or_default() += n as u64
            }
            if let Some(age) = r.try_get::<Option<f64>, _>("age")? {
                g.oldest_pending
                    .push((kind.clone(), Duration::try_from_secs_f64(age.max(0.))?))
            }
            g.states.push(StateCount {
                kind,
                state: r.try_get("state")?,
                count: r.try_get::<i64, _>("total")? as u64,
            });
        }
        g.poisoned = totals.into_iter().collect();
        Ok(g)
    }
}
