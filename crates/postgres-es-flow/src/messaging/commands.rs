use chrono::{DateTime, Utc};
use cqrs_es_flow::{
    FlowError,
    messaging::{BoxError, recoverable::*},
};
use sqlx::{PgConnection, PgPool, Row, postgres::PgRow};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

#[derive(Clone, Copy)]
struct SweepPass {
    after: (DateTime<Utc>, Uuid),
    upper: (DateTime<Utc>, Uuid),
}

/// Recoverable commands on validated application or managed tables.
#[derive(Clone)]
pub struct Commands {
    pool: PgPool,
    table: String,
    violations: String,
    json: bool,
    sweep_pass: Arc<Mutex<Option<SweepPass>>>,
}

fn identifier(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && !name.as_bytes()[0].is_ascii_digit()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'_' || byte.is_ascii_digit())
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
            sweep_pass: Arc::new(Mutex::new(None)),
        })
    }

    pub(super) async fn verify_tables(
        conn: &mut PgConnection,
        table: &str,
        violations: &str,
    ) -> Result<(), FlowError> {
        let valid: bool = sqlx::query_scalar(include_str!("verify_commands.sql"))
            .bind(table)
            .bind(violations)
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

fn result(row: &PgRow) -> Result<Option<StoredResult>, BoxError> {
    let state = match row.try_get::<&str, _>("state")? {
        "completed" => Terminal::Completed,
        "failed" => Terminal::Failed,
        "expired" => Terminal::Expired,
        "rejected" => Terminal::Rejected,
        "running" | "received" => return Ok(None),
        _ => return Err("unknown command state".into()),
    };
    let bytes = if let Ok(bytes) = row.try_get::<Vec<u8>, _>("result_envelope") {
        bytes
    } else {
        serde_json::to_vec(&row.try_get::<serde_json::Value, _>("result_envelope")?)?
    };
    Ok(Some(StoredResult {
        message_id: row.try_get("message_id")?,
        result_id: row.try_get("result_logical_id")?,
        route: row.try_get("result_subject")?,
        answer: Answer { state, bytes },
        completed_at: row.try_get("completed_at")?,
    }))
}

const FENCE: &str = " WHERE message_id=$1 AND lease_owner=$2 AND state='running' AND NOT poisoned AND lease_expires_at>clock_timestamp()";

fn written(rows: u64) -> Write {
    if rows == 1 {
        Write::Applied
    } else {
        Write::Lost
    }
}

impl CommandStore for Commands {
    type Connection = PgConnection;

    async fn claim(&self, claim: &Claim) -> Result<Decision, BoxError> {
        if claim.limit == 0 {
            return Err("claim limit must be positive".into());
        }
        let limit = i32::try_from(claim.limit)?;
        let identity = &claim.identity;
        let ttl_secs = claim.ttl.as_secs_f64();
        let inserted = sqlx::query(&self.sql(
            "INSERT INTO @rows(message_id, logical_message_id, message_type, schema_version,
                subject, payload_hash, command_hash, business_idempotency_key,
                source_service, ordering_key, correlation_id, causation_id,
                result_subject, state, attempts, delivery_count, lease_owner,
                lease_expires_at, started_at)
            VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
                'running', 1, 1, $14, clock_timestamp() + make_interval(secs => $15),
                clock_timestamp())
            ON CONFLICT DO NOTHING",
        ))
        .bind(identity.message_id)
        .bind(identity.logical_id)
        .bind(&identity.kind)
        .bind(i32::from(identity.version))
        .bind(&identity.route)
        .bind(claim.payload_hash.as_slice())
        .bind(claim.command_hash.as_slice())
        .bind(&claim.business_key)
        .bind(&identity.source)
        .bind(&claim.ordering_key)
        .bind(identity.correlation_id)
        .bind(identity.causation_id)
        .bind(claim.result_route)
        .bind(claim.owner)
        .bind(ttl_secs)
        .execute(&self.pool)
        .await?;
        if inserted.rows_affected() == 1 {
            return Ok(Decision::Run(Attempt {
                lease: Lease {
                    message_id: identity.message_id,
                    owner: claim.owner,
                },
                attempt: 1,
                limit: claim.limit,
                delivery_count: 1,
            }));
        }

        let mut tx = self.pool.begin().await?;
        let existing = sqlx::query(&self.sql(
            "SELECT *
            FROM @rows
            WHERE message_id=$1 OR (message_type=$2 AND business_idempotency_key=$3)
            ORDER BY (message_id=$1) DESC
            LIMIT 1 FOR UPDATE",
        ))
        .bind(identity.message_id)
        .bind(&identity.kind)
        .bind(&claim.business_key)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = existing else {
            return Ok(Decision::Defer);
        };
        let same = row.try_get::<Uuid, _>("message_id")? == identity.message_id;
        let stored_hash = row.try_get::<Vec<u8>, _>("payload_hash")?;
        let conflict = if same {
            stored_hash != claim.payload_hash
        } else {
            row.try_get::<Vec<u8>, _>("command_hash")? != claim.command_hash
                || row.try_get::<&str, _>("source_service")? != identity.source
                || row.try_get::<&str, _>("subject")? != identity.route
                || row.try_get::<i32, _>("schema_version")? != i32::from(identity.version)
        };
        let decision = if conflict {
            sqlx::query(&self.sql(
                "INSERT INTO @violations(violation_kind, message_id, message_type, subject,
                source_service, stored_payload_hash, observed_payload_hash)
            VALUES('payload_hash_mismatch', $1, $2, $3, $4, $5, $6)",
            ))
            .bind(identity.message_id)
            .bind(&identity.kind)
            .bind(&identity.route)
            .bind(&identity.source)
            .bind(stored_hash)
            .bind(claim.payload_hash.as_slice())
            .execute(&mut *tx)
            .await?;
            Decision::Conflict
        } else if row.try_get("poisoned")? {
            Decision::Poisoned
        } else if let Some(answer) = result(&row)? {
            Decision::Replay(
                answer,
                row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("result_published_at")?
                    .is_some(),
            )
        } else if !same {
            Decision::Defer
        } else {
            let reclaimed: Option<(i32, i32, bool)> = sqlx::query_as(&self.sql(
                "UPDATE @rows
                SET state = CASE WHEN attempts >= $4 THEN state ELSE 'running' END,
                    attempts = CASE WHEN attempts >= $4 THEN attempts ELSE attempts + 1 END,
                    delivery_count = CASE
                        WHEN attempts >= $4 THEN delivery_count
                        ELSE delivery_count + 1
                    END,
                    lease_owner = CASE WHEN attempts >= $4 THEN NULL ELSE $2 END,
                    lease_expires_at = CASE
                        WHEN attempts >= $4 THEN NULL
                        ELSE clock_timestamp() + make_interval(secs => $3)
                    END,
                    started_at = CASE
                        WHEN attempts >= $4 THEN started_at
                        ELSE coalesce(started_at, clock_timestamp())
                    END,
                    next_attempt_at = NULL,
                    poisoned = attempts >= $4,
                    last_safe_error_code = CASE
                        WHEN attempts >= $4 THEN 'lease_exhausted'
                        ELSE NULL
                    END,
                    updated_at = clock_timestamp()
                WHERE message_id = $1
                  AND NOT poisoned
                  AND (lease_owner IS NULL OR lease_expires_at <= clock_timestamp())
                  AND (next_attempt_at IS NULL OR next_attempt_at <= clock_timestamp())
                RETURNING attempts, delivery_count, poisoned",
            ))
            .bind(identity.message_id)
            .bind(claim.owner)
            .bind(ttl_secs)
            .bind(limit)
            .fetch_optional(&mut *tx)
            .await?;
            match reclaimed {
                None => Decision::Defer,
                Some((_, _, true)) => Decision::Poisoned,
                Some((attempt, delivery_count, false)) => Decision::Run(Attempt {
                    lease: Lease {
                        message_id: identity.message_id,
                        owner: claim.owner,
                    },
                    limit: claim.limit,
                    attempt: attempt.try_into()?,
                    delivery_count: delivery_count.try_into()?,
                }),
            }
        };
        tx.commit().await?;
        Ok(decision)
    }

    async fn renew(&self, lease: Lease, ttl: Duration) -> Result<Write, BoxError> {
        Ok(written(
            sqlx::query(
                &(self.sql(
                    "UPDATE @rows
            SET lease_expires_at=clock_timestamp()+make_interval(secs=>$3),
                updated_at=clock_timestamp()",
                ) + FENCE),
            )
            .bind(lease.message_id)
            .bind(lease.owner)
            .bind(ttl.as_secs_f64())
            .execute(&self.pool)
            .await?
            .rows_affected(),
        ))
    }

    async fn finalize(
        &self,
        conn: &mut PgConnection,
        lease: Lease,
        result_id: Uuid,
        answer: &Answer,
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
                .bind(lease.message_id)
                .bind(lease.owner)
                .bind(answer.state.as_str())
                .bind(result_id)
                .bind(&answer.bytes)
                .execute(conn)
                .await?
                .rows_affected(),
        ))
    }

    async fn commit(
        &self,
        lease: Lease,
        result_id: Uuid,
        answer: &Answer,
    ) -> Result<Write, BoxError> {
        let mut tx = self.pool.begin().await?;
        let outcome = self.finalize(&mut tx, lease, result_id, answer).await?;
        tx.commit().await?;
        Ok(outcome)
    }

    async fn release(&self, lease: Lease, delay: Duration) -> Result<Write, BoxError> {
        Ok(written(
            sqlx::query(
                &(self.sql(
                    "UPDATE @rows
            SET attempts=0, lease_owner=NULL, lease_expires_at=NULL, last_safe_error_code=NULL,
                next_attempt_at=clock_timestamp()+make_interval(secs=>$3),
                updated_at=clock_timestamp()",
                ) + FENCE),
            )
            .bind(lease.message_id)
            .bind(lease.owner)
            .bind(delay.as_secs_f64())
            .execute(&self.pool)
            .await?
            .rows_affected(),
        ))
    }

    async fn fail(
        &self,
        lease: Lease,
        code: &'static str,
        delay: Duration,
        limit: u32,
    ) -> Result<Write, BoxError> {
        let poisoned: Option<bool> = sqlx::query_scalar(
            &(self.sql(
                "UPDATE @rows
            SET lease_owner=NULL, lease_expires_at=NULL, last_safe_error_code=$3,
                next_attempt_at=clock_timestamp()+make_interval(secs=>$4),
                poisoned=attempts >= $5, updated_at=clock_timestamp()",
            ) + FENCE
                + " RETURNING poisoned"),
        )
        .bind(lease.message_id)
        .bind(lease.owner)
        .bind(code)
        .bind(delay.as_secs_f64())
        .bind(i32::try_from(limit)?)
        .fetch_optional(&self.pool)
        .await?;
        Ok(match poisoned {
            None => Write::Lost,
            Some(false) => Write::Applied,
            Some(true) => Write::Poisoned,
        })
    }

    async fn sweep(&self, limit: u32) -> Result<Vec<StoredResult>, BoxError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let pass = *self
            .sweep_pass
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (rows, upper) = if let Some(pass) = pass {
            let page = sqlx::query(&self.sql(
                "SELECT *
                FROM @rows
                WHERE state IN ('completed', 'rejected', 'expired', 'failed')
                  AND result_envelope IS NOT NULL
                  AND completed_at IS NOT NULL
                  AND result_published_at IS NULL
                  AND (completed_at, message_id) > ($1, $2)
                  AND (completed_at, message_id) <= ($3, $4)
                ORDER BY completed_at, message_id
                LIMIT $5",
            ))
            .bind(pass.after.0)
            .bind(pass.after.1)
            .bind(pass.upper.0)
            .bind(pass.upper.1)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
            if !page.is_empty() {
                (page, pass.upper)
            } else {
                let Some(upper): Option<(DateTime<Utc>, Uuid)> = sqlx::query_as(&self.sql(
                    "SELECT completed_at, message_id
                    FROM @rows
                    WHERE state IN ('completed', 'rejected', 'expired', 'failed')
                      AND result_envelope IS NOT NULL
                      AND completed_at IS NOT NULL
                      AND result_published_at IS NULL
                    ORDER BY completed_at DESC, message_id DESC
                    LIMIT 1",
                ))
                .fetch_optional(&self.pool)
                .await?
                else {
                    *self
                        .sweep_pass
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
                    return Ok(Vec::new());
                };
                let page = sqlx::query(&self.sql(
                    "SELECT *
                    FROM @rows
                    WHERE state IN ('completed', 'rejected', 'expired', 'failed')
                      AND result_envelope IS NOT NULL
                      AND completed_at IS NOT NULL
                      AND result_published_at IS NULL
                      AND (completed_at, message_id) <= ($1, $2)
                    ORDER BY completed_at, message_id
                    LIMIT $3",
                ))
                .bind(upper.0)
                .bind(upper.1)
                .bind(i64::from(limit))
                .fetch_all(&self.pool)
                .await?;
                (page, upper)
            }
        } else {
            let Some(upper): Option<(DateTime<Utc>, Uuid)> = sqlx::query_as(&self.sql(
                "SELECT completed_at, message_id
                FROM @rows
                WHERE state IN ('completed', 'rejected', 'expired', 'failed')
                  AND result_envelope IS NOT NULL
                  AND completed_at IS NOT NULL
                  AND result_published_at IS NULL
                ORDER BY completed_at DESC, message_id DESC
                LIMIT 1",
            ))
            .fetch_optional(&self.pool)
            .await?
            else {
                return Ok(Vec::new());
            };
            let page = sqlx::query(&self.sql(
                "SELECT *
                FROM @rows
                WHERE state IN ('completed', 'rejected', 'expired', 'failed')
                  AND result_envelope IS NOT NULL
                  AND completed_at IS NOT NULL
                  AND result_published_at IS NULL
                  AND (completed_at, message_id) <= ($1, $2)
                ORDER BY completed_at, message_id
                LIMIT $3",
            ))
            .bind(upper.0)
            .bind(upper.1)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
            (page, upper)
        };
        let results: Vec<StoredResult> = rows
            .iter()
            .map(|row| result(row)?.ok_or_else(|| "missing result".into()))
            .collect::<Result<_, BoxError>>()?;
        let next_pass = results
            .last()
            .map(|item| (item.completed_at, item.message_id))
            .filter(|last| results.len() == limit as usize && *last < upper)
            .map(|after| SweepPass { after, upper });
        *self
            .sweep_pass
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = next_pass;
        Ok(results)
    }

    async fn published(&self, message_id: Uuid) -> Result<(), BoxError> {
        sqlx::query(&self.sql(
            "UPDATE @rows
            SET result_published_at=clock_timestamp(), updated_at=clock_timestamp()
            WHERE message_id=$1 AND result_envelope IS NOT NULL AND result_published_at IS NULL",
        ))
        .bind(message_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn poisoned(
        &self,
        message_id: Uuid,
        payload_hash: [u8; 32],
    ) -> Result<Option<String>, BoxError> {
        Ok(sqlx::query_scalar(&self.sql(
            "SELECT coalesce(last_safe_error_code, 'lease_exhausted')
            FROM @rows
            WHERE message_id=$1 AND payload_hash=$2 AND poisoned",
        ))
        .bind(message_id)
        .bind(payload_hash.as_slice())
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn redrive(
        &self,
        message_id: Uuid,
        payload_hash: [u8; 32],
        expected_code: &str,
        expected_generation: u32,
    ) -> Result<bool, BoxError> {
        let generation = i32::try_from(expected_generation)?;
        if generation.checked_add(1).is_none() {
            return Err("generation exhausted".into());
        }
        Ok(sqlx::query(&self.sql(
            "UPDATE @rows
            SET poisoned=false, attempts=0, redrive_count=redrive_count+1,
                last_safe_error_code=NULL, lease_owner=NULL, lease_expires_at=NULL,
                next_attempt_at=NULL, updated_at=clock_timestamp()
            WHERE message_id=$1
              AND payload_hash=$2
              AND coalesce(last_safe_error_code, 'lease_exhausted')=$3
              AND redrive_count=$4
              AND poisoned
              AND state IN ('running', 'received')",
        ))
        .bind(message_id)
        .bind(payload_hash.as_slice())
        .bind(expected_code)
        .bind(generation)
        .execute(&self.pool)
        .await?
        .rows_affected()
            == 1)
    }

    async fn recovery(
        &self,
        message_id: Uuid,
        payload_hash: [u8; 32],
    ) -> Result<Recovery, BoxError> {
        let Some(row) = sqlx::query(&self.sql(
            "SELECT *, coalesce(lease_owner IS NOT NULL AND lease_expires_at>clock_timestamp(),
                false) AS busy
            FROM @rows
            WHERE message_id=$1",
        ))
        .bind(message_id)
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(Recovery::Missing);
        };
        if row.try_get::<Vec<u8>, _>("payload_hash")? != payload_hash {
            return Err("archive identity mismatch".into());
        }
        if row.try_get("poisoned")? {
            return Ok(Recovery::Ready(
                row.try_get("subject")?,
                row.try_get::<i32, _>("redrive_count")?.try_into()?,
                Some(
                    row.try_get::<Option<String>, _>("last_safe_error_code")?
                        .unwrap_or_else(|| "lease_exhausted".into()),
                ),
            ));
        }
        if row.try_get("busy")? {
            return Ok(Recovery::Busy);
        }
        Ok(Recovery::Ready(
            row.try_get("subject")?,
            row.try_get::<i32, _>("redrive_count")?.try_into()?,
            None,
        ))
    }

    async fn inspect(&self, limit: u32) -> Result<Vec<Inspection>, BoxError> {
        sqlx::query(&self.sql("SELECT * FROM @rows ORDER BY received_at DESC,message_id LIMIT $1"))
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(|row| {
                Ok(Inspection {
                    identity: Identity {
                        message_id: row.try_get("message_id")?,
                        logical_id: row.try_get("logical_message_id")?,
                        kind: row.try_get("message_type")?,
                        source: row.try_get("source_service")?,
                        route: row.try_get("subject")?,
                        version: row.try_get::<i32, _>("schema_version")?.try_into()?,
                        correlation_id: row.try_get("correlation_id")?,
                        causation_id: row.try_get("causation_id")?,
                        replay_id: None,
                    },
                    payload_hash: row
                        .try_get::<Vec<u8>, _>("payload_hash")?
                        .try_into()
                        .map_err(|_| "invalid digest")?,
                    ordering_key: row.try_get("ordering_key")?,
                    state: row.try_get("state")?,
                    attempts: row.try_get::<i32, _>("attempts")?.try_into()?,
                    poisoned: row.try_get("poisoned")?,
                    owner: row.try_get("lease_owner")?,
                    last_code: row.try_get("last_safe_error_code")?,
                    received_at: row.try_get("received_at")?,
                    redrives: row.try_get::<i32, _>("redrive_count")?.try_into()?,
                    result: result(row)?,
                    published_at: row.try_get("result_published_at")?,
                })
            })
            .collect()
    }

    async fn counts(&self) -> Result<Gauges, BoxError> {
        let rows = sqlx::query(&self.sql(
            "SELECT message_type,
                    state,
                    count(*) AS total,
                    count(*) FILTER (WHERE poisoned) AS poisons,
                    count(*) FILTER (
                        WHERE state IN ('running', 'received')
                          AND NOT poisoned
                          AND (lease_owner IS NULL OR lease_expires_at <= clock_timestamp())
                          AND (next_attempt_at IS NULL OR next_attempt_at <= clock_timestamp())
                    ) AS expired,
                    extract(epoch FROM clock_timestamp() - min(received_at) FILTER (
                        WHERE state = 'running' AND NOT poisoned AND delivery_count > attempts
                    ))::float8 AS age
             FROM @rows
             GROUP BY message_type, state",
        ))
        .fetch_all(&self.pool)
        .await?;
        let mut gauges = Gauges {
            states: Vec::new(),
            poisoned: Vec::new(),
            oldest_pending: Vec::new(),
            expired_leases: 0,
        };
        let mut poison_totals: BTreeMap<String, u64> = BTreeMap::new();
        for row in rows {
            let kind: String = row.try_get("message_type")?;
            gauges.expired_leases += row.try_get::<i64, _>("expired")? as u64;
            let poisoned_count = row.try_get::<i64, _>("poisons")?;
            if poisoned_count > 0 {
                *poison_totals.entry(kind.clone()).or_default() += poisoned_count as u64;
            }
            if let Some(age) = row.try_get::<Option<f64>, _>("age")? {
                gauges
                    .oldest_pending
                    .push((kind.clone(), Duration::try_from_secs_f64(age.max(0.0))?));
            }
            gauges.states.push(StateCount {
                kind,
                state: row.try_get("state")?,
                count: row.try_get::<i64, _>("total")? as u64,
            });
        }
        gauges.poisoned = poison_totals.into_iter().collect();
        Ok(gauges)
    }
}
