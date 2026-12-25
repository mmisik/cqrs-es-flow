//! Read-only inspection of the migration ledger and capture installation.

use crate::install::{capture_args, parse_table_name};
use crate::{CaptureOptions, MIGRATIONS, schema};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

/// A discrepancy between this build and the installed schema.
///
/// Display messages do not include table names, options, database messages, or SQL text.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SchemaDrift {
    /// The migration ledger does not exist.
    #[error("flow migration ledger is missing")]
    LedgerMissing,
    /// A shipped migration has no ledger row.
    #[error("flow migration {version} is missing")]
    MigrationMissing {
        /// Missing version.
        version: i64,
    },
    /// A ledger row refers to an unknown migration.
    #[error("flow migration {version} is unknown")]
    MigrationUnknown {
        /// Unknown version.
        version: i64,
    },
    /// A ledger checksum differs from this build's script.
    #[error("flow migration {version} checksum differs")]
    ChecksumMismatch {
        /// Changed version.
        version: i64,
    },
    /// The checkpoint routing format or routing function is missing.
    #[error("projection routing schema is missing or invalid")]
    ProjectionRouting,
    /// A partition index, progress row or ownership column is missing.
    #[error("partition delivery schema is missing or incomplete")]
    PartitionDelivery,
    /// Unsupported partition key, incomplete tree, unsafe leaf privileges or capture drift.
    #[error("invalid stream partition layout")]
    StreamPartitions,
    /// The log must retain both global unique keys on an ordinary table.
    #[error("partitioned flow log is unsupported")]
    PartitionedLog,
    /// The events relation is absent.
    #[error("events table is missing")]
    EventsTableMissing {
        /// Requested table.
        table: String,
    },
    /// The capture trigger is absent or has the wrong definition.
    #[error("capture trigger is missing or invalid")]
    CaptureTriggerMissing {
        /// Requested table.
        table: String,
    },
    /// The capture trigger will not fire in ordinary sessions.
    #[error("capture trigger is disabled for ordinary sessions")]
    CaptureTriggerDisabled {
        /// Requested table.
        table: String,
        /// Trigger firing mode.
        tgenabled: char,
    },
    /// Installed trigger arguments do not match the requested options.
    #[error("capture options differ")]
    CaptureOptionsDiffer {
        /// Requested table.
        table: String,
        /// Required options.
        expected: Vec<String>,
        /// Installed options.
        installed: Vec<String>,
    },
    /// The truncate trigger is absent, inactive, or has the wrong definition.
    #[error("truncate trigger is missing or inactive")]
    TruncateTriggerMissing {
        /// Requested table.
        table: String,
    },
    /// The restore guard is absent, inactive, or has the wrong definition.
    #[error("restore guard is missing or inactive")]
    RestoreGuardMissing,
    /// The table has no registration row.
    #[error("events table is not registered")]
    NotRegistered {
        /// Requested table.
        table: String,
    },
    /// A database or input error; inspect the source separately for diagnostics.
    #[error("schema inspection failed")]
    Storage(#[source] sqlx::Error),
}

/// One migration ledger row.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SchemaMigrationStatus {
    /// Migration version.
    pub version: i64,
    /// Recorded migration description.
    pub description: String,
    /// Recorded script checksum.
    pub checksum: Vec<u8>,
    /// Time the migration was applied.
    pub applied_at: chrono::DateTime<chrono::Utc>,
}

/// Observed installation. `None` means the object needed to inspect that field is absent.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SchemaStatus {
    /// Ledger rows, or `None` when the ledger is absent.
    pub ledger: Option<Vec<SchemaMigrationStatus>>,
    /// Whether the requested events table exists.
    pub events_table_exists: bool,
    /// Whether the status helper is installed.
    pub helper_exists: bool,
    /// Capture mode (`O`, `A`, `D`, or `R`); `None` also means missing or invalid.
    pub capture_enabled: Option<char>,
    /// Installed trigger arguments, unavailable without a valid trigger and helper.
    pub capture_options: Option<Vec<String>>,
    /// Whether a valid and active truncate trigger exists; unavailable without the helper.
    pub truncate_trigger: Option<bool>,
    /// Whether the events table is registered; unavailable without the helper.
    pub registered: Option<bool>,
    /// Whether a valid and active restore guard exists.
    pub restore_guard: bool,
}

async fn inspect(conn: &mut PgConnection, events_table: &str) -> Result<SchemaStatus, sqlx::Error> {
    let (schema_name, table) = parse_table_name(events_table)
        .map_err(|_| sqlx::Error::Protocol("invalid events table identifier".into()))?;
    let ledger_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('flow_schema_migrations') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await?;
    let ledger = if ledger_exists {
        let rows: Vec<(i64, String, Vec<u8>, chrono::DateTime<chrono::Utc>)> = sqlx::query_as(
            "SELECT version, description, checksum, applied_at
               FROM flow_schema_migrations ORDER BY version",
        )
        .fetch_all(&mut *conn)
        .await?;
        Some(
            rows.into_iter()
                .map(
                    |(version, description, checksum, applied_at)| SchemaMigrationStatus {
                        version,
                        description,
                        checksum,
                        applied_at,
                    },
                )
                .collect(),
        )
    } else {
        None
    };
    let (rel, helper): (Option<i64>, bool) = sqlx::query_as(
        "SELECT (SELECT c.oid::bigint
                   FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = coalesce($1, current_schema())
                    AND c.relname = $2 AND c.relkind IN ('r', 'p')),
                to_regprocedure('flow_capture_status(regclass)') IS NOT NULL",
    )
    .bind(schema_name)
    .bind(table)
    .fetch_one(&mut *conn)
    .await?;
    let guard: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_trigger t
                        WHERE t.tgrelid = to_regclass('flow_log')
                          AND t.tgname = 'flow_log_refuse_restored'
                          AND NOT t.tgisinternal AND t.tgtype = 6
                          AND t.tgfoid = to_regprocedure('flow_log_refuse_restored()')
                          AND t.tgenabled IN ('O', 'A'))",
    )
    .fetch_one(&mut *conn)
    .await?;
    let mut result = SchemaStatus {
        ledger,
        events_table_exists: rel.is_some(),
        helper_exists: helper,
        capture_enabled: None,
        capture_options: None,
        truncate_trigger: None,
        registered: None,
        restore_guard: guard,
    };
    if let Some(rel) = rel.filter(|_| helper) {
        let (enabled, options, truncate, registered): (
            Option<String>,
            Option<Vec<String>>,
            bool,
            bool,
        ) = sqlx::query_as(
            "SELECT enabled::text, options, truncate_trigger, registered
               FROM flow_capture_status($1::bigint::oid::regclass)",
        )
        .bind(rel)
        .fetch_one(&mut *conn)
        .await?;
        result.capture_enabled = enabled.and_then(|s| s.chars().next());
        result.capture_options = options;
        result.truncate_trigger = Some(truncate);
        result.registered = Some(registered);
    }
    Ok(result)
}

async fn begin_read_only(pool: &PgPool) -> Result<Transaction<'_, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// Inspect the installation in a single read-only repeatable-read transaction.
///
/// Missing ledger, relation, registry or helper are represented in the report. If the
/// helper is absent, capture details are unavailable. An invalid table name is a protocol error.
pub async fn status(pool: &PgPool, events_table: &str) -> Result<SchemaStatus, sqlx::Error> {
    let mut tx = begin_read_only(pool).await?;
    let result = inspect(&mut tx, events_table).await?;
    tx.commit().await?;
    Ok(result)
}

/// Check migrations and capture installation using only reads in one repeatable-read transaction.
///
/// `O` and `A` fire in ordinary sessions; `D` is disabled and `R` fires only in replica mode.
/// `backfill` is a one-time installation operation, not a persisted trigger option, and is ignored.
/// Invalid table names and missing inspection helpers are reported as storage errors.
pub async fn verify(
    pool: &PgPool,
    events_table: &str,
    options: CaptureOptions,
) -> Result<(), SchemaDrift> {
    let mut tx = begin_read_only(pool).await.map_err(SchemaDrift::Storage)?;
    verify_in_transaction(&mut tx, events_table, options).await?;
    tx.commit().await.map_err(SchemaDrift::Storage)?;
    Ok(())
}

async fn verify_in_transaction(
    conn: &mut PgConnection,
    events_table: &str,
    options: CaptureOptions,
) -> Result<(), SchemaDrift> {
    let observed = inspect(&mut *conn, events_table)
        .await
        .map_err(SchemaDrift::Storage)?;
    let ledger = observed.ledger.ok_or(SchemaDrift::LedgerMissing)?;
    for row in &ledger {
        if !MIGRATIONS.iter().any(|m| m.version == row.version) {
            return Err(SchemaDrift::MigrationUnknown {
                version: row.version,
            });
        }
    }
    for migration in MIGRATIONS {
        let row = ledger
            .iter()
            .find(|r| r.version == migration.version)
            .ok_or(SchemaDrift::MigrationMissing {
                version: migration.version,
            })?;
        if row.checksum
            != schema::checksum(&mut *conn, migration.sql)
                .await
                .map_err(SchemaDrift::Storage)?
        {
            return Err(SchemaDrift::ChecksumMismatch {
                version: migration.version,
            });
        }
    }
    let routing: bool = sqlx::query_scalar(
        "SELECT to_regprocedure('flow_partition_v1(text,text,integer)') IS NOT NULL
            AND EXISTS (SELECT FROM pg_constraint WHERE conrelid=to_regclass('flow_checkpoints')
                AND conname='flow_projection_routing' AND convalidated)
            AND EXISTS (SELECT FROM pg_constraint WHERE conrelid=to_regclass('flow_checkpoints')
                AND conname='flow_projection_definition' AND convalidated)
            AND EXISTS (SELECT FROM pg_index i JOIN pg_attribute a
                ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
                WHERE i.indrelid=to_regclass('flow_projection_generations')
                  AND i.indexrelid=to_regclass('flow_one_active_projection')
                  AND i.indisvalid AND i.indisunique AND i.indnkeyatts=1
                  AND a.attname='logical_name'
                  AND pg_get_expr(i.indpred,i.indrelid)='(active_epoch IS NOT NULL)')
            AND (SELECT count(*) FROM pg_attribute WHERE attrelid=to_regclass('flow_checkpoints')
                AND NOT attisdropped AND (attname,atttypid) IN (
                ('partition_count','integer'::regtype), ('routing_version','integer'::regtype),
                ('generation','bigint'::regtype), ('source_type','text'::regtype), ('view_table','text'::regtype),
                ('projection_revision','bigint'::regtype), ('event_types','text[]'::regtype)))=7",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(SchemaDrift::Storage)?;
    if !routing {
        return Err(SchemaDrift::ProjectionRouting);
    }
    let installed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM pg_constraint WHERE conrelid=to_regclass('flow_checkpoints')
            AND conname='flow_partition_key' AND convalidated)
            AND EXISTS(SELECT FROM pg_constraint WHERE conrelid=to_regclass('flow_view_rows')
            AND conname='flow_partition_owner' AND convalidated)
            AND EXISTS(SELECT FROM pg_attribute WHERE attrelid=to_regclass('flow_checkpoints')
            AND attname='partitions_ready' AND NOT attisdropped) AND to_regclass('flow_partition_health') IS NOT NULL
            AND to_regprocedure('flow_complete_partitions(integer[],integer)') IS NOT NULL
            AND EXISTS (SELECT FROM pg_constraint k JOIN pg_index i ON i.indexrelid=k.conindid
                WHERE k.conrelid='flow_checkpoints'::regclass AND k.contype='u'
                AND k.convalidated AND NOT k.condeferrable AND i.indisvalid
                AND ARRAY(SELECT attname::text FROM unnest(k.conkey) WITH ORDINALITY u(num,ord)
                    JOIN pg_attribute ON attrelid=k.conrelid AND attnum=num ORDER BY ord)
                    = ARRAY['projection_name','projection_generation','partition_id'])
            AND EXISTS (SELECT FROM pg_constraint k WHERE k.conrelid='flow_checkpoints'::regclass
                AND k.contype='f' AND k.confrelid=k.conrelid AND k.convalidated AND k.confmatchtype='f'
                AND ARRAY(SELECT attname::text FROM unnest(k.conkey) WITH ORDINALITY u(num,ord)
                    JOIN pg_attribute ON attrelid=k.conrelid AND attnum=num ORDER BY ord)
                    = ARRAY['projection_name','projection_generation']
                AND ARRAY(SELECT attname::text FROM unnest(k.confkey) WITH ORDINALITY u(num,ord)
                    JOIN pg_attribute ON attrelid=k.confrelid AND attnum=num ORDER BY ord)
                    = ARRAY['name','generation'])",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(SchemaDrift::Storage)?;
    if !installed {
        return Err(SchemaDrift::PartitionDelivery);
    }
    let counts: Vec<(i32, bool)> =
        sqlx::query_as("SELECT partition_count,complete FROM flow_partition_health")
            .fetch_all(&mut *conn)
            .await
            .map_err(SchemaDrift::Storage)?;
    for (count, complete) in counts {
        if !complete
            || !crate::partition::indexed(conn, count)
                .await
                .map_err(SchemaDrift::Storage)?
        {
            return Err(SchemaDrift::PartitionDelivery);
        }
    }
    let table = events_table.to_owned();
    if !observed.events_table_exists {
        return Err(SchemaDrift::EventsTableMissing { table });
    }
    if !stream_layout(conn, events_table, true)
        .await
        .map_err(SchemaDrift::Storage)?
    {
        return Err(SchemaDrift::StreamPartitions);
    }
    if !observed.helper_exists {
        return Err(SchemaDrift::Storage(sqlx::Error::Protocol(
            "capture inspection unavailable".into(),
        )));
    }
    let enabled = observed
        .capture_enabled
        .ok_or_else(|| SchemaDrift::CaptureTriggerMissing {
            table: table.clone(),
        })?;
    if !matches!(enabled, 'O' | 'A') {
        return Err(SchemaDrift::CaptureTriggerDisabled {
            table,
            tgenabled: enabled,
        });
    }
    let mut expected: Vec<String> = capture_args(options)
        .into_iter()
        .map(str::to_owned)
        .collect();
    let mut installed = observed.capture_options.unwrap_or_default();
    expected.sort();
    installed.sort();
    installed.dedup();
    if expected != installed {
        return Err(SchemaDrift::CaptureOptionsDiffer {
            table,
            expected,
            installed,
        });
    }
    if observed.truncate_trigger != Some(true) {
        return Err(SchemaDrift::TruncateTriggerMissing { table });
    }
    if sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT FROM pg_class WHERE oid=to_regclass('flow_log')
            AND (relkind='p' OR relispartition))",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(SchemaDrift::Storage)?
    {
        return Err(SchemaDrift::PartitionedLog);
    }
    if !observed.restore_guard {
        return Err(SchemaDrift::RestoreGuardMissing);
    }
    if observed.registered != Some(true) {
        return Err(SchemaDrift::NotRegistered { table });
    }
    Ok(())
}

/// Ordinary roots keep their existing checks. For hash roots require a flat,
/// complete set of equal-modulus leaves. PostgreSQL excludes overlapping
/// bounds, so counting distinct attached leaves proves full coverage.
/// Statement triggers only run via the parent. Reject independent leaf
/// write privileges, including column grants, and check row trigger clones.
pub(crate) async fn stream_layout(
    conn: &mut PgConnection,
    table: &str,
    events: bool,
) -> Result<bool, sqlx::Error> {
    let (schema, name) = parse_table_name(table)
        .map_err(|_| sqlx::Error::Protocol("invalid stream table".into()))?;
    sqlx::query_scalar(include_str!("stream_layout.sql"))
        .bind(schema)
        .bind(name)
        .bind(events)
        .fetch_one(conn)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn inspection_only_takes_access_share_relation_locks(pool: PgPool) {
        crate::migrate(&pool).await.unwrap();
        sqlx::query("CREATE TABLE events (id integer)")
            .execute(&pool)
            .await
            .unwrap();
        crate::install_capture(
            &pool,
            "events",
            CaptureOptions::default().with_backfill(false),
        )
        .await
        .unwrap();
        let mut tx = begin_read_only(&pool).await.unwrap();
        verify_in_transaction(&mut tx, "events", CaptureOptions::default())
            .await
            .unwrap();
        let modes: Vec<String> = sqlx::query_scalar("SELECT DISTINCT mode FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'relation'")
            .fetch_all(&mut *tx).await.unwrap();
        assert!(!modes.is_empty());
        assert!(
            modes.iter().all(|mode| mode == "AccessShareLock"),
            "{modes:?}"
        );
    }
}
