//! Optional PostgreSQL aggregate snapshot store, consumer-owned DDL, schema verifier, and
//! transaction-aware invalidation/replacement helpers.
//!
//! Enabled via the `snapshot` feature on `postgres-es-flow`.
//!
//! # Schema ownership
//!
//! Existing event-only consumers need no schema change and `0001_initial.sql` is untouched.
//! Opted-in consumers create their own snapshot table (default [`DEFAULT_SNAPSHOTS_TABLE`],
//! `"aggregate_snapshots"`, distinct from upstream `postgres-es`'s three-column `snapshots`
//! table) using [`SNAPSHOTS_DDL`] or [`snapshots_table_ddl`], and may verify it with
//! [`verify_snapshot_table`].
//!
//! # Grants, erasure, invalidation, and upgrades
//!
//! * **Grants:** the runtime database role needs `SELECT, INSERT, UPDATE, DELETE` on
//!   `aggregate_snapshots`, `SELECT, INSERT` on `events`, and `USAGE` on the target schema.
//!   Read-only schema inspection ([`verify_snapshot_table`]) needs only catalog/table metadata
//!   `SELECT` access and takes only `AccessShareLock`.
//! * **Erasure:** `flow_erase_aggregate` does not touch `aggregate_snapshots` so event-only
//!   databases need no snapshot table. Standalone SQL `DELETE FROM aggregate_snapshots` is
//!   **unsafe** under concurrent writers or snapshot rebuilders because deleting a non-existent row
//!   (such as below the snapshot interval) acquires no lock. Inside a Rust `READ COMMITTED`
//!   erasure transaction, you must **both** acquire the per-stream advisory lock first **and**
//!   delete the stream's snapshot row in the same transaction: either call
//!   [`discard_snapshot_in_transaction`] first (which locks the stream and deletes from
//!   `"aggregate_snapshots"`), or call [`lock_snapshot_stream_in_transaction`] first and
//!   explicitly `DELETE` the snapshot row (for custom snapshot tables), *before*
//!   `DELETE FROM events` and `postgres_es_flow::erase_aggregate`. Locking without deleting the
//!   snapshot row leaves erased aggregate state behind in storage.
//! * **In-place redaction & privacy replacement:** the commit integrity `tail_token` covers only
//!   tail events at `sequence > last_sequence`. Consequently, an in-place redaction of `events` at
//!   or before a cached snapshot's `last_sequence` will **not** fence out stale readers unless
//!   the redaction transaction also invalidates or rebuilds the snapshot. Inside a `READ
//!   COMMITTED` redaction transaction, either call [`discard_snapshot_in_transaction`] *before*
//!   updating `events`, or lock via [`discard_snapshot_in_transaction`] /
//!   [`lock_snapshot_stream_in_transaction`], update `events`, and call
//!   [`force_replace_snapshot_in_transaction`] in the **same transaction**. Readers without a
//!   cached snapshot are fenced by `tail_token` (`(sequence, xmin)`), and readers with a cached
//!   snapshot are fenced by the deleted or updated snapshot row (`xmin`).
//! * **Stream integrity & operating modes:** normal `load_aggregate` and `commit` paths
//!   verify stream bounds (`ORDER BY sequence DESC LIMIT 1` and `ORDER BY sequence ASC LIMIT 1`
//!   on `events_pkey`), snapshot boundary existence at `sequence = S` (either `S == head` or via
//!   an indexed primary-key lookup when `S < head`), and tail continuity (`sequence > S`) in
//!   `O(1 + tail)` index operations, avoiding `COUNT(*)` full-stream scans. This immediately
//!   detects non-positive sequences (`sequence <= 0`), missing initial prefixes (`min != 1`),
//!   truncated ends (`head < S`), missing snapshot boundary event `S`, and tail gaps (and checks
//!   `1..=head` whenever a cache miss falls back to full replay).
//!   - **Default differential mode (no guard trigger):** historical rows strictly inside `2..=S-1`
//!     covered by a valid cached snapshot are not re-scanned during normal commands; use
//!     [`PgSnapshotRepository::verify_stream_integrity`] or
//!     [`SnapshotEventStore::verify_stream_integrity`] (or `load_events`) for exhaustive `1..=head`
//!     audit checks.
//!   - **Guarded mode ([`install_snapshot_events_guard`]):** requires `READ COMMITTED` for event
//!     mutations. A row trigger locks each stream before insertion. Statement triggers invalidate
//!     stale snapshots after actual inserts, discard affected rows after updates and deletes,
//!     and clear the cache on truncate. Additionally, `load_aggregate` persistently invalidates rejected
//!     `MissAheadOfHead` / `MissCorruptState` / `MissIdentityMismatch` rows when running against a
//!     writable primary.
//! * **Transaction isolation:** all locked snapshot write and maintenance operations
//!   ([`PgSnapshotRepository`] commits, [`discard_snapshot_in_transaction`],
//!   [`force_replace_snapshot_in_transaction`], [`lock_snapshot_stream_in_transaction`]) require
//!   PostgreSQL `READ COMMITTED` isolation and reject `REPEATABLE READ` / `SERIALIZABLE`
//!   transactions, because waiting on `pg_advisory_xact_lock` under `REPEATABLE READ` retains a
//!   pre-erasure MVCC snapshot and could otherwise restore erased or redacted history. Read-only
//!   loads use `REPEATABLE READ READ ONLY` without locks.
//! * **Schema upgrades:** increment `#[snapshot(version = N)]` when the serialized aggregate
//!   layout changes incompatibly. Rows with older versions are treated as cache misses and
//!   repaired on the next eligible append (or discarded on sub-threshold appends).

use std::sync::Arc;

use cqrs_es::persist::{EventUpcaster, SerializedEvent};
use cqrs_es::{Aggregate, AggregateError, CqrsFramework, EventEnvelope, Query};
use cqrs_es_flow::FlowError;
use cqrs_es_flow_snapshot::{
    CommitRequest, ForceReplaceBuildError, FullStreamData, Snapshot, SnapshotEventStore,
    SnapshotLoadData, SnapshotRepoError, SnapshotRepository, SnapshotWrite, StoredSnapshot,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};

use crate::install::parse_table_name;

/// Default events table name (`"events"`).
pub const DEFAULT_EVENTS_TABLE: &str = "events";

/// Default consumer-owned snapshot table name (`"aggregate_snapshots"`), distinct from
/// upstream `postgres-es`'s three-column `snapshots` table.
pub const DEFAULT_SNAPSHOTS_TABLE: &str = "aggregate_snapshots";

/// Consumer-owned DDL for the default [`DEFAULT_SNAPSHOTS_TABLE`] (`aggregate_snapshots`) table.
pub const SNAPSHOTS_DDL: &str = "CREATE TABLE IF NOT EXISTS aggregate_snapshots
(
    aggregate_type text                                NOT NULL,
    aggregate_id   text                                NOT NULL,
    last_sequence  bigint CHECK (last_sequence >= 1)   NOT NULL,
    schema_version bigint CHECK (schema_version >= 1)  NOT NULL,
    state          jsonb                               NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
)";

/// Namespace key (`"FSNP"`) in PostgreSQL's 2-argument `(int4, int4)` advisory lock space,
/// isolating per-stream snapshot locks from 1-argument `bigint` locks (`MIGRATE_LOCK_KEY`,
/// `flowrbse`).
const SNAPSHOT_LOCK_NAMESPACE: i32 = 0x4653_4E50;

/// Type alias for a snapshot-aware [`SnapshotEventStore`] backed by PostgreSQL.
pub type PgSnapshotStore<A> = SnapshotEventStore<PgSnapshotRepository, A>;

/// Explicit typed store constructor for an opted-in aggregate (`A: Snapshot`) using the default
/// `"events"` and `"aggregate_snapshots"` tables.
pub fn pg_snapshot_store<A>(pool: PgPool) -> PgSnapshotStore<A>
where
    A: Aggregate + Snapshot + Serialize + DeserializeOwned + Send + Sync,
{
    SnapshotEventStore::new(PgSnapshotRepository::new(pool))
}

/// Explicit typed `CqrsFramework` constructor for an opted-in aggregate (`A: Snapshot`) using
/// the default `"events"` and `"aggregate_snapshots"` tables.
pub fn pg_snapshot_cqrs<A>(
    pool: PgPool,
    query_processor: Vec<Box<dyn Query<A>>>,
    services: A::Services,
) -> CqrsFramework<A, PgSnapshotStore<A>>
where
    A: Aggregate + Snapshot + Serialize + DeserializeOwned + Send + Sync,
    A::Event: Serialize + DeserializeOwned,
{
    CqrsFramework::new(pg_snapshot_store::<A>(pool), query_processor, services)
}

/// Returns consumer-owned `CREATE TABLE IF NOT EXISTS` DDL for `table` (plain `[schema.]table`
/// identifier).
///
/// # Errors
///
/// Returns [`FlowError::Invalid`] if `table` is not a plain unquoted `[schema.]table` identifier.
pub fn snapshots_table_ddl(table: &str) -> Result<String, FlowError> {
    let qualified = normalize_table_name(table)?;
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {qualified}
(
    aggregate_type text                                NOT NULL,
    aggregate_id   text                                NOT NULL,
    last_sequence  bigint CHECK (last_sequence >= 1)   NOT NULL,
    schema_version bigint CHECK (schema_version >= 1)  NOT NULL,
    state          jsonb                               NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
)"
    ))
}

fn normalize_table_name(name: &str) -> Result<String, FlowError> {
    let (schema, table) = parse_table_name(name)?;
    Ok(match schema {
        Some(schema) => format!("{schema}.{table}"),
        None => table,
    })
}

/// Discrepancy found by [`verify_snapshot_table`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SnapshotSchemaDrift {
    /// Unsupported or incomplete partition tree, or unsafe leaf privileges.
    #[error("invalid snapshot partition layout")]
    StreamPartitions,
    /// The snapshot table does not exist in the target schema.
    #[error("snapshot table `{table}` is missing")]
    TableMissing {
        /// Requested table.
        table: String,
    },
    /// A required column is missing from the snapshot table.
    #[error("snapshot table `{table}` is missing required column `{column}`")]
    MissingColumn {
        /// Requested table.
        table: String,
        /// Missing column name.
        column: String,
    },
    /// A required column has an unexpected PostgreSQL data type.
    #[error(
        "snapshot table `{table}` column `{column}` has type `{actual}`, expected `{expected}`"
    )]
    InvalidColumnType {
        /// Requested table.
        table: String,
        /// Column name.
        column: String,
        /// Expected formatted type name.
        expected: &'static str,
        /// Observed formatted type name.
        actual: String,
    },
    /// A required column allows `NULL` values.
    #[error("snapshot table `{table}` column `{column}` must be NOT NULL")]
    NullableColumn {
        /// Requested table.
        table: String,
        /// Column name.
        column: String,
    },
    /// The snapshot table has no primary key constraint.
    #[error("snapshot table `{table}` has no primary key")]
    PrimaryKeyMissing {
        /// Requested table.
        table: String,
    },
    /// The snapshot table's primary key does not match `(aggregate_type, aggregate_id)`.
    #[error(
        "snapshot table `{table}` has primary key ({actual:?}), expected [\"aggregate_type\", \"aggregate_id\"]"
    )]
    WrongPrimaryKey {
        /// Requested table.
        table: String,
        /// Observed primary key columns in constraint order.
        actual: Vec<String>,
    },
    /// The snapshot table's primary key is `DEFERRABLE`, which PostgreSQL rejects in `ON CONFLICT`.
    #[error("snapshot table `{table}` primary key must be NOT DEFERRABLE")]
    DeferrablePrimaryKey {
        /// Requested table.
        table: String,
    },
    /// A unique constraint/index eligible for `ON CONFLICT (aggregate_type, aggregate_id)` is
    /// `DEFERRABLE`, which PostgreSQL rejects in `ON CONFLICT`.
    #[error(
        "snapshot table `{table}` unique constraint/index `{constraint}` on {columns:?} must be NOT DEFERRABLE"
    )]
    DeferrableUniqueConstraint {
        /// Requested table.
        table: String,
        /// Constraint or index name.
        constraint: String,
        /// Indexed key columns in definition order.
        columns: Vec<String>,
    },
    /// A database or input validation failure.
    #[error("snapshot schema inspection failed")]
    Storage(#[source] sqlx::Error),
}

/// Observed metadata for a single column in [`SnapshotSchemaStatus`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SnapshotColumnStatus {
    /// Column name.
    pub name: String,
    /// Formatted PostgreSQL type (`format_type`).
    pub data_type: String,
    /// Whether `NOT NULL` is enforced.
    pub not_null: bool,
}

/// Observed state of a consumer-owned snapshot table.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SnapshotSchemaStatus {
    /// Whether the snapshot table exists.
    pub table_exists: bool,
    /// Observed columns (empty if the table does not exist).
    pub columns: Vec<SnapshotColumnStatus>,
    /// Primary key column names in order, or `None` if no primary key exists.
    pub primary_key: Option<Vec<String>>,
    /// Whether the primary key constraint is marked `DEFERRABLE`.
    pub primary_key_deferrable: bool,
    /// Names of additional non-PK deferrable unique constraints/indexes matching
    /// `(aggregate_type, aggregate_id)` (in any column order).
    pub deferrable_unique_constraints: Vec<String>,
}

async fn begin_read_only(pool: &PgPool) -> Result<Transaction<'_, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

async fn inspect_snapshot_table(
    conn: &mut PgConnection,
    table: &str,
) -> Result<SnapshotSchemaStatus, sqlx::Error> {
    let (schema_name, table_name) = parse_table_name(table)
        .map_err(|_| sqlx::Error::Protocol("invalid snapshot table identifier".into()))?;
    let rel_oid: Option<i64> = sqlx::query_scalar(
        "SELECT c.oid::bigint
           FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = coalesce($1, current_schema())
            AND c.relname = $2
            AND c.relkind IN ('r', 'p')",
    )
    .bind(schema_name)
    .bind(table_name)
    .fetch_optional(&mut *conn)
    .await?;

    let Some(rel_oid) = rel_oid else {
        return Ok(SnapshotSchemaStatus {
            table_exists: false,
            columns: Vec::new(),
            primary_key: None,
            primary_key_deferrable: false,
            deferrable_unique_constraints: Vec::new(),
        });
    };

    let col_rows: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT a.attname::text,
                format_type(a.atttypid, a.atttypmod),
                a.attnotnull
           FROM pg_attribute a
          WHERE a.attrelid = $1::bigint::oid
            AND a.attnum > 0
            AND NOT a.attisdropped
          ORDER BY a.attnum",
    )
    .bind(rel_oid)
    .fetch_all(&mut *conn)
    .await?;

    let columns = col_rows
        .into_iter()
        .map(|(name, data_type, not_null)| SnapshotColumnStatus {
            name,
            data_type,
            not_null,
        })
        .collect();

    let pk_row: Option<(Vec<String>, bool)> = sqlx::query_as(
        "SELECT array_agg(a.attname::text ORDER BY k.ord),
                c.condeferrable
           FROM pg_constraint c
           CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
           JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
          WHERE c.conrelid = $1::bigint::oid
            AND c.contype = 'p'
          GROUP BY c.oid, c.condeferrable",
    )
    .bind(rel_oid)
    .fetch_optional(&mut *conn)
    .await?;

    let (primary_key, primary_key_deferrable) = match pk_row {
        Some((cols, deferrable)) => (Some(cols), deferrable),
        None => (None, false),
    };

    let deferrable_unique_rows = inspect_deferrable_arbiter_unique_indexes(conn, rel_oid).await?;
    let deferrable_unique_constraints = deferrable_unique_rows
        .into_iter()
        .map(|(name, _cols)| name)
        .collect();

    Ok(SnapshotSchemaStatus {
        table_exists: true,
        columns,
        primary_key,
        primary_key_deferrable,
        deferrable_unique_constraints,
    })
}

async fn inspect_deferrable_arbiter_unique_indexes(
    conn: &mut PgConnection,
    rel_oid: i64,
) -> Result<Vec<(String, Vec<String>)>, sqlx::Error> {
    let rows: Vec<(String, Vec<String>)> = sqlx::query_as(
        "SELECT COALESCE(con.conname::text, c.relname::text) AS constraint_name,
                array_agg(a.attname::text ORDER BY k.ord) AS cols
           FROM pg_index i
           JOIN pg_class c ON c.oid = i.indexrelid
           LEFT JOIN pg_constraint con ON con.conindid = i.indexrelid
           CROSS JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)
           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
          WHERE i.indrelid = $1::bigint::oid
            AND i.indisunique
            AND i.indisvalid
            AND i.indpred IS NULL
            AND i.indexprs IS NULL
            AND NOT i.indimmediate
            AND COALESCE(con.contype::text, '') <> 'p'
            AND k.ord <= i.indnkeyatts
          GROUP BY i.indexrelid, con.conname, c.relname
          ORDER BY constraint_name",
    )
    .bind(rel_oid)
    .fetch_all(&mut *conn)
    .await?;

    Ok(rows
        .into_iter()
        .filter(|(_name, cols)| {
            let mut sorted: Vec<&str> = cols.iter().map(String::as_str).collect();
            sorted.sort_unstable();
            sorted.as_slice() == ["aggregate_id", "aggregate_type"]
        })
        .collect())
}

/// Inspects a consumer-owned snapshot table in a read-only `REPEATABLE READ` transaction.
pub async fn status_snapshot_table(
    pool: &PgPool,
    table: &str,
) -> Result<SnapshotSchemaStatus, sqlx::Error> {
    let mut tx = begin_read_only(pool).await?;
    let status = inspect_snapshot_table(&mut tx, table).await?;
    tx.commit().await?;
    Ok(status)
}

/// Verifies that `table` exists, has the five required non-null columns (`aggregate_type`,
/// `aggregate_id`, `last_sequence`, `schema_version`, `state`), has a `NOT DEFERRABLE` primary key
/// `(aggregate_type, aggregate_id)`, and has no additional `DEFERRABLE` unique constraints or
/// indexes matching `(aggregate_type, aggregate_id)` (in any order) that PostgreSQL would reject on
/// `ON CONFLICT`.
///
/// Runs inside a single `REPEATABLE READ READ ONLY` transaction and takes only `AccessShareLock`.
pub async fn verify_snapshot_table(pool: &PgPool, table: &str) -> Result<(), SnapshotSchemaDrift> {
    let mut tx = begin_read_only(pool)
        .await
        .map_err(SnapshotSchemaDrift::Storage)?;
    let observed = inspect_snapshot_table(&mut tx, table)
        .await
        .map_err(SnapshotSchemaDrift::Storage)?;
    if observed.table_exists
        && !crate::verify::stream_layout(&mut tx, table, false)
            .await
            .map_err(SnapshotSchemaDrift::Storage)?
    {
        return Err(SnapshotSchemaDrift::StreamPartitions);
    }
    let (_, table_name_check) = parse_table_name(table)
        .map_err(|_| SnapshotSchemaDrift::Storage(sqlx::Error::Protocol("invalid table".into())))?;
    let extra_deferrable = if observed.table_exists {
        let (schema_name, _) = parse_table_name(table).map_err(|_| {
            SnapshotSchemaDrift::Storage(sqlx::Error::Protocol("invalid table".into()))
        })?;
        let rel_oid: Option<i64> = sqlx::query_scalar(
            "SELECT c.oid::bigint
               FROM pg_class c
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = coalesce($1, current_schema())
                AND c.relname = $2
                AND c.relkind IN ('r', 'p')",
        )
        .bind(schema_name)
        .bind(table_name_check)
        .fetch_optional(&mut *tx)
        .await
        .map_err(SnapshotSchemaDrift::Storage)?;
        match rel_oid {
            Some(oid) => inspect_deferrable_arbiter_unique_indexes(&mut tx, oid)
                .await
                .map_err(SnapshotSchemaDrift::Storage)?,
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };
    tx.commit().await.map_err(SnapshotSchemaDrift::Storage)?;

    let table_name = table.to_owned();
    if !observed.table_exists {
        return Err(SnapshotSchemaDrift::TableMissing { table: table_name });
    }

    let required = [
        ("aggregate_type", "text"),
        ("aggregate_id", "text"),
        ("last_sequence", "bigint"),
        ("schema_version", "bigint"),
        ("state", "jsonb"),
    ];
    for (col_name, expected_ty) in required {
        let col = observed
            .columns
            .iter()
            .find(|c| c.name == col_name)
            .ok_or_else(|| SnapshotSchemaDrift::MissingColumn {
                table: table_name.clone(),
                column: col_name.to_owned(),
            })?;
        if col.data_type != expected_ty {
            return Err(SnapshotSchemaDrift::InvalidColumnType {
                table: table_name.clone(),
                column: col_name.to_owned(),
                expected: expected_ty,
                actual: col.data_type.clone(),
            });
        }
        if !col.not_null {
            return Err(SnapshotSchemaDrift::NullableColumn {
                table: table_name.clone(),
                column: col_name.to_owned(),
            });
        }
    }

    let pk = observed
        .primary_key
        .ok_or_else(|| SnapshotSchemaDrift::PrimaryKeyMissing {
            table: table_name.clone(),
        })?;
    if pk.as_slice() != ["aggregate_type", "aggregate_id"] {
        return Err(SnapshotSchemaDrift::WrongPrimaryKey {
            table: table_name,
            actual: pk,
        });
    }
    if observed.primary_key_deferrable {
        return Err(SnapshotSchemaDrift::DeferrablePrimaryKey { table: table_name });
    }
    if let Some((constraint, columns)) = extra_deferrable.into_iter().next() {
        return Err(SnapshotSchemaDrift::DeferrableUniqueConstraint {
            table: table_name,
            constraint,
            columns,
        });
    }
    Ok(())
}

/// Internal fault injection points for testing atomic transaction rollback. Not public API.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotFaultPoint {
    /// Fired immediately after inserting event rows, before snapshot replacement.
    AfterEventInsert,
    /// Fired immediately after replacing the snapshot row, before transaction commit.
    AfterSnapshotReplace,
}

#[doc(hidden)]
pub type SnapshotFaultHook = Arc<dyn Fn(SnapshotFaultPoint) -> Result<(), String> + Send + Sync>;

#[derive(Clone, Debug)]
struct SnapshotSql {
    events_table: String,
    snapshots_table: String,
    select_head: String,
    select_head_bounds: String,
    select_exhaustive_bounds: String,
    select_exists_at_sequence: String,
    select_all_events: String,
    select_tail_events: String,
    select_all_tokens: String,
    select_tail_tokens: String,
    insert_event: String,
    select_snapshot: String,
    verify_snapshot: String,
    insert_snapshot: String,
    update_snapshot: String,
    upsert_snapshot: String,
    delete_snapshot: String,
    delete_snapshot_if_match: String,
}

impl SnapshotSql {
    fn new(events_table: &str, snapshots_table: &str) -> Self {
        Self {
            events_table: events_table.to_owned(),
            snapshots_table: snapshots_table.to_owned(),
            select_head: format!(
                "SELECT COALESCE((SELECT sequence FROM {events_table} \
                                   WHERE aggregate_type = $1 AND aggregate_id = $2 \
                                   ORDER BY sequence DESC LIMIT 1), 0)::bigint"
            ),
            select_head_bounds: format!(
                "SELECT COALESCE((SELECT sequence FROM {events_table} \
                                   WHERE aggregate_type = $1 AND aggregate_id = $2 \
                                   ORDER BY sequence DESC LIMIT 1), 0)::bigint, \
                        (SELECT sequence FROM {events_table} \
                          WHERE aggregate_type = $1 AND aggregate_id = $2 \
                          ORDER BY sequence ASC LIMIT 1)::bigint"
            ),
            select_exhaustive_bounds: format!(
                "SELECT COALESCE(MAX(sequence), 0)::bigint, MIN(sequence)::bigint, COUNT(*)::bigint \
                   FROM {events_table} \
                  WHERE aggregate_type = $1 AND aggregate_id = $2"
            ),
            select_exists_at_sequence: format!(
                "SELECT 1 \
                   FROM {events_table} \
                  WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3"
            ),
            select_all_events: format!(
                "SELECT aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata, \
                        xmin::text AS row_xmin \
                   FROM {events_table} \
                  WHERE aggregate_type = $1 AND aggregate_id = $2 \
                  ORDER BY sequence ASC"
            ),
            select_tail_events: format!(
                "SELECT aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata, \
                        xmin::text AS row_xmin \
                   FROM {events_table} \
                  WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence > $3 \
                  ORDER BY sequence ASC"
            ),
            select_all_tokens: format!(
                "SELECT sequence, xmin::text AS row_xmin \
                   FROM {events_table} \
                  WHERE aggregate_type = $1 AND aggregate_id = $2 \
                  ORDER BY sequence ASC"
            ),
            select_tail_tokens: format!(
                "SELECT sequence, xmin::text AS row_xmin \
                   FROM {events_table} \
                  WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence > $3 \
                  ORDER BY sequence ASC"
            ),
            insert_event: format!(
                "INSERT INTO {events_table} \
                 (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata) \
                 VALUES ($1, $2, $3, $4, $5, $6::json, $7::json)"
            ),
            select_snapshot: format!(
                "SELECT aggregate_type, aggregate_id, last_sequence, schema_version, \
                        state::text AS state_text, \
                        octet_length(state::text)::bigint AS state_bytes, \
                        xmin::text AS row_token \
                   FROM {snapshots_table} \
                  WHERE aggregate_type = $1 AND aggregate_id = $2"
            ),
            verify_snapshot: format!(
                "SELECT 1 \
                   FROM {snapshots_table} \
                  WHERE aggregate_type = $1 \
                    AND aggregate_id = $2 \
                    AND last_sequence = $3 \
                    AND schema_version = $4 \
                    AND xmin::text = $5"
            ),
            insert_snapshot: format!(
                "INSERT INTO {snapshots_table} \
                 (aggregate_type, aggregate_id, last_sequence, schema_version, state) \
                 VALUES ($1, $2, $3, $4, $5) \
                 ON CONFLICT (aggregate_type, aggregate_id) DO NOTHING"
            ),
            update_snapshot: format!(
                "UPDATE {snapshots_table} \
                    SET last_sequence = $3, schema_version = $4, state = $5 \
                  WHERE aggregate_type = $1 \
                    AND aggregate_id = $2 \
                    AND last_sequence = $6 \
                    AND schema_version = $7 \
                    AND xmin::text = $8"
            ),
            upsert_snapshot: format!(
                "INSERT INTO {snapshots_table} \
                 (aggregate_type, aggregate_id, last_sequence, schema_version, state) \
                 VALUES ($1, $2, $3, $4, $5) \
                 ON CONFLICT (aggregate_type, aggregate_id) \
                 DO UPDATE SET last_sequence = EXCLUDED.last_sequence, \
                               schema_version = EXCLUDED.schema_version, \
                               state = EXCLUDED.state"
            ),
            delete_snapshot: format!(
                "DELETE FROM {snapshots_table} \
                  WHERE aggregate_type = $1 AND aggregate_id = $2"
            ),
            delete_snapshot_if_match: format!(
                "DELETE FROM {snapshots_table} \
                  WHERE aggregate_type = $1 \
                    AND aggregate_id = $2 \
                    AND last_sequence = $3 \
                    AND schema_version = $4 \
                    AND xmin::text = $5"
            ),
        }
    }
}

/// PostgreSQL [`SnapshotRepository`] reading and writing standard `events` and a consumer-owned
/// snapshot table (`aggregate_snapshots` by default).
#[derive(Clone)]
pub struct PgSnapshotRepository {
    pool: PgPool,
    sql: SnapshotSql,
    fault_hook: Option<SnapshotFaultHook>,
}

impl std::fmt::Debug for PgSnapshotRepository {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgSnapshotRepository")
            .field("events_table", &self.sql.events_table)
            .field("snapshots_table", &self.sql.snapshots_table)
            .finish_non_exhaustive()
    }
}

impl PgSnapshotRepository {
    /// Creates a repository over `pool` using [`DEFAULT_EVENTS_TABLE`] (`"events"`) and
    /// [`DEFAULT_SNAPSHOTS_TABLE`] (`"aggregate_snapshots"`).
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            sql: SnapshotSql::new(DEFAULT_EVENTS_TABLE, DEFAULT_SNAPSHOTS_TABLE),
            fault_hook: None,
        }
    }

    /// Configures custom plain `[schema.]table` names for events and snapshots.
    ///
    /// # Errors
    ///
    /// Returns [`FlowError::Invalid`] if either identifier is not a plain `[schema.]table`.
    pub fn with_tables(
        mut self,
        events_table: &str,
        snapshots_table: &str,
    ) -> Result<Self, FlowError> {
        let events = normalize_table_name(events_table)?;
        let snapshots = normalize_table_name(snapshots_table)?;
        self.sql = SnapshotSql::new(&events, &snapshots);
        Ok(self)
    }

    /// Returns the configured events table name.
    pub fn events_table(&self) -> &str {
        &self.sql.events_table
    }

    /// Returns the configured snapshots table name.
    pub fn snapshots_table(&self) -> &str {
        &self.sql.snapshots_table
    }

    /// Returns a reference to the connection pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Tail event query (`$1` aggregate_type, `$2` aggregate_id, `$3` sequence), for query plan
    /// inspection tests. Not public API.
    #[doc(hidden)]
    pub fn __tail_events_sql(&self) -> &str {
        &self.sql.select_tail_events
    }

    /// Head and minimum sequence validation query (`$1` aggregate_type, `$2` aggregate_id), for
    /// query plan inspection tests. Not public API.
    #[doc(hidden)]
    pub fn __head_bounds_sql(&self) -> &str {
        &self.sql.select_head_bounds
    }

    /// Exhaustively verifies full event-stream continuity (`1..=head`) for
    /// `(aggregate_type, aggregate_id)` inside a read-only `REPEATABLE READ` transaction without
    /// modifying or trusting cached snapshots, returning the verified head sequence (`0` if empty).
    ///
    /// Unlike normal `load_aggregate` / `commit` paths (which run `O(1 + tail)` bounds and tail
    /// checks), this helper performs a full stream bound count so historical corruption hidden
    /// behind an existing snapshot row is surfaced on demand.
    pub async fn verify_stream_integrity(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<u64, FlowError> {
        let mut tx = begin_read_only(&self.pool)
            .await
            .map_err(FlowError::storage)?;
        let (head_i64, min_seq, count_i64): (i64, Option<i64>, i64) =
            sqlx::query_as(&self.sql.select_exhaustive_bounds)
                .bind(aggregate_type)
                .bind(aggregate_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(FlowError::storage)?;
        tx.commit().await.map_err(FlowError::storage)?;
        validate_exhaustive_bounds(head_i64, min_seq, count_i64).map_err(|err| match err {
            SnapshotRepoError::Connection(inner) | SnapshotRepoError::Storage(inner) => {
                FlowError::Invalid(inner.to_string())
            }
            other => FlowError::Invalid(other.to_string()),
        })
    }

    /// Attaches a test fault injection hook. Not public API.
    #[doc(hidden)]
    #[must_use]
    pub fn __with_fault_hook(mut self, hook: SnapshotFaultHook) -> Self {
        self.fault_hook = Some(hook);
        self
    }

    /// Discards any snapshot row for `(aggregate_type, aggregate_id)` in its own locked
    /// transaction. Returns `true` if a row was deleted.
    pub async fn discard_snapshot(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<bool, FlowError> {
        let mut tx = self.pool.begin().await.map_err(FlowError::storage)?;
        let deleted = self
            .discard_snapshot_in_transaction(&mut tx, aggregate_type, aggregate_id)
            .await?;
        tx.commit().await.map_err(FlowError::storage)?;
        Ok(deleted)
    }

    /// Discards any snapshot row for `(aggregate_type, aggregate_id)` inside the caller's
    /// active `READ COMMITTED` transaction, acquiring the per-stream advisory lock for the
    /// remainder of the transaction.
    ///
    /// When erasing an aggregate, call this **before** deleting rows from `events` or calling
    /// `erase_aggregate`.
    pub async fn discard_snapshot_in_transaction(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<bool, FlowError> {
        lock_stream(tx, aggregate_type, aggregate_id)
            .await
            .map_err(LockStreamError::into_flow_error)?;
        let res = sqlx::query(&self.sql.delete_snapshot)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .execute(&mut **tx)
            .await
            .map_err(FlowError::storage)?;
        Ok(res.rows_affected() > 0)
    }

    /// Rebuilds and replaces the snapshot row for `aggregate_id` from authoritative event
    /// history inside a single locked transaction, regardless of interval.
    ///
    /// Returns `Ok(Some(head))` when events exist, or `Ok(None)` (removing any stale snapshot)
    /// when the stream is empty.
    pub async fn force_replace_snapshot<A>(
        &self,
        aggregate_id: &str,
    ) -> Result<Option<u64>, AggregateError<A::Error>>
    where
        A: Aggregate + Snapshot + Serialize + DeserializeOwned,
        A::Event: DeserializeOwned,
    {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| map_sqlx_error(e).into_aggregate_error())?;
        let replaced = self
            .force_replace_snapshot_in_transaction::<A>(&mut tx, aggregate_id)
            .await?;
        tx.commit()
            .await
            .map_err(|e| map_sqlx_error(e).into_aggregate_error())?;
        Ok(replaced)
    }

    /// Rebuilds and replaces the snapshot row for `aggregate_id` inside the caller's active
    /// `READ COMMITTED` transaction, serialized against concurrent snapshot writes for that stream.
    pub async fn force_replace_snapshot_in_transaction<A>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        aggregate_id: &str,
    ) -> Result<Option<u64>, AggregateError<A::Error>>
    where
        A: Aggregate + Snapshot + Serialize + DeserializeOwned,
        A::Event: DeserializeOwned,
    {
        self.force_replace_snapshot_with_upcasters_in_transaction::<A>(tx, aggregate_id, &[])
            .await
    }

    /// Like [`force_replace_snapshot_in_transaction`](Self::force_replace_snapshot_in_transaction),
    /// applying `upcasters` before decoding historical events.
    pub async fn force_replace_snapshot_with_upcasters_in_transaction<A>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        aggregate_id: &str,
        upcasters: &[Box<dyn EventUpcaster>],
    ) -> Result<Option<u64>, AggregateError<A::Error>>
    where
        A: Aggregate + Snapshot + Serialize + DeserializeOwned,
        A::Event: DeserializeOwned,
    {
        force_replace_in_tx_with_sql::<A>(tx, &self.sql, aggregate_id, upcasters).await
    }

    fn trigger_fault(&self, point: SnapshotFaultPoint) -> Result<(), SnapshotRepoError> {
        if let Some(hook) = &self.fault_hook
            && let Err(msg) = hook(point)
        {
            return Err(SnapshotRepoError::Storage(Box::new(InjectedFaultError(
                msg,
            ))));
        }
        Ok(())
    }
}

/// Acquires the per-stream snapshot transaction advisory lock inside an active `READ COMMITTED`
/// transaction `tx`.
///
/// Accepting `&mut Transaction<'_, Postgres>` guarantees at compile time that the advisory lock is
/// bound to an active database transaction. For whole-stream erasure, use
/// [`discard_snapshot_in_transaction`] (preferred) or call this lock helper **first** and
/// explicitly `DELETE` the stream's snapshot row (for custom tables) in the same transaction before
/// deleting `events` and calling `erase_aggregate`. Locking alone without deleting the snapshot row
/// leaves erased aggregate state behind in storage.
///
/// For in-place redaction of `events`, do **not** use this lock alone: `tail_token` covers only
/// events after the cached snapshot's `last_sequence`, so the redaction transaction **must** also
/// call [`discard_snapshot_in_transaction`] or [`force_replace_snapshot_in_transaction`] in the
/// same transaction to fence readers holding an existing snapshot.
///
/// Returns [`FlowError::Invalid`] if `tx` is not using `READ COMMITTED` isolation.
///
/// Passing an ordinary pooled connection without starting a transaction fails to compile:
///
/// ```compile_fail
/// # async fn bad(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
/// let mut conn = pool.acquire().await?;
/// postgres_es_flow::snapshot::lock_snapshot_stream_in_transaction(&mut conn, "Counter", "c-1").await?;
/// # Ok(()) }
/// ```
pub async fn lock_snapshot_stream_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<(), FlowError> {
    lock_stream(tx, aggregate_type, aggregate_id)
        .await
        .map_err(LockStreamError::into_flow_error)
}

/// Convenience helper to discard a snapshot row in the default `"aggregate_snapshots"` table.
pub async fn discard_snapshot(
    pool: &PgPool,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<bool, FlowError> {
    PgSnapshotRepository::new(pool.clone())
        .discard_snapshot(aggregate_type, aggregate_id)
        .await
}

/// Convenience helper to discard a snapshot row in `"aggregate_snapshots"` inside the caller's
/// active `READ COMMITTED` transaction `tx`. Acquires the per-stream advisory lock for the
/// transaction; call **before** deleting or redacting rows in `events` or calling
/// `erase_aggregate`.
///
/// Returns [`FlowError::Invalid`] if `tx` is not using `READ COMMITTED` isolation.
pub async fn discard_snapshot_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<bool, FlowError> {
    lock_stream(tx, aggregate_type, aggregate_id)
        .await
        .map_err(LockStreamError::into_flow_error)?;
    let res = sqlx::query(
        "DELETE FROM aggregate_snapshots WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .execute(&mut **tx)
    .await
    .map_err(FlowError::storage)?;
    Ok(res.rows_affected() > 0)
}

/// Convenience helper to force-replace a snapshot row in `"aggregate_snapshots"` in its own
/// locked transaction.
pub async fn force_replace_snapshot<A>(
    pool: &PgPool,
    aggregate_id: &str,
) -> Result<Option<u64>, AggregateError<A::Error>>
where
    A: Aggregate + Snapshot + Serialize + DeserializeOwned,
    A::Event: DeserializeOwned,
{
    PgSnapshotRepository::new(pool.clone())
        .force_replace_snapshot::<A>(aggregate_id)
        .await
}

/// Convenience helper to force-replace a snapshot row in `"aggregate_snapshots"` inside the
/// caller's active `READ COMMITTED` transaction `tx`. Rejects `REPEATABLE READ` / `SERIALIZABLE`
/// isolation because waiting on the stream lock under a frozen snapshot could restore erased or
/// redacted history.
pub async fn force_replace_snapshot_in_transaction<A>(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_id: &str,
) -> Result<Option<u64>, AggregateError<A::Error>>
where
    A: Aggregate + Snapshot + Serialize + DeserializeOwned,
    A::Event: DeserializeOwned,
{
    let sql = SnapshotSql::new(DEFAULT_EVENTS_TABLE, DEFAULT_SNAPSHOTS_TABLE);
    force_replace_in_tx_with_sql::<A>(tx, &sql, aggregate_id, &[]).await
}

async fn force_replace_in_tx_with_sql<A>(
    tx: &mut Transaction<'_, Postgres>,
    sql: &SnapshotSql,
    aggregate_id: &str,
    upcasters: &[Box<dyn EventUpcaster>],
) -> Result<Option<u64>, AggregateError<A::Error>>
where
    A: Aggregate + Snapshot + Serialize + DeserializeOwned,
    A::Event: DeserializeOwned,
{
    lock_stream(tx, A::TYPE, aggregate_id)
        .await
        .map_err(|e| e.into_repo_error().into_aggregate_error())?;

    let head_i64: i64 = sqlx::query_scalar(&sql.select_head)
        .bind(A::TYPE)
        .bind(aggregate_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| map_sqlx_error(e).into_aggregate_error())?;
    let head = u64::try_from(head_i64)
        .map_err(|_| corrupt_history::<A::Error>(format!("negative stream head {head_i64}")))?;

    let rows = sqlx::query(&sql.select_all_events)
        .bind(A::TYPE)
        .bind(aggregate_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| map_sqlx_error(e).into_aggregate_error())?;

    if rows.is_empty() {
        if head != 0 {
            return Err(corrupt_history(format!(
                "stream head {head} has no events for {}",
                A::TYPE
            )));
        }
        sqlx::query(&sql.delete_snapshot)
            .bind(A::TYPE)
            .bind(aggregate_id)
            .execute(&mut **tx)
            .await
            .map_err(|e| map_sqlx_error(e).into_aggregate_error())?;
        return Ok(None);
    }

    let mut expected_seq = 1u64;
    let mut last_seq = 0u64;
    let mut aggregate = A::default();
    for row in rows {
        let (raw, _) = decode_event_row(&row).map_err(SnapshotRepoError::into_aggregate_error)?;
        if raw.aggregate_type != A::TYPE || raw.aggregate_id != aggregate_id {
            return Err(corrupt_history(format!(
                "event identity mismatch for {}",
                A::TYPE
            )));
        }
        let seq = u64::try_from(raw.sequence).map_err(|_| {
            corrupt_history::<A::Error>(format!("event sequence overflow for {}", A::TYPE))
        })?;
        if seq != expected_seq {
            return Err(corrupt_history(format!(
                "non-contiguous sequence for {}: expected {expected_seq}, got {seq}",
                A::TYPE
            )));
        }
        last_seq = seq;
        expected_seq = expected_seq
            .checked_add(1)
            .ok_or_else(|| corrupt_history::<A::Error>("sequence overflow".to_owned()))?;
        let upcasted = upcasters.iter().fold(raw, |ev, upcaster| {
            if upcaster.can_upcast(&ev.event_type, &ev.event_version) {
                upcaster.upcast(ev)
            } else {
                ev
            }
        });
        let envelope = EventEnvelope::<A>::try_from(upcasted)?;
        aggregate.apply(envelope.payload);
    }
    if last_seq != head {
        return Err(corrupt_history(format!(
            "stream ended at {last_seq}, expected head {head}"
        )));
    }

    let state = serde_json::to_value(&aggregate)?;
    let encoded_state = encode_pg_snapshot_state(&state)?;
    let res = sqlx::query(&sql.upsert_snapshot)
        .bind(A::TYPE)
        .bind(aggregate_id)
        .bind(head_i64)
        .bind(i64::from(A::VERSION.get()))
        .bind(&encoded_state)
        .execute(&mut **tx)
        .await
        .map_err(|e| map_sqlx_error(e).into_aggregate_error())?;
    if res.rows_affected() != 1 {
        return Err(AggregateError::AggregateConflict);
    }
    Ok(Some(head))
}

impl SnapshotRepository for PgSnapshotRepository {
    fn encoded_snapshot_bytes(&self, state: &Value) -> usize {
        encode_pg_snapshot_state(state)
            .and_then(|encoded| serde_json::to_vec(&encoded))
            .map_or(0, |bytes| bytes.len())
    }

    async fn load_events(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<Vec<SerializedEvent>, SnapshotRepoError> {
        let rows = sqlx::query(&self.sql.select_all_events)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx_error)?;
        rows.iter()
            .map(|row| decode_event_row(row).map(|(ev, _)| ev))
            .collect()
    }

    async fn load_snapshot_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        expected_version: u32,
    ) -> Result<SnapshotLoadData, SnapshotRepoError> {
        let mut tx = begin_read_only(&self.pool).await.map_err(map_sqlx_error)?;
        let (head_i64, min_seq): (i64, Option<i64>) = sqlx::query_as(&self.sql.select_head_bounds)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        let head_sequence = validate_stream_bounds(head_i64, min_seq)?;

        let snap_row = sqlx::query(&self.sql.select_snapshot)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;

        let snapshot = match snap_row {
            Some(ref row) => Some(decode_snapshot_row(row)?),
            None => None,
        };

        let tail_from_sequence = match &snapshot {
            Some(snap)
                if snap.aggregate_type == aggregate_type
                    && snap.aggregate_id == aggregate_id
                    && snap.schema_version == u64::from(expected_version)
                    && snap.last_sequence >= 1
                    && snap.last_sequence <= head_sequence
                    && snap.state.is_some() =>
            {
                snap.last_sequence
            }
            _ => 0,
        };
        let event_rows = if tail_from_sequence == 0 {
            sqlx::query(&self.sql.select_all_events)
                .bind(aggregate_type)
                .bind(aggregate_id)
                .fetch_all(&mut *tx)
                .await
                .map_err(map_sqlx_error)?
        } else {
            let tail_i64 = i64::try_from(tail_from_sequence).map_err(|_| {
                SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                    "tail sequence exceeded i64".to_owned(),
                )))
            })?;
            if tail_from_sequence < head_sequence {
                let boundary_present: Option<i32> =
                    sqlx::query_scalar(&self.sql.select_exists_at_sequence)
                        .bind(aggregate_type)
                        .bind(aggregate_id)
                        .bind(tail_i64)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(map_sqlx_error)?;
                if boundary_present.is_none() {
                    return Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                        format!(
                            "corrupt event stream: missing event at snapshot boundary sequence {tail_from_sequence}"
                        ),
                    ))));
                }
            }
            sqlx::query(&self.sql.select_tail_events)
                .bind(aggregate_type)
                .bind(aggregate_id)
                .bind(tail_i64)
                .fetch_all(&mut *tx)
                .await
                .map_err(map_sqlx_error)?
        };
        tx.commit().await.map_err(map_sqlx_error)?;

        let mut events = Vec::with_capacity(event_rows.len());
        let mut token_pairs = Vec::with_capacity(event_rows.len());
        for row in &event_rows {
            let (ev, xmin) = decode_event_row(row)?;
            token_pairs.push((ev.sequence, xmin));
            events.push(ev);
        }
        let tail_token = compute_tail_token(&token_pairs);

        Ok(SnapshotLoadData {
            head_sequence,
            snapshot,
            tail_from_sequence,
            tail_token,
            events,
        })
    }

    async fn load_full_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<FullStreamData, SnapshotRepoError> {
        let mut tx = begin_read_only(&self.pool).await.map_err(map_sqlx_error)?;
        let (head_i64, min_seq): (i64, Option<i64>) = sqlx::query_as(&self.sql.select_head_bounds)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        let head_sequence = validate_stream_bounds(head_i64, min_seq)?;
        let snap_row = sqlx::query(&self.sql.select_snapshot)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        let observed_snapshot = match snap_row {
            Some(ref row) => Some(decode_snapshot_row(row)?.observed()),
            None => None,
        };
        let event_rows = sqlx::query(&self.sql.select_all_events)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        tx.commit().await.map_err(map_sqlx_error)?;

        let mut events = Vec::with_capacity(event_rows.len());
        let mut token_pairs = Vec::with_capacity(event_rows.len());
        for row in &event_rows {
            let (ev, xmin) = decode_event_row(row)?;
            token_pairs.push((ev.sequence, xmin));
            events.push(ev);
        }
        let stream_token = compute_tail_token(&token_pairs);

        Ok(FullStreamData {
            head_sequence,
            observed_snapshot,
            stream_token,
            events,
        })
    }

    async fn commit(&self, request: CommitRequest<'_>) -> Result<(), SnapshotRepoError> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_error)?;
        self.append_in_transaction(&mut tx, request).await?;
        tx.commit().await.map_err(map_sqlx_error)
    }

    async fn discard_snapshot(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<bool, SnapshotRepoError> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_error)?;
        lock_stream(&mut tx, aggregate_type, aggregate_id)
            .await
            .map_err(LockStreamError::into_repo_error)?;
        let res = sqlx::query(&self.sql.delete_snapshot)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        tx.commit().await.map_err(map_sqlx_error)?;
        Ok(res.rows_affected() > 0)
    }

    async fn invalidate_rejected_snapshot(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        observed: &cqrs_es_flow_snapshot::ObservedSnapshot,
    ) -> Result<bool, SnapshotRepoError> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_error)?;
        if let Err(err) = lock_stream(&mut tx, aggregate_type, aggregate_id).await {
            return match err {
                // Skip cleanup cleanly on read-only replicas/transactions without failing loads.
                LockStreamError::IncompatibleIsolation(_) => Ok(false),
                LockStreamError::Sqlx(sqlx_err) => Err(map_sqlx_error(sqlx_err)),
            };
        }
        let (obs_seq, obs_ver, xmin) = decode_observed_pg_token(observed)?;
        let res = sqlx::query(&self.sql.delete_snapshot_if_match)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .bind(obs_seq)
            .bind(obs_ver)
            .bind(xmin)
            .execute(&mut *tx)
            .await;
        match res {
            Ok(done) => {
                tx.commit().await.map_err(map_sqlx_error)?;
                Ok(done.rows_affected() == 1)
            }
            Err(sqlx::Error::Database(db))
                if matches!(db.code().as_deref(), Some("25006" | "42501")) =>
            {
                Ok(false)
            }
            Err(err) => Err(map_sqlx_error(err)),
        }
    }

    async fn force_replace_with<F>(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        build: F,
    ) -> Result<Option<u64>, SnapshotRepoError>
    where
        F: FnOnce(
                u64,
                Vec<SerializedEvent>,
            ) -> Result<Option<SnapshotWrite>, ForceReplaceBuildError>
            + Send,
    {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_error)?;
        lock_stream(&mut tx, aggregate_type, aggregate_id)
            .await
            .map_err(LockStreamError::into_repo_error)?;

        let head_i64: i64 = sqlx::query_scalar(&self.sql.select_head)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        let head_sequence = u64::try_from(head_i64).map_err(|_| {
            SnapshotRepoError::Storage(Box::new(CorruptStreamError(format!(
                "negative stream head {head_i64}"
            ))))
        })?;

        let rows = sqlx::query(&self.sql.select_all_events)
            .bind(aggregate_type)
            .bind(aggregate_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;

        let mut events = Vec::with_capacity(rows.len());
        for row in &rows {
            let (ev, _) = decode_event_row(row)?;
            events.push(ev);
        }

        let built = build(head_sequence, events).map_err(|err| match err {
            ForceReplaceBuildError::Corrupt(msg) => {
                SnapshotRepoError::Storage(Box::new(CorruptStreamError(msg)))
            }
            ForceReplaceBuildError::Deserialization(e) => SnapshotRepoError::Deserialization(e),
            other => SnapshotRepoError::Storage(Box::new(other)),
        })?;

        let out = match built {
            Some(write) => {
                let last_seq_i64 = i64::try_from(write.last_sequence).map_err(|_| {
                    SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                        "snapshot last_sequence exceeded i64".to_owned(),
                    )))
                })?;
                let encoded_state = encode_pg_snapshot_state(&write.state)
                    .map_err(|err| SnapshotRepoError::Storage(Box::new(err)))?;
                let res = sqlx::query(&self.sql.upsert_snapshot)
                    .bind(aggregate_type)
                    .bind(aggregate_id)
                    .bind(last_seq_i64)
                    .bind(i64::from(write.schema_version))
                    .bind(&encoded_state)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_sqlx_error)?;
                if res.rows_affected() != 1 {
                    return Err(SnapshotRepoError::Conflict);
                }
                Some(write.last_sequence)
            }
            None => {
                sqlx::query(&self.sql.delete_snapshot)
                    .bind(aggregate_type)
                    .bind(aggregate_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_sqlx_error)?;
                None
            }
        };

        tx.commit().await.map_err(map_sqlx_error)?;
        Ok(out)
    }
}

impl PgSnapshotRepository {
    /// Append a prepared batch and maintain its snapshot in the caller's
    /// READ COMMITTED transaction. Roll back the transaction on any error.
    /// In a message receiver begin a savepoint on the supplied connection,
    /// then release it on success. The inbox commit remains the outer boundary.
    pub async fn append_in_transaction(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        request: CommitRequest<'_>,
    ) -> Result<(), SnapshotRepoError> {
        let mut end = request.expected_head;
        for event in request.events {
            if event.aggregate_type != request.aggregate_type
                || event.aggregate_id != request.aggregate_id
                || end.checked_add(1) != u64::try_from(event.sequence).ok()
            {
                return Err(SnapshotRepoError::Conflict);
            }
            end += 1;
        }
        if request
            .new_snapshot
            .as_ref()
            .is_some_and(|write| write.last_sequence != end)
        {
            return Err(SnapshotRepoError::Conflict);
        }
        let expected_head_i64 = i64::try_from(request.expected_head).map_err(|_| {
            SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                "expected head exceeded i64".to_owned(),
            )))
        })?;

        lock_stream(tx, request.aggregate_type, request.aggregate_id)
            .await
            .map_err(LockStreamError::into_repo_error)?;

        let (current_head, min_seq): (i64, Option<i64>) =
            sqlx::query_as(&self.sql.select_head_bounds)
                .bind(request.aggregate_type)
                .bind(request.aggregate_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(map_sqlx_error)?;
        validate_stream_bounds(current_head, min_seq)?;
        if current_head != expected_head_i64 {
            return Err(SnapshotRepoError::Conflict);
        }

        let token_rows = if request.expected_tail_from == 0 {
            sqlx::query(&self.sql.select_all_tokens)
                .bind(request.aggregate_type)
                .bind(request.aggregate_id)
                .fetch_all(&mut **tx)
                .await
                .map_err(map_sqlx_error)?
        } else {
            let expected_tail_from_i64 =
                i64::try_from(request.expected_tail_from).map_err(|_| {
                    SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                        "expected tail_from exceeded i64".to_owned(),
                    )))
                })?;
            if expected_tail_from_i64 < current_head {
                let boundary_present: Option<i32> =
                    sqlx::query_scalar(&self.sql.select_exists_at_sequence)
                        .bind(request.aggregate_type)
                        .bind(request.aggregate_id)
                        .bind(expected_tail_from_i64)
                        .fetch_optional(&mut **tx)
                        .await
                        .map_err(map_sqlx_error)?;
                if boundary_present.is_none() {
                    return Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                        format!(
                            "corrupt event stream: missing event at snapshot boundary sequence {}",
                            request.expected_tail_from
                        ),
                    ))));
                }
            }
            sqlx::query(&self.sql.select_tail_tokens)
                .bind(request.aggregate_type)
                .bind(request.aggregate_id)
                .bind(expected_tail_from_i64)
                .fetch_all(&mut **tx)
                .await
                .map_err(map_sqlx_error)?
        };
        let mut token_pairs = Vec::with_capacity(token_rows.len());
        for row in &token_rows {
            let seq_i64: i64 = row.try_get("sequence").map_err(map_sqlx_error)?;
            let seq = usize::try_from(seq_i64).map_err(|_| {
                SnapshotRepoError::Storage(Box::new(CorruptStreamError(format!(
                    "event sequence {seq_i64} does not fit usize"
                ))))
            })?;
            let xmin: String = row.try_get("row_xmin").map_err(map_sqlx_error)?;
            token_pairs.push((seq, xmin));
        }
        if compute_tail_token(&token_pairs) != request.expected_tail_token {
            return Err(SnapshotRepoError::Conflict);
        }

        if request.verify_loaded_snapshot
            && let Some(obs) = request.expected_snapshot
        {
            let (obs_seq, obs_ver, xmin) = decode_observed_pg_token(obs)?;
            let still_intact: Option<i32> = sqlx::query_scalar(&self.sql.verify_snapshot)
                .bind(request.aggregate_type)
                .bind(request.aggregate_id)
                .bind(obs_seq)
                .bind(obs_ver)
                .bind(xmin)
                .fetch_optional(&mut **tx)
                .await
                .map_err(map_sqlx_error)?;
            if still_intact.is_none() {
                return Err(SnapshotRepoError::Conflict);
            }
        }

        for event in request.events {
            let seq_i64 = i64::try_from(event.sequence).map_err(|_| {
                SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                    "event sequence exceeded i64".to_owned(),
                )))
            })?;
            let payload_json = serde_json::to_string(&event.payload)
                .map_err(|err| SnapshotRepoError::Storage(Box::new(err)))?;
            let metadata_json = serde_json::to_string(&event.metadata)
                .map_err(|err| SnapshotRepoError::Storage(Box::new(err)))?;
            let res = sqlx::query(&self.sql.insert_event)
                .bind(request.aggregate_type)
                .bind(event.aggregate_id.as_str())
                .bind(seq_i64)
                .bind(&event.event_type)
                .bind(&event.event_version)
                .bind(payload_json)
                .bind(metadata_json)
                .execute(&mut **tx)
                .await
                .map_err(map_sqlx_error)?;
            if res.rows_affected() != 1 {
                return Err(SnapshotRepoError::Conflict);
            }
        }

        self.trigger_fault(SnapshotFaultPoint::AfterEventInsert)?;

        if let Some(write) = request.new_snapshot {
            let last_seq_i64 = i64::try_from(write.last_sequence).map_err(|_| {
                SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                    "snapshot last_sequence exceeded i64".to_owned(),
                )))
            })?;
            let schema_ver_i64 = i64::from(write.schema_version);

            let encoded_state = encode_pg_snapshot_state(&write.state)
                .map_err(|err| SnapshotRepoError::Storage(Box::new(err)))?;
            let rows_affected = match request.expected_snapshot {
                None => sqlx::query(&self.sql.insert_snapshot)
                    .bind(request.aggregate_type)
                    .bind(request.aggregate_id)
                    .bind(last_seq_i64)
                    .bind(schema_ver_i64)
                    .bind(&encoded_state)
                    .execute(&mut **tx)
                    .await
                    .map_err(map_sqlx_error)?
                    .rows_affected(),
                Some(obs) => {
                    let (obs_seq, obs_ver, xmin) = decode_observed_pg_token(obs)?;
                    sqlx::query(&self.sql.update_snapshot)
                        .bind(request.aggregate_type)
                        .bind(request.aggregate_id)
                        .bind(last_seq_i64)
                        .bind(schema_ver_i64)
                        .bind(&encoded_state)
                        .bind(obs_seq)
                        .bind(obs_ver)
                        .bind(xmin)
                        .execute(&mut **tx)
                        .await
                        .map_err(map_sqlx_error)?
                        .rows_affected()
                }
            };
            if rows_affected != 1 {
                return Err(SnapshotRepoError::Conflict);
            }

            self.trigger_fault(SnapshotFaultPoint::AfterSnapshotReplace)?;
        } else if request.discard_invalid_snapshot
            && let Some(obs) = request.expected_snapshot
        {
            let (obs_seq, obs_ver, xmin) = decode_observed_pg_token(obs)?;
            let rows_affected = sqlx::query(&self.sql.delete_snapshot_if_match)
                .bind(request.aggregate_type)
                .bind(request.aggregate_id)
                .bind(obs_seq)
                .bind(obs_ver)
                .bind(xmin)
                .execute(&mut **tx)
                .await
                .map_err(map_sqlx_error)?
                .rows_affected();
            if rows_affected != 1 {
                return Err(SnapshotRepoError::Conflict);
            }
        }

        Ok(())
    }
}

enum LockStreamError {
    IncompatibleIsolation(String),
    Sqlx(sqlx::Error),
}

impl LockStreamError {
    fn into_flow_error(self) -> FlowError {
        match self {
            Self::IncompatibleIsolation(iso) => FlowError::Invalid(format!(
                "snapshot write lock requires READ COMMITTED transaction isolation, got {iso}"
            )),
            Self::Sqlx(err) => FlowError::storage(err),
        }
    }

    fn into_repo_error(self) -> SnapshotRepoError {
        match self {
            Self::IncompatibleIsolation(iso) => {
                SnapshotRepoError::Storage(Box::new(IncompatibleIsolationError(iso)))
            }
            Self::Sqlx(err) => map_sqlx_error(err),
        }
    }
}

async fn lock_stream(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<(), LockStreamError> {
    let isolation: String = sqlx::query_scalar("SELECT current_setting('transaction_isolation')")
        .fetch_one(&mut **tx)
        .await
        .map_err(LockStreamError::Sqlx)?;
    if !isolation.eq_ignore_ascii_case("read committed") {
        return Err(LockStreamError::IncompatibleIsolation(isolation));
    }
    let key = stream_lock_key(aggregate_type, aggregate_id);
    sqlx::query("SELECT pg_advisory_xact_lock($1::integer, $2::integer)")
        .bind(SNAPSHOT_LOCK_NAMESPACE)
        .bind(key)
        .execute(&mut **tx)
        .await
        .map(|_| ())
        .map_err(LockStreamError::Sqlx)
}

fn validate_stream_bounds(head_i64: i64, min_seq: Option<i64>) -> Result<u64, SnapshotRepoError> {
    if head_i64 < 0 {
        return Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
            format!("negative event stream head {head_i64}"),
        ))));
    }
    match min_seq {
        None => {
            if head_i64 != 0 {
                return Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                    format!("empty stream missing min sequence for head={head_i64}"),
                ))));
            }
            Ok(0)
        }
        Some(min) if min <= 0 => Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
            format!("non-positive event sequence {min} in stream"),
        )))),
        Some(1) => u64::try_from(head_i64).map_err(|_| {
            SnapshotRepoError::Storage(Box::new(CorruptStreamError(format!(
                "negative stream head {head_i64}"
            ))))
        }),
        Some(min) => Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
            format!(
                "corrupt event stream: expected sequence starting at 1, found min={min} head={head_i64}"
            ),
        )))),
    }
}

fn validate_exhaustive_bounds(
    head_i64: i64,
    min_seq: Option<i64>,
    count_i64: i64,
) -> Result<u64, SnapshotRepoError> {
    if count_i64 < 0 || head_i64 < 0 {
        return Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
            format!("negative event stream bounds head={head_i64} count={count_i64}"),
        ))));
    }
    if count_i64 == 0 {
        if head_i64 != 0 || min_seq.is_some() {
            return Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
                format!("empty stream count=0 inconsistent with head={head_i64} min={min_seq:?}"),
            ))));
        }
        return Ok(0);
    }
    let min = min_seq.ok_or_else(|| {
        SnapshotRepoError::Storage(Box::new(CorruptStreamError(format!(
            "missing minimum sequence for non-empty stream count={count_i64}"
        ))))
    })?;
    if min <= 0 {
        return Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
            format!("non-positive event sequence {min} in stream"),
        ))));
    }
    if min != 1 || head_i64 != count_i64 {
        return Err(SnapshotRepoError::Storage(Box::new(CorruptStreamError(
            format!(
                "corrupt event stream: expected contiguous sequences 1..={head_i64}, found min={min} count={count_i64}"
            ),
        ))));
    }
    u64::try_from(head_i64).map_err(|_| {
        SnapshotRepoError::Storage(Box::new(CorruptStreamError(format!(
            "negative stream head {head_i64}"
        ))))
    })
}

/// Builds PostgreSQL DDL installing opt-in transactional integrity triggers on `events_table`.
/// All event mutations require `READ COMMITTED`. The `BEFORE INSERT` row trigger takes the same
/// stream lock as [`lock_snapshot_stream_in_transaction`] before acquiring an event's unique key.
/// Writers touching several streams in one transaction should lock them in a consistent order.
///
/// The `AFTER INSERT` statement trigger invalidates snapshots covering newly inserted sequences
/// (and invalid nonpositive boundaries), ignoring skipped inserts. `AFTER DELETE` and `AFTER UPDATE`
/// lock affected streams and remove their snapshots. `AFTER TRUNCATE` clears the snapshot table
/// under the exclusive events table lock. Reads never invoke these triggers.
///
/// # Errors
///
/// Returns [`FlowError::Invalid`] if either table identifier is not a plain unquoted
/// `[schema.]table`.
pub fn snapshot_events_guard_ddl(
    events_table: &str,
    snapshots_table: &str,
) -> Result<String, FlowError> {
    let events = normalize_table_name(events_table)?;
    let snapshots = normalize_table_name(snapshots_table)?;

    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for part in [events.as_bytes(), snapshots.as_bytes()] {
        for byte in (part.len() as u64).to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        for &byte in part {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }

    let fn_lock_key = format!("flow_snap_lock_key_{hash:016x}");
    let before_ins = format!("flow_snap_lock_ins_{hash:016x}");
    let fn_ins = format!("flow_snap_guard_ins_{hash:016x}");
    let fn_del = format!("flow_snap_guard_del_{hash:016x}");
    let fn_upd = format!("flow_snap_guard_upd_{hash:016x}");
    let fn_trunc = format!("flow_snap_guard_trunc_{hash:016x}");
    let trg_ins = format!("flow_snap_guard_ins_{hash:016x}");
    let trg_del = format!("flow_snap_guard_del_{hash:016x}");
    let trg_upd = format!("flow_snap_guard_upd_{hash:016x}");
    let trg_trunc = format!("flow_snap_guard_trunc_{hash:016x}");

    Ok(format!(
        "CREATE OR REPLACE FUNCTION {fn_lock_key}(p_type text, p_id text) RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS $$
DECLARE
    v_hash  bigint := 2166136261;
    v_bytes bytea;
    v_len   bigint;
    v_idx   integer;
    v_part  integer;
    v_byte  bigint;
BEGIN
    FOR v_part IN 1..2 LOOP
        IF v_part = 1 THEN
            v_bytes := convert_to(p_type, 'UTF8');
        ELSE
            v_bytes := convert_to(p_id, 'UTF8');
        END IF;
        v_len := octet_length(v_bytes)::bigint;
        FOR v_idx IN 0..7 LOOP
            v_byte := (v_len >> (v_idx * 8)) & 255;
            v_hash := ((v_hash # v_byte) * 16777619::bigint) & 4294967295::bigint;
        END LOOP;
        IF v_len > 0 THEN
            FOR v_idx IN 0..(v_len - 1) LOOP
                v_byte := get_byte(v_bytes, v_idx)::bigint;
                v_hash := ((v_hash # v_byte) * 16777619::bigint) & 4294967295::bigint;
            END LOOP;
        END IF;
    END LOOP;
    IF v_hash >= 2147483648 THEN
        RETURN (v_hash - 4294967296)::integer;
    END IF;
    RETURN v_hash::integer;
END;
$$;

CREATE OR REPLACE FUNCTION {before_ins}() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS $$
DECLARE
    v_iso text := current_setting('transaction_isolation');
BEGIN
    IF lower(v_iso) <> 'read committed' THEN
        RAISE EXCEPTION 'snapshot event guard requires READ COMMITTED transaction isolation, got %', v_iso
            USING ERRCODE = '55000';
    END IF;
    PERFORM pg_advisory_xact_lock({SNAPSHOT_LOCK_NAMESPACE}, {fn_lock_key}(NEW.aggregate_type, NEW.aggregate_id));
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION {fn_ins}() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS $$
DECLARE
    v_row RECORD;
BEGIN
    FOR v_row IN
        SELECT n.aggregate_type, n.aggregate_id, MIN(n.sequence) AS min_seq
          FROM new_rows n
         GROUP BY n.aggregate_type, n.aggregate_id
         ORDER BY n.aggregate_type, n.aggregate_id
    LOOP
        DELETE FROM {snapshots}
         WHERE aggregate_type = v_row.aggregate_type
           AND aggregate_id = v_row.aggregate_id
           AND (last_sequence >= v_row.min_seq OR last_sequence < 1);
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION {fn_del}() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS $$
DECLARE
    v_row RECORD;
    v_iso text := current_setting('transaction_isolation');
BEGIN
    IF lower(v_iso) <> 'read committed' THEN
        RAISE EXCEPTION 'snapshot event guard requires READ COMMITTED transaction isolation, got %', v_iso
            USING ERRCODE = '55000';
    END IF;
    FOR v_row IN
        SELECT DISTINCT o.aggregate_type, o.aggregate_id
          FROM old_rows o
         ORDER BY o.aggregate_type, o.aggregate_id
    LOOP
        PERFORM pg_advisory_xact_lock({SNAPSHOT_LOCK_NAMESPACE}, {fn_lock_key}(v_row.aggregate_type, v_row.aggregate_id));
        DELETE FROM {snapshots}
         WHERE aggregate_type = v_row.aggregate_type
           AND aggregate_id = v_row.aggregate_id;
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION {fn_upd}() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS $$
DECLARE
    v_row RECORD;
    v_iso text := current_setting('transaction_isolation');
BEGIN
    IF lower(v_iso) <> 'read committed' THEN
        RAISE EXCEPTION 'snapshot event guard requires READ COMMITTED transaction isolation, got %', v_iso
            USING ERRCODE = '55000';
    END IF;
    FOR v_row IN
        SELECT aggregate_type, aggregate_id FROM old_rows
        UNION
        SELECT aggregate_type, aggregate_id FROM new_rows
        ORDER BY 1, 2
    LOOP
        PERFORM pg_advisory_xact_lock({SNAPSHOT_LOCK_NAMESPACE}, {fn_lock_key}(v_row.aggregate_type, v_row.aggregate_id));
        DELETE FROM {snapshots}
         WHERE aggregate_type = v_row.aggregate_type
           AND aggregate_id = v_row.aggregate_id;
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION {fn_trunc}() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS $$
DECLARE
    v_iso text := current_setting('transaction_isolation');
BEGIN
    IF lower(v_iso) <> 'read committed' THEN
        RAISE EXCEPTION 'snapshot event guard requires READ COMMITTED transaction isolation, got %', v_iso
            USING ERRCODE = '55000';
    END IF;
    DELETE FROM {snapshots};
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS {before_ins} ON {events};
CREATE TRIGGER {before_ins}
    BEFORE INSERT ON {events}
    FOR EACH ROW
    EXECUTE FUNCTION {before_ins}();

DROP TRIGGER IF EXISTS {trg_ins} ON {events};
CREATE TRIGGER {trg_ins}
    AFTER INSERT ON {events}
    REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION {fn_ins}();

DROP TRIGGER IF EXISTS {trg_del} ON {events};
CREATE TRIGGER {trg_del}
    AFTER DELETE ON {events}
    REFERENCING OLD TABLE AS old_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION {fn_del}();

DROP TRIGGER IF EXISTS {trg_upd} ON {events};
CREATE TRIGGER {trg_upd}
    AFTER UPDATE ON {events}
    REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION {fn_upd}();

DROP TRIGGER IF EXISTS {trg_trunc} ON {events};
CREATE TRIGGER {trg_trunc}
    AFTER TRUNCATE ON {events}
    FOR EACH STATEMENT
    EXECUTE FUNCTION {fn_trunc}();"
    ))
}

/// Installs the opt-in transactional event-guard triggers generated by [`snapshot_events_guard_ddl`]
/// inside one transaction on `pool`.
pub async fn install_snapshot_events_guard(
    pool: &PgPool,
    events_table: &str,
    snapshots_table: &str,
) -> Result<(), FlowError> {
    let ddl = snapshot_events_guard_ddl(events_table, snapshots_table)?;
    let mut tx = pool.begin().await.map_err(FlowError::storage)?;
    sqlx::raw_sql(&ddl)
        .execute(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
    tx.commit().await.map_err(FlowError::storage)?;
    Ok(())
}

/// Deterministic 32-bit FNV-1a hash folded to `i32` over length-framed UTF-8 `(aggregate_type, aggregate_id)`.
fn stream_lock_key(aggregate_type: &str, aggregate_id: &str) -> i32 {
    let mut hash: u32 = 0x811c_9dc5;
    for part in [aggregate_type.as_bytes(), aggregate_id.as_bytes()] {
        for byte in (part.len() as u64).to_le_bytes() {
            hash ^= u32::from(byte);
            hash = hash.wrapping_mul(0x0100_0193);
        }
        for &byte in part {
            hash ^= u32::from(byte);
            hash = hash.wrapping_mul(0x0100_0193);
        }
    }
    hash as i32
}

fn compute_tail_token(pairs: &[(usize, String)]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for (seq, xmin) in pairs {
        for byte in (*seq as u64).to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        for byte in (xmin.len() as u64).to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        for &byte in xmin.as_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }
    format!("{}:{hash:016x}", pairs.len())
}

fn decode_event_row(
    row: &sqlx::postgres::PgRow,
) -> Result<(SerializedEvent, String), SnapshotRepoError> {
    let aggregate_type: String = row.try_get("aggregate_type").map_err(map_sqlx_error)?;
    let aggregate_id: String = row.try_get("aggregate_id").map_err(map_sqlx_error)?;
    let seq_i64: i64 = row.try_get("sequence").map_err(map_sqlx_error)?;
    let sequence = usize::try_from(seq_i64).map_err(|_| {
        SnapshotRepoError::Storage(Box::new(CorruptStreamError(format!(
            "event sequence {seq_i64} does not fit usize"
        ))))
    })?;
    let event_type: String = row.try_get("event_type").map_err(map_sqlx_error)?;
    let event_version: String = row.try_get("event_version").map_err(map_sqlx_error)?;
    let payload: Value = row.try_get("payload").map_err(map_sqlx_error)?;
    let metadata: Value = row.try_get("metadata").map_err(map_sqlx_error)?;
    let xmin: String = row.try_get("row_xmin").map_err(map_sqlx_error)?;
    Ok((
        SerializedEvent::new(
            aggregate_id,
            sequence,
            aggregate_type,
            event_type,
            event_version,
            payload,
            metadata,
        ),
        xmin,
    ))
}

const SNAPSHOT_ENVELOPE_MARKER_KEY: &str = "$cqrs_es_flow_snapshot";
const SNAPSHOT_ENVELOPE_VERSION: u64 = 2;
const SNAPSHOT_ENCODING_KEY: &str = "encoding";
const SNAPSHOT_STATE_KEY: &str = "state";
const SNAPSHOT_ENCODING_JSONB: &str = "jsonb";
const SNAPSHOT_ENCODING_JSON_TEXT: &str = "json_text";

fn value_requires_text_encoding(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(_) => false,
        // PostgreSQL jsonb normalizes floats (e.g. `1e+18` -> `1000000000000000000`,
        // `-0.0` -> `0.0`); store non-integer JSON numbers via `json_text` to preserve
        // exact serde_json::Value representation parity with full replay.
        Value::Number(n) => !n.is_i64() && !n.is_u64(),
        Value::String(s) => s.contains('\0'),
        Value::Array(arr) => arr.iter().any(value_requires_text_encoding),
        Value::Object(map) => map
            .iter()
            .any(|(k, v)| k.contains('\0') || value_requires_text_encoding(v)),
    }
}

fn encode_pg_snapshot_state(state: &Value) -> Result<Value, serde_json::Error> {
    if !value_requires_text_encoding(state) {
        return Ok(serde_json::json!({
            SNAPSHOT_ENVELOPE_MARKER_KEY: SNAPSHOT_ENVELOPE_VERSION,
            SNAPSHOT_ENCODING_KEY: SNAPSHOT_ENCODING_JSONB,
            SNAPSHOT_STATE_KEY: state,
        }));
    }
    let raw_json = serde_json::to_string(state)?;
    Ok(serde_json::json!({
        SNAPSHOT_ENVELOPE_MARKER_KEY: SNAPSHOT_ENVELOPE_VERSION,
        SNAPSHOT_ENCODING_KEY: SNAPSHOT_ENCODING_JSON_TEXT,
        SNAPSHOT_STATE_KEY: raw_json,
    }))
}

fn decode_pg_snapshot_state(state_text: &str) -> Option<Value> {
    let val = serde_json::from_str::<Value>(state_text).ok()?;
    if let Value::Object(ref map) = val
        && map.contains_key(SNAPSHOT_ENVELOPE_MARKER_KEY)
    {
        // Any outer object carrying the envelope marker must match a supported envelope version
        // and encoding; unknown/future versions return `None` (`MissCorruptState`) so the loader
        // falls back to full replay rather than decoding the envelope itself as aggregate state.
        if map.len() != 3
            || map
                .get(SNAPSHOT_ENVELOPE_MARKER_KEY)
                .and_then(Value::as_u64)
                != Some(SNAPSHOT_ENVELOPE_VERSION)
        {
            return None;
        }
        let encoding = map.get(SNAPSHOT_ENCODING_KEY).and_then(Value::as_str)?;
        let inner = map.get(SNAPSHOT_STATE_KEY)?;
        return match encoding {
            SNAPSHOT_ENCODING_JSONB => Some(inner.clone()),
            SNAPSHOT_ENCODING_JSON_TEXT => inner
                .as_str()
                .and_then(|s| serde_json::from_str::<Value>(s).ok()),
            _ => None,
        };
    }
    Some(val)
}

fn decode_snapshot_row(row: &sqlx::postgres::PgRow) -> Result<StoredSnapshot, SnapshotRepoError> {
    let aggregate_type: String = row.try_get("aggregate_type").map_err(map_sqlx_error)?;
    let aggregate_id: String = row.try_get("aggregate_id").map_err(map_sqlx_error)?;
    let last_seq_i64: i64 = row.try_get("last_sequence").map_err(map_sqlx_error)?;
    let schema_ver_i64: i64 = row.try_get("schema_version").map_err(map_sqlx_error)?;
    let state_text: String = row.try_get("state_text").map_err(map_sqlx_error)?;
    let state_bytes_i64: i64 = row.try_get("state_bytes").map_err(map_sqlx_error)?;
    let xmin: String = row.try_get("row_token").map_err(map_sqlx_error)?;

    // Negative sequence or version values from custom tables map to `0` so the loader classifies
    // them as cache misses (`MissCorruptState` / `MissIncompatibleVersion`), while the exact signed
    // database values are preserved in `row_token` so commit can conditionally repair or discard them.
    let last_sequence = u64::try_from(last_seq_i64).unwrap_or(0);
    let schema_version = u64::try_from(schema_ver_i64).unwrap_or(0);
    let fallback_bytes = usize::try_from(state_bytes_i64).unwrap_or(0);
    let state_bytes = serde_json::from_str::<Value>(&state_text)
        .ok()
        .and_then(|v| serde_json::to_vec(&v).ok())
        .map_or(fallback_bytes, |v| v.len());
    let row_token = format!("{last_seq_i64}:{schema_ver_i64}:{xmin}");
    // Any PostgreSQL jsonb value that cannot decode into serde_json::Value (e.g. `1e400`) is
    // represented as `state: None` so `SnapshotEventStore` treats it as `MissCorruptState`, and
    // wrapped NUL-containing JSON snapshots are decoded losslessly.
    let state = decode_pg_snapshot_state(&state_text);

    Ok(StoredSnapshot {
        aggregate_type,
        aggregate_id,
        last_sequence,
        schema_version,
        state,
        state_bytes,
        row_token,
    })
}

fn decode_observed_pg_token(
    obs: &cqrs_es_flow_snapshot::ObservedSnapshot,
) -> Result<(i64, i64, &str), SnapshotRepoError> {
    let mut parts = obs.row_token.splitn(3, ':');
    if let (Some(seq_s), Some(ver_s), Some(xmin)) = (parts.next(), parts.next(), parts.next())
        && let (Ok(seq), Ok(ver)) = (seq_s.parse::<i64>(), ver_s.parse::<i64>())
    {
        return Ok((seq, ver, xmin));
    }
    let seq = i64::try_from(obs.last_sequence).map_err(|_| {
        SnapshotRepoError::Storage(Box::new(CorruptStreamError(
            "observed snapshot sequence exceeded i64".to_owned(),
        )))
    })?;
    let ver = i64::try_from(obs.schema_version).map_err(|_| {
        SnapshotRepoError::Storage(Box::new(CorruptStreamError(
            "observed snapshot version exceeded i64".to_owned(),
        )))
    })?;
    Ok((seq, ver, obs.row_token.as_str()))
}

fn map_sqlx_error(err: sqlx::Error) -> SnapshotRepoError {
    match &err {
        sqlx::Error::Database(db) if db.code().as_deref() == Some("23505") => {
            SnapshotRepoError::Conflict
        }
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::PoolTimedOut => {
            SnapshotRepoError::Connection(Box::new(err))
        }
        _ => SnapshotRepoError::Storage(Box::new(err)),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("corrupt event stream: {0}")]
struct CorruptStreamError(String);

#[derive(Debug, thiserror::Error)]
#[error("injected snapshot fault: {0}")]
struct InjectedFaultError(String);

#[derive(Debug, thiserror::Error)]
#[error("snapshot write lock requires READ COMMITTED transaction isolation, got {0}")]
struct IncompatibleIsolationError(String);

fn corrupt_history<E: std::error::Error>(msg: String) -> AggregateError<E> {
    AggregateError::UnexpectedError(Box::new(CorruptStreamError(msg)))
}
