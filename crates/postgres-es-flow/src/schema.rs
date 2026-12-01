//! The schema migrations and their private ledger.
//!
//! [`migrate`] does not use `sqlx::migrate::Migrator`: that keeps its ledger in the
//! application's `_sqlx_migrations` table under plain version numbers, so it cannot share a
//! database with the application's own sqlx migrations (whichever ran second would fail with
//! `VersionMissing`). Here the ledger is `flow_schema_migrations`, owned by this crate, and
//! `_sqlx_migrations` is never read or written.

use cqrs_es_flow::FlowError;
use sqlx::{Executor, PgConnection, PgPool};

/// One schema migration: plain SQL, applied in `version` order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Migration {
    /// Ordinal, starting at 1 and increasing by 1.
    pub version: i64,
    /// Short name (the file name without the version prefix).
    pub description: &'static str,
    /// The migration script. It may hold several statements and runs in one transaction.
    pub sql: &'static str,
}

/// The schema migrations, in the order they must be applied.
///
/// For applications that manage their schema with another tool (Flyway, `refinery`, plain
/// `psql`, ...): copy these scripts into your own pipeline, in order, each once. A database
/// migrated this way has no `flow_schema_migrations` ledger, so do not call [`migrate`] on it
/// afterwards. Calling it would try to apply the scripts a second time. Pick one of the two.
///
/// New releases append migrations; the scripts of earlier versions stay as they are.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        description: "initial",
        sql: include_str!("../migrations/0001_initial.sql"),
    },
    Migration {
        version: 2,
        description: "capture_unrepresentable_escapes",
        sql: include_str!("../migrations/0002_capture_unrepresentable_escapes.sql"),
    },
    Migration {
        version: 3,
        description: "retention_and_erasure",
        sql: include_str!("../migrations/0003_retention_and_erasure.sql"),
    },
    Migration {
        version: 4,
        description: "prune_locking",
        sql: include_str!("../migrations/0004_prune_locking.sql"),
    },
    Migration {
        version: 5,
        description: "capture_status",
        sql: include_str!("../migrations/0005_capture_status.sql"),
    },
    Migration {
        version: 6,
        description: "diagnostic_order",
        sql: include_str!("../migrations/0006_diagnostic_order.sql"),
    },
];

/// The transaction-level advisory lock key that serializes [`migrate`] across processes
/// (`pg_advisory_xact_lock(key)`): the bytes of `"cqrsflow"`. An application that takes
/// advisory locks of its own must not use this key.
pub const MIGRATE_LOCK_KEY: i64 = 0x6371_7273_666C_6F77;

/// The ledger of [`migrate`]: one row per applied migration.
const LEDGER_DDL: &str = "
CREATE TABLE IF NOT EXISTS flow_schema_migrations (
    version     bigint      PRIMARY KEY,
    description text        NOT NULL,
    checksum    bytea       NOT NULL,  -- sha256 of the script as applied
    applied_at  timestamptz NOT NULL DEFAULT clock_timestamp()
)";

fn storage(err: sqlx::Error) -> FlowError {
    FlowError::storage(err)
}

/// Takes the migration lock for the rest of the transaction.
async fn lock(conn: &mut PgConnection) -> Result<(), FlowError> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(MIGRATE_LOCK_KEY)
        .execute(&mut *conn)
        .await
        .map_err(storage)?;
    Ok(())
}

/// sha256 of a script, computed by the server (no hashing dependency).
pub(crate) async fn checksum(conn: &mut PgConnection, sql: &str) -> Result<Vec<u8>, sqlx::Error> {
    sqlx::query_scalar("SELECT sha256(convert_to($1, 'UTF8'))")
        .bind(sql)
        .fetch_one(&mut *conn)
        .await
}

/// Checks the ledger row of `migration`, if there is one: `Ok(true)` if applied and unchanged,
/// `Ok(false)` if not applied yet, an error if the script differs from the applied one.
async fn applied(conn: &mut PgConnection, migration: &Migration) -> Result<bool, FlowError> {
    let stored: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT checksum FROM flow_schema_migrations WHERE version = $1")
            .bind(migration.version)
            .fetch_optional(&mut *conn)
            .await
            .map_err(storage)?;
    let Some(stored) = stored else {
        return Ok(false);
    };
    if stored != checksum(&mut *conn, migration.sql).await.map_err(storage)? {
        return Err(FlowError::Invalid(format!(
            "flow migration {} (`{}`) was applied with different contents than this version of \
             postgres-es-flow ships (checksum mismatch in flow_schema_migrations); refusing to \
             continue. Restore the original script or migrate the database by hand",
            migration.version, migration.description
        )));
    }
    Ok(true)
}

/// Creates or upgrades the `flow_*` schema.
///
/// Applies every [`MIGRATIONS`] entry that the ledger table `flow_schema_migrations` does not
/// list yet, in order, one transaction per migration. The ledger is this crate's own, so
/// this works in a database that also holds the application's sqlx migrations
/// (`_sqlx_migrations`, which is left untouched), in either order. It is safe to call
/// concurrently from several processes: they serialize on the advisory lock
/// [`MIGRATE_LOCK_KEY`] and the later ones find the work done. It is idempotent.
///
/// Tables are created in the connection's default schema (`search_path`).
///
/// # Errors
///
/// * [`FlowError::Invalid`] naming the version if an applied migration's script differs from
///   the one this crate ships (its checksum changed), or if the ledger lists a version this
///   crate does not know (the database was migrated by a newer release). Nothing is changed.
/// * [`FlowError::Storage`] if a statement fails; that migration's transaction rolls back and
///   the earlier ones stay applied.
///
/// A database whose schema was applied from [`MIGRATIONS`] by another tool has no ledger: do
/// not call this on it.
pub async fn migrate(pool: &PgPool) -> Result<(), FlowError> {
    let mut tx = pool.begin().await.map_err(storage)?;
    lock(&mut tx).await?;
    sqlx::query(LEDGER_DDL)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
    // Fail before changing anything if the ledger and this crate disagree.
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM flow_schema_migrations ORDER BY version")
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
    if let Some(unknown) = versions
        .iter()
        .find(|v| !MIGRATIONS.iter().any(|m| m.version == **v))
    {
        return Err(FlowError::Invalid(format!(
            "flow_schema_migrations lists migration {unknown}, which this version of \
             postgres-es-flow does not know (the database was migrated by a newer release)"
        )));
    }
    for migration in MIGRATIONS {
        applied(&mut tx, migration).await?;
    }
    tx.commit().await.map_err(storage)?;

    for migration in MIGRATIONS {
        let mut tx = pool.begin().await.map_err(storage)?;
        lock(&mut tx).await?;
        // Re-checked under the lock: another process may have applied it since.
        if applied(&mut tx, migration).await? {
            continue;
        }
        // `Executor::execute` with the script as a plain string (simple query protocol, so a
        // multi-statement script works). `sqlx::raw_sql` here makes the future non-`Send`
        // (a rustc higher-ranked-lifetime limitation), which would stop callers spawning `migrate`.
        (&mut *tx).execute(migration.sql).await.map_err(storage)?;
        let sum = checksum(&mut tx, migration.sql).await.map_err(storage)?;
        sqlx::query(
            "INSERT INTO flow_schema_migrations (version, description, checksum)
             VALUES ($1, $2, $3)",
        )
        .bind(migration.version)
        .bind(migration.description)
        .bind(sum)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        tx.commit().await.map_err(storage)?;
        tracing::info!(
            version = migration.version,
            description = migration.description,
            "applied flow migration"
        );
    }
    Ok(())
}
