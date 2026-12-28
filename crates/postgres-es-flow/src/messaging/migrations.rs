use crate::{Migration, schema};
use cqrs_es_flow::FlowError;
use sqlx::{Acquire, Executor, PgConnection, Postgres};

/// Outbox table and ready index for external schema tools.
pub const OUTBOX_SCHEMA: &str = include_str!("0001_outbox.sql");

/// Original combined DDL for external schema tools. Prefer [`migrate`] for managed upgrades.
pub const SCHEMA: &str = concat!(
    include_str!("0001_outbox.sql"),
    "\n",
    include_str!("0001_violations.sql"),
    "\n",
    include_str!("0001_inbox.sql"),
);

struct Component {
    name: &'static str,
    migrations: &'static [Migration],
}

const OUTBOX: Component = Component {
    name: "outbox",
    migrations: &[Migration {
        version: 1,
        description: "outbox",
        sql: OUTBOX_SCHEMA,
    }],
};
const VIOLATIONS: Component = Component {
    name: "violations",
    migrations: &[
        Migration {
            version: 1,
            description: "violations",
            sql: include_str!("0001_violations.sql"),
        },
        Migration {
            version: 2,
            description: "violation resolution",
            sql: include_str!("0002_violations.sql"),
        },
    ],
};
const COMMANDS: Component = Component {
    name: "commands",
    migrations: &[Migration {
        version: 1,
        description: "recoverable commands",
        sql: include_str!("0001_commands.sql"),
    }],
};
/// Opt in to the recoverable command inbox independently of transactional messaging.
pub async fn migrate_commands<'a>(
    db: impl Acquire<'a, Database = Postgres>,
) -> Result<(), FlowError> {
    install(db, &[COMMANDS]).await
}

const INBOX: Component = Component {
    name: "inbox",
    migrations: &[Migration {
        version: 1,
        description: "inbox",
        sql: include_str!("0001_inbox.sql"),
    }],
};

/// Install or upgrade all integration messaging tables in one transaction.
///
/// Pass `&pool` for a standalone transaction or `&mut tx` for a savepoint in an
/// application migration. The same applies to the component-specific installers.
///
/// Independent of [`crate::migrate`]. Calls serialize on [`crate::MIGRATE_LOCK_KEY`].
/// Each component has its own version history in `flow_messaging_migrations`.
/// A full install can follow a partial one. Existing compatible tables are retained.
///
/// # Errors
/// Returns [`FlowError::Invalid`] for incompatible tables or migration history and
/// [`FlowError::Storage`] for database errors. Any error rolls back the whole call.
pub async fn migrate<'a>(db: impl Acquire<'a, Database = Postgres>) -> Result<(), FlowError> {
    install(db, &[OUTBOX, VIOLATIONS, INBOX]).await
}

/// Install only the transactional outbox and its ready index.
/// For `malformed = record`, also call [`migrate_violations`].
///
/// # Errors
/// See [`migrate`]. Only the outbox history is checked.
pub async fn migrate_outbox<'a>(
    db: impl Acquire<'a, Database = Postgres>,
) -> Result<(), FlowError> {
    install(db, &[OUTBOX]).await
}

/// Install only the inbox and delivery receipts.
///
/// # Errors
/// See [`migrate`]. Only the inbox history is checked.
pub async fn migrate_inbox<'a>(db: impl Acquire<'a, Database = Postgres>) -> Result<(), FlowError> {
    install(db, &[INBOX]).await
}

/// Install only the records for events skipped by `#[outbox(malformed = record)]`.
///
/// # Errors
/// See [`migrate`]. Only the violations history is checked.
pub async fn migrate_violations<'a>(
    db: impl Acquire<'a, Database = Postgres>,
) -> Result<(), FlowError> {
    install(db, &[VIOLATIONS]).await
}

async fn install<'a>(
    db: impl Acquire<'a, Database = Postgres>,
    components: &[Component],
) -> Result<(), FlowError> {
    let mut tx = db.begin().await.map_err(FlowError::storage)?;
    schema::lock(&mut tx).await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS flow_messaging_migrations (
            component text NOT NULL,
            version bigint NOT NULL,
            description text NOT NULL,
            checksum bytea NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (component, version)
        )",
    )
    .execute(&mut *tx)
    .await
    .map_err(FlowError::storage)?;
    for component in components {
        apply(&mut tx, component).await?;
    }
    tx.commit().await.map_err(FlowError::storage)
}

/// Check the managed outbox history and required table and index without modifying them.
///
/// # Errors
/// Returns [`FlowError::Invalid`] for pending or incompatible migrations or schema
/// drift and [`FlowError::Storage`] on database errors, including a missing ledger.
pub async fn verify_outbox(conn: &mut PgConnection) -> Result<(), FlowError> {
    if applied(conn, &OUTBOX).await? != OUTBOX.migrations.len() {
        return Err(FlowError::Invalid("pending outbox migrations".into()));
    }
    check_schema(conn, OUTBOX.name).await
}

async fn applied(conn: &mut PgConnection, component: &Component) -> Result<usize, FlowError> {
    let name = component.name;
    let history: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT version, checksum FROM flow_messaging_migrations
         WHERE component = $1 ORDER BY version",
    )
    .bind(name)
    .fetch_all(&mut *conn)
    .await
    .map_err(FlowError::storage)?;

    for (i, (version, stored)) in history.iter().enumerate() {
        let Some(migration) = component
            .migrations
            .get(i)
            .filter(|m| m.version == *version)
        else {
            return Err(FlowError::Invalid(format!(
                "unknown or out-of-order messaging migration {name} {version}"
            )));
        };
        let sum = schema::checksum(conn, migration.sql)
            .await
            .map_err(FlowError::storage)?;
        if *stored != sum {
            return Err(FlowError::Invalid(format!(
                "checksum mismatch for messaging migration {name} {version}"
            )));
        }
    }

    Ok(history.len())
}

async fn apply(conn: &mut PgConnection, component: &Component) -> Result<(), FlowError> {
    let count = applied(conn, component).await?;
    for migration in &component.migrations[count..] {
        (&mut *conn)
            .execute(migration.sql)
            .await
            .map_err(FlowError::storage)?;
        let sum = schema::checksum(conn, migration.sql)
            .await
            .map_err(FlowError::storage)?;
        sqlx::query(
            "INSERT INTO flow_messaging_migrations (component, version, description, checksum)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(component.name)
        .bind(migration.version)
        .bind(migration.description)
        .bind(sum)
        .execute(&mut *conn)
        .await
        .map_err(FlowError::storage)?;
    }

    check_schema(conn, component.name).await
}

// IF NOT EXISTS alone would silently adopt older, incompatible manual installations.
async fn check_schema(conn: &mut PgConnection, name: &str) -> Result<(), FlowError> {
    if name == "commands" {
        return super::Commands::verify_tables(
            conn,
            "flow_command_inbox",
            "flow_command_violations",
        )
        .await;
    }
    let compatible: bool = sqlx::query_scalar(include_str!("compatible.sql"))
        .bind(name)
        .fetch_one(conn)
        .await
        .map_err(FlowError::storage)?;
    if !compatible {
        return Err(FlowError::Invalid(format!(
            "incompatible messaging {name} schema"
        )));
    }
    Ok(())
}
