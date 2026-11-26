//! Schema installation.

use sqlx::PgPool;

use crate::FlowError;

/// The schema script: `flow_log`, `flow_checkpoints`, the trigger function and
/// the installer function. Idempotent.
pub const SCHEMA_SQL: &str = include_str!("../sql/001_flow_log.sql");

/// Options for the capture trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CaptureOptions {
    /// `pg_notify('flow_log', '')` on every insert (folded per transaction).
    pub notify: bool,
    /// Reject (SQLSTATE 40001) an event whose predecessor was logged by a
    /// transaction with a higher xid. See `FINDINGS.md`, "xid ordering".
    pub strict_order: bool,
    /// Copy events already in the table into `flow_log` while installing.
    pub backfill: bool,
}

impl Default for CaptureOptions {
    fn default() -> Self {
        Self {
            notify: true,
            strict_order: false,
            backfill: false,
        }
    }
}

/// Runs [`SCHEMA_SQL`] in the current schema.
pub async fn install_schema(pool: &PgPool) -> Result<(), FlowError> {
    // Serialize concurrent installers (CREATE OR REPLACE FUNCTION races with
    // itself on pg_proc's unique index).
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('flow_install_schema'))")
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(SCHEMA_SQL).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

/// Installs the capture trigger on `events_table` and returns the number of
/// backfilled rows.
///
/// `events_table` is the same string given to postgres-es
/// (`PostgresEventRepository::with_tables`), which splices it into SQL
/// unquoted. It must therefore be `name` or `schema.name` of unquoted
/// identifiers; like Postgres, unquoted names are folded to lower case.
pub async fn install_capture(
    pool: &PgPool,
    events_table: &str,
    options: CaptureOptions,
) -> Result<u64, FlowError> {
    let (schema, table) = parse_table_name(events_table)?;
    let mut args: Vec<&str> = Vec::new();
    if !options.notify {
        args.push("no_notify");
    }
    if options.strict_order {
        args.push("strict_order");
    }
    let copied: i64 = sqlx::query_scalar(
        "SELECT flow_install_capture(coalesce($1, current_schema()), $2, $3, $4)",
    )
    .bind(schema)
    .bind(table)
    .bind(&args)
    .bind(options.backfill)
    .fetch_one(pool)
    .await?;
    Ok(u64::try_from(copied).unwrap_or(0))
}

/// Splits and validates `[schema.]table`, folding to lower case as Postgres
/// does for unquoted identifiers.
pub fn parse_table_name(name: &str) -> Result<(Option<String>, String), FlowError> {
    let invalid = || FlowError::InvalidIdentifier(name.to_owned());
    let mut parts = name.split('.');
    let first = parts.next().ok_or_else(invalid)?;
    let second = parts.next();
    if parts.next().is_some() {
        return Err(invalid());
    }
    let check = |ident: &str| -> Result<String, FlowError> {
        let mut chars = ident.chars();
        let ok_first = chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
        let ok_rest = chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$');
        // NAMEDATALEN - 1
        if ok_first && ok_rest && ident.len() <= 63 {
            Ok(ident.to_ascii_lowercase())
        } else {
            Err(invalid())
        }
    };
    match second {
        None => Ok((None, check(first)?)),
        Some(table) => Ok((Some(check(first)?), check(table)?)),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_table_name;

    #[test]
    fn identifiers() {
        assert_eq!(
            parse_table_name("events").ok(),
            Some((None, "events".into()))
        );
        assert_eq!(
            parse_table_name("App.Domain_Events").ok(),
            Some((Some("app".into()), "domain_events".into()))
        );
        for bad in [
            "",
            "1events",
            "ev ents",
            "events;drop table x",
            "a.b.c",
            "\"events\"",
            ".events",
            "events.",
            &"x".repeat(64),
        ] {
            assert!(parse_table_name(bad).is_err(), "{bad:?} accepted");
        }
    }
}
