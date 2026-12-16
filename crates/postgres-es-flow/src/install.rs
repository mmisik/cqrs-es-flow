//! Installing the capture trigger on the postgres-es events table.

use cqrs_es_flow::FlowError;

/// Options for [`install_capture`].
///
/// Non-exhaustive: start from [`CaptureOptions::default`] and change fields with the `with_*`
/// setters. The fields stay public for reading.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct CaptureOptions {
    /// `pg_notify('flow_log', '')` on every insert. Off by default: NOTIFY serializes the
    /// commits of all notifying transactions cluster-wide (30–75 % write throughput in the
    /// design-phase benchmarks). Polling works without it.
    pub notify: bool,
    /// Reject (SQLSTATE 40001, retryable) an event whose predecessor was logged by a later
    /// xid. Only needed if something writes events after acquiring an xid in the same
    /// transaction; stock postgres-es does not.
    pub strict_order: bool,
    /// Copy existing events into `flow_log` in the same transaction as `CREATE TRIGGER`.
    /// Installing on a non-empty table without backfill is refused.
    pub backfill: bool,
    /// Receiver-side command deduplication (the `flow_commands` ledger). On by default.
    ///
    /// An inserted event whose metadata carries `flow.command_id` records
    /// `(aggregate_type, aggregate_id, command_id)` in the same transaction. A second
    /// transaction committing events for the same triple is refused with SQLSTATE `FLW01`
    /// (message prefix `flow_duplicate_command:`) and rolls back entirely; postgres-es returns
    /// it as `AggregateError::UnexpectedError`, which
    /// [`cqrs_es_flow::is_duplicate_command`] recognises. Events without the key cost nothing
    /// but a JSON lookup; events with it cost one indexed insert. Existing events are not
    /// backfilled into the ledger. See the "Idempotency contract" section of the README.
    pub dedupe_commands: bool,
}

impl Default for CaptureOptions {
    fn default() -> Self {
        Self {
            notify: false,
            strict_order: false,
            backfill: true,
            dedupe_commands: true,
        }
    }
}

impl CaptureOptions {
    /// Sets [`notify`](Self::notify).
    pub fn with_notify(mut self, notify: bool) -> Self {
        self.notify = notify;
        self
    }

    /// Sets [`strict_order`](Self::strict_order).
    pub fn with_strict_order(mut self, strict_order: bool) -> Self {
        self.strict_order = strict_order;
        self
    }

    /// Sets [`backfill`](Self::backfill).
    pub fn with_backfill(mut self, backfill: bool) -> Self {
        self.backfill = backfill;
        self
    }

    /// Sets [`dedupe_commands`](Self::dedupe_commands).
    pub fn with_dedupe_commands(mut self, dedupe_commands: bool) -> Self {
        self.dedupe_commands = dedupe_commands;
        self
    }
}

/// Installs (or replaces) the trigger that copies rows of `events_table` into `flow_log`, and
/// returns how many existing events were backfilled.
///
/// `events_table` is the name given to `PostgresEventRepository::with_tables` (default
/// `"events"`), optionally schema-qualified. postgres-es splices it into its SQL unquoted, so it
/// must be `name` or `schema.name` of plain identifiers (`[A-Za-z_][A-Za-z0-9_$]*`, at most 63
/// bytes); like Postgres it is folded to lower case. Anything else is
/// [`FlowError::Invalid`].
///
/// Besides the row trigger it installs an `AFTER TRUNCATE` trigger that empties `flow_log` when
/// the events table is truncated (checkpoints stay valid; if several events tables feed one
/// `flow_log`, truncating any of them empties the copy of all). If aggregate snapshots are enabled,
/// `TRUNCATE` on `events` does **not** clear `aggregate_snapshots`: stop concurrent snapshot
/// writers and truncate `aggregate_snapshots` together with `events`. Re-installing replaces both.
///
/// What the trigger does to an event is described in the README: a NUL (`\u0000`) or a lone
/// surrogate escape in the payload or metadata becomes U+FFFD in the `flow_log` copy only, and an
/// event whose `(aggregate_type, aggregate_id, sequence)` is still in `flow_log` (its aggregate's
/// events were deleted) is refused with SQLSTATE `FLW02` and the stable
/// [`cqrs_es_flow::CAPTURE_CONFLICT_MARKER`](cqrs_es_flow) message marker, matchable with
/// [`cqrs_es_flow::is_capture_conflict`], until
/// [`forget_aggregate`](crate::forget_aggregate) is called. Triggers do not fire under
/// `session_replication_role = replica` (data-only `pg_restore`, logical replication apply):
/// restore `flow_log` with `events`.
///
/// Backfill, trigger creation and registration in `flow_capture_tables` run in the same
/// transaction, under a lock that blocks inserts until commit. The first install on a non-empty table
/// without `backfill` is refused with [`FlowError::Invalid`]: the ordering guard would park on
/// the first new event of every existing aggregate. Re-installing (to change options) is always
/// allowed. Run it after [`migrate`](crate::migrate), in the schema where `flow_log` lives (the
/// pool's `search_path`).
///
/// The executor may be a pool (the statements commit on their own) or your transaction — pass
/// `&mut *tx` to make the install — in particular the backfill's copies — atomic with the
/// caller's own statements in that transaction, such as re-erasing flow copies the backfill
/// must not leave behind.
pub async fn install_capture<'e, E>(
    executor: E,
    events_table: &str,
    options: CaptureOptions,
) -> Result<u64, FlowError>
where
    E: sqlx::PgExecutor<'e>,
{
    let (schema, table) = parse_table_name(events_table)?;
    let args = capture_args(options);
    let copied: Result<i64, sqlx::Error> = sqlx::query_scalar(
        "SELECT flow_install_capture(coalesce($1, current_schema()), $2, $3, $4)",
    )
    .bind(schema)
    .bind(table)
    .bind(&args)
    .bind(options.backfill)
    .fetch_one(executor)
    .await;
    match copied {
        Ok(copied) => Ok(u64::try_from(copied).unwrap_or(0)),
        Err(sqlx::Error::Database(db))
            if matches!(db.code().as_deref(), Some("22023" | "42P01")) =>
        {
            Err(FlowError::Invalid(db.message().to_owned()))
        }
        Err(e) => Err(FlowError::storage(e)),
    }
}

pub(crate) fn capture_args(options: CaptureOptions) -> Vec<&'static str> {
    let mut args = Vec::new();
    if options.notify {
        args.push("notify");
    }
    if options.strict_order {
        args.push("strict_order");
    }
    if options.dedupe_commands {
        args.push("dedupe_commands");
    }
    args
}

/// Splits and validates `[schema.]table`, folding to lower case as Postgres does for unquoted
/// identifiers.
pub(crate) fn parse_table_name(name: &str) -> Result<(Option<String>, String), FlowError> {
    let invalid = || {
        FlowError::Invalid(format!(
            "`{name}` is not a plain [schema.]table identifier (it is spliced into SQL unquoted)"
        ))
    };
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
