//! Reading and reporting workflow instances: filters, keyset paging, one instance's view and
//! per-status counts.
//!
//! These are the query side of the store SPI, next to the write side (spawn, claim,
//! `finish_step`) and the operator side (`operate`, `history`). They are plain reads of
//! committed rows: a backend must not take the locks the matcher and the due queue use, and a
//! query must never wait for a worker (committed rows only; see `docs/notes/runtime.md`).
//!
//! Two stances the backends share:
//!
//! * **Ordering is `(created_at DESC, id DESC)`, paged by keyset.** The pair is unique and never
//!   changes for an existing instance, so a page never shifts while the caller walks it and the
//!   same data always yields the same order. `updated_at` changes as instances progress and
//!   would shift offset pages, so it is not part of the order.
//! * **Payloads stay out by default.** Listing carries the envelope
//!   ([`InstanceMeta`]) only — never a step state or the stored wake value (a woken instance's
//!   wake holds the event payload). [`instance_view`](super::FlowStore::instance_view) reports
//!   the wake as its kind string and history without `detail` unless the caller opts in; the
//!   opt-in also stops omitting the column server-side. Step state is part of
//!   `instance_view` on purpose: an operator looking at one instance asked for that instance's
//!   data, and it is the same exposure [`FlowStore::instance`](super::FlowStore::instance)
//!   already has.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::{HistoryEntry, InstanceMeta, WorkflowStatus};

/// The page size `list_instances` uses when the filter's `limit` is unset (`0`).
const DEFAULT_PAGE: usize = 50;

/// The hard page cap of `list_instances`. Larger `limit` values are clamped to this.
const MAX_PAGE: usize = 500;

/// The history size `instance_view` uses when `history_limit` is unset (`0`).
const DEFAULT_HISTORY: usize = 20;

/// Where a page of [`FlowStore::list_instances`](super::FlowStore::list_instances) continues:
/// the `(created_at, id)` of the page's last instance. Build one from a page's
/// `next_cursor`; the fields are public so tests and tools can read them.
///
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct InstanceCursor {
    /// `created_at` of the instance the page ended on.
    pub created_at: DateTime<Utc>,
    /// Its id.
    pub id: Uuid,
}

impl InstanceCursor {
    /// A cursor on `(created_at, id)`.
    pub fn new(created_at: DateTime<Utc>, id: Uuid) -> Self {
        Self { created_at, id }
    }
}

/// Truncates `t` to a whole microsecond — the canonical precision of the instance timestamps.
///
/// This is exactly what the Postgres backend's own binds carry: sqlx encodes a timestamp as
/// whole microseconds since the epoch (`TimeDelta::num_microseconds`, which truncates), so a
/// `timestamptz` column holds the truncated instant and a bound bound from Rust is compared
/// truncated too. The mem store stores the same instants, and [`InstanceFilter::matches`]
/// reads bounds at the same precision, so every backend stores, orders and answers filters
/// identically, no matter how fine the input clock ticks (see `docs/notes/runtime.md`,
/// "Instance queries").
pub(crate) fn stored_instant(t: DateTime<Utc>) -> DateTime<Utc> {
    let micros = (t - DateTime::UNIX_EPOCH)
        .num_microseconds()
        .unwrap_or_else(|| t.timestamp_micros());
    DateTime::from_timestamp_micros(micros).unwrap_or(t)
}

/// Filters and paging for [`FlowStore::list_instances`](super::FlowStore::list_instances).
///
/// Every field starts unset (`Default`); set the ones you need with the `with_*` setters. The
/// filters are ANDed. `Default` lists every instance, newest first, 50 per page.
///
/// Time windows are half-open: `created_from` is inclusive (`created_at >= from`),
/// `created_until` exclusive (`created_at < until`), so consecutive windows
/// (`[a, b)`, `[b, c)`) never overlap or skip an instant; the same for the `updated_*` pair.
///
/// Timestamps are compared as **microsecond instants**: stored instants and filter bounds
/// alike are truncated to whole microseconds — exactly what the Postgres backend's own binds
/// carry (`stored_instant`) — so a filter means the same thing on every backend, down to the
/// nanosecond of the bound.
///
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct InstanceFilter {
    /// Only this workflow (`Workflow::NAME`); unset: any.
    pub workflow: Option<String>,
    /// Only these statuses; empty: any.
    pub statuses: Vec<WorkflowStatus>,
    /// `created_at >= created_from`.
    pub created_from: Option<DateTime<Utc>>,
    /// `created_at < created_until`.
    pub created_until: Option<DateTime<Utc>>,
    /// `updated_at >= updated_from`.
    pub updated_from: Option<DateTime<Utc>>,
    /// `updated_at < updated_until`.
    pub updated_until: Option<DateTime<Utc>>,
    /// Keyset: only instances ordered strictly after this cursor (the previous page's
    /// `next_cursor`). Unset: from the beginning.
    pub after: Option<InstanceCursor>,
    /// Page size: `0` means the default of 50; larger values are clamped to 500. A page never
    /// returns more rows than this, and the query carries a `LIMIT` of exactly it.
    pub limit: usize,
}

impl InstanceFilter {
    /// Only instances of `workflow` (`Workflow::NAME`).
    pub fn with_workflow(mut self, workflow: impl Into<String>) -> Self {
        self.workflow = Some(workflow.into());
        self
    }

    /// Only instances whose status is one of `statuses`.
    pub fn with_statuses(mut self, statuses: impl IntoIterator<Item = WorkflowStatus>) -> Self {
        self.statuses = statuses.into_iter().collect();
        self
    }

    /// Only instances whose status is `status`.
    pub fn with_status(mut self, status: WorkflowStatus) -> Self {
        self.statuses = vec![status];
        self
    }

    /// Only instances created at or after `from` (inclusive).
    pub fn with_created_from(mut self, from: DateTime<Utc>) -> Self {
        self.created_from = Some(from);
        self
    }

    /// Only instances created before `until` (exclusive).
    pub fn with_created_until(mut self, until: DateTime<Utc>) -> Self {
        self.created_until = Some(until);
        self
    }

    /// Only instances last changed at or after `from` (inclusive).
    pub fn with_updated_from(mut self, from: DateTime<Utc>) -> Self {
        self.updated_from = Some(from);
        self
    }

    /// Only instances last changed before `until` (exclusive).
    pub fn with_updated_until(mut self, until: DateTime<Utc>) -> Self {
        self.updated_until = Some(until);
        self
    }

    /// Continues after `cursor` (the previous page's `next_cursor`).
    pub fn with_after(mut self, cursor: Option<InstanceCursor>) -> Self {
        self.after = cursor;
        self
    }

    /// At most `limit` instances per page (`0` means the default of 50; larger values are
    /// clamped to 500).
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// The effective page size: `0` means the default of 50, anything above 500 is clamped to
    /// 500. This is what the backends `LIMIT` the query to, and the one definition of the
    /// clamp.
    pub fn page_size(&self) -> usize {
        if self.limit == 0 {
            DEFAULT_PAGE
        } else {
            self.limit.min(MAX_PAGE)
        }
    }

    /// Whether `meta` passes every filter: the one definition of the filter semantics, which
    /// the backends share (`MemFlowStore` calls it; `PgFlowStore` expresses the same
    /// predicates in SQL and its tests check the two against each other). A third-party
    /// backend can use it the same way. The instants are compared at microsecond precision
    /// (see the [struct docs](Self)).
    pub fn matches(&self, meta: &InstanceMeta) -> bool {
        // The stored instants at the precision every backend keeps; a store that already keeps
        // microseconds (both shipped ones) is truncated in place.
        let created_at = stored_instant(meta.created_at);
        let updated_at = stored_instant(meta.updated_at);
        let mut pass = true;
        pass &= self.workflow.as_deref().is_none_or(|w| meta.workflow == w);
        pass &= self.statuses.is_empty() || self.statuses.contains(&meta.status);
        pass &= self
            .created_from
            .is_none_or(|from| created_at >= stored_instant(from));
        pass &= self
            .created_until
            .is_none_or(|until| created_at < stored_instant(until));
        pass &= self
            .updated_from
            .is_none_or(|from| updated_at >= stored_instant(from));
        pass &= self
            .updated_until
            .is_none_or(|until| updated_at < stored_instant(until));
        if let Some(cursor) = &self.after {
            // The keyset: strictly after the cursor in the listing's order, which is newest
            // first, so strictly smaller as a `(created_at, id)` tuple. The cursor is a stored
            // instant (the page's last row), truncated like the meta's.
            pass &= (created_at, meta.id) < (stored_instant(cursor.created_at), cursor.id);
        }
        pass
    }
}

/// One page of [`FlowStore::list_instances`](super::FlowStore::list_instances).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct InstancePage {
    /// The instances of this page, ordered `(created_at DESC, id DESC)`, at most the filter's
    /// effective limit of them. Envelopes only: never a step state or a wake payload.
    pub instances: Vec<InstanceMeta>,
    /// Pass this as [`InstanceFilter::after`] for the next page. `None` when the page reached
    /// the end (the query fetched one row beyond the limit and none came back).
    pub next_cursor: Option<InstanceCursor>,
}

impl InstancePage {
    /// A page of `instances` with `next_cursor` (the last instance's cursor when a further page
    /// exists).
    pub fn new(instances: Vec<InstanceMeta>, next_cursor: Option<InstanceCursor>) -> Self {
        Self {
            instances,
            next_cursor,
        }
    }
}

/// Options of [`FlowStore::instance_view`](super::FlowStore::instance_view).
///
/// `Default` bounds the history at 20 entries and omits history detail; [`InstanceView`]
/// documents what each field carries and why.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct InstanceViewOptions {
    /// How many history entries to report, newest first: `0` means the default of 20.
    pub history_limit: usize,
    /// Include history `detail` (error texts, operator reasons, actor names — consumer data).
    /// `false`: the entries carry `detail = null` and the backend does not even read the
    /// column. `true`: the detail is whatever the runtime stored.
    pub history_detail: bool,
}

impl InstanceViewOptions {
    /// Report at most `history_limit` history entries (`0` means the default of 20), newest
    /// first.
    pub fn with_history_limit(mut self, history_limit: usize) -> Self {
        self.history_limit = history_limit;
        self
    }

    /// Include history `detail` (`false` omits it: `detail = null`).
    pub fn with_history_detail(mut self, history_detail: bool) -> Self {
        self.history_detail = history_detail;
        self
    }

    /// The effective history size: `0` means the default of 20. This is what the backends bound
    /// the history query to, and the one definition of that default.
    pub fn history_size(&self) -> usize {
        if self.history_limit == 0 {
            DEFAULT_HISTORY
        } else {
            self.history_limit
        }
    }
}

/// One workflow instance for an operator view: envelope, state, why its step runs, history.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct InstanceView {
    /// The envelope (status, step, attempts, polls, `run_at`, error, timestamps, lineage).
    pub meta: InstanceMeta,
    /// The current step's state — the workflow's own data for this one instance.
    pub state: Value,
    /// Why the current (or next) step runs: the wake's *kind* — `started`, `continued`,
    /// `timer`, `nudged`, `event`, `wait_expired` — never a payload. A waiting instance is
    /// stored with the wake it will be woken by (`wait_expired` until an event arrives), so a
    /// kind of `event` means the step was woken by an event whose payload the API does not
    /// carry.
    pub wake: String,
    /// Recent history, newest first, bounded by the options (default 20). `detail` is `null`
    /// unless [`InstanceViewOptions::history_detail`] was set; then it is whatever the runtime
    /// stored for the entry (error texts, operator reasons and actors — consumer data).
    pub history: Vec<HistoryEntry>,
}

impl InstanceView {
    /// A view of an instance with `meta`, `state`, `wake` and `history`.
    pub fn new(meta: InstanceMeta, state: Value, wake: String, history: Vec<HistoryEntry>) -> Self {
        Self {
            meta,
            state,
            wake,
            history,
        }
    }
}

/// Per-status instance counts of one workflow, for dashboards and queues.
///
/// [`FlowStore::instance_summary`](super::FlowStore::instance_summary) returns one of these per
/// workflow, ordered by workflow name.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct InstanceCounts {
    /// `Workflow::NAME`.
    pub workflow: String,
    /// Instances due at their `run_at`.
    pub ready: u64,
    /// Instances claimed by a worker.
    pub running: u64,
    /// Instances waiting for an event.
    pub waiting: u64,
    /// Instances finished with `Done`.
    pub completed: u64,
    /// Instances finished with `Fail`, a fatal error or exhausted retries.
    pub failed: u64,
    /// Instances an operator terminated.
    pub cancelled: u64,
    /// The sum of the status counts.
    pub total: u64,
}

impl InstanceCounts {
    /// Counts for `workflow` with the given per-status numbers; [`total`](Self::total) is their
    /// sum.
    pub fn new(
        workflow: impl Into<String>,
        ready: u64,
        running: u64,
        waiting: u64,
        completed: u64,
        failed: u64,
        cancelled: u64,
    ) -> Self {
        let total = ready + running + waiting + completed + failed + cancelled;
        Self {
            workflow: workflow.into(),
            ready,
            running,
            waiting,
            completed,
            failed,
            cancelled,
            total,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{InstanceFilter, stored_instant};
    use crate::store::{InstanceMeta, WorkflowStatus};
    use chrono::{TimeZone, Utc};
    use uuid::Uuid;

    /// `2026-01-01T00:00:00 + nanos ns`.
    fn nano(secs: i64, nanos: u32) -> chrono::DateTime<Utc> {
        Utc.timestamp_opt(secs, nanos).single().unwrap()
    }

    fn meta(created_at: chrono::DateTime<Utc>) -> InstanceMeta {
        InstanceMeta::new(
            Uuid::new_v4(),
            "conformance",
            "Start",
            WorkflowStatus::Ready,
            created_at,
        )
    }

    /// The canonical precision is what the Postgres backend's binds carry: sqlx encodes a
    /// timestamp as whole microseconds since the epoch, truncating sub-microsecond nanoseconds
    /// before the server sees the value.
    #[test]
    fn stored_instants_truncate_to_the_wire_precision() {
        let s = 1_767_225_600;
        for (nanos, stored) in [
            (400, 0),
            (500, 0),
            (900, 0),
            (1_000, 1_000),
            (1_900, 1_000),
            (2_500, 2_000),
        ] {
            assert_eq!(
                stored_instant(nano(s, nanos)),
                nano(s, u32::try_from(stored).unwrap()),
                "{nanos} ns must truncate to {stored} ns"
            );
        }
        // Whole microseconds are kept as they are.
        assert_eq!(stored_instant(nano(s, 7_000)), nano(s, 7_000));
    }

    /// The reviewer's failing case (2026-11-30, P3-N1), on the definition itself: a bound with
    /// sub-microsecond precision means the same thing below one microsecond as the Postgres
    /// listing (stored instant and bound both truncated to whole microseconds).
    #[test]
    fn matches_answers_the_postgres_listing_below_one_microsecond() {
        let s = 1_767_225_600;
        // Spawned at 900 ns, stored (on both backends) at +0 us.
        let spawned = meta(nano(s, 900));
        // Exclusive until-bounds: every bound inside the same stored microsecond excludes it
        // (`0 us < 0 us` is false on Postgres too), the next microsecond includes it.
        for until in [0, 400, 900, 950] {
            assert!(
                !InstanceFilter::default()
                    .with_created_until(nano(s, until))
                    .matches(&spawned),
                "created_until = +{until} ns must exclude an instance stored at +0 us"
            );
        }
        for until in [1_000, 1_100, 1_500, 2_000] {
            assert!(
                InstanceFilter::default()
                    .with_created_until(nano(s, until))
                    .matches(&spawned),
                "created_until = +{until} ns must include an instance stored at +0 us"
            );
        }
        // Inclusive from-bounds, the same microsecond boundary the other way round.
        for from in [0, 400, 900, 950] {
            assert!(
                InstanceFilter::default()
                    .with_created_from(nano(s, from))
                    .matches(&spawned),
                "created_from = +{from} ns must include an instance stored at +0 us"
            );
        }
        for from in [1_000, 1_100, 2_000] {
            assert!(
                !InstanceFilter::default()
                    .with_created_from(nano(s, from))
                    .matches(&spawned),
                "created_from = +{from} ns must exclude an instance stored at +0 us"
            );
        }

        // An instance stored one microsecond up (spawned at 1_900 ns) sits exactly on the
        // other side of every one of those bounds.
        let higher = meta(nano(s, 1_900));
        assert!(
            !InstanceFilter::default()
                .with_created_until(nano(s, 1_900))
                .matches(&higher)
        );
        assert!(
            InstanceFilter::default()
                .with_created_until(nano(s, 2_000))
                .matches(&higher)
        );
    }

    /// A meta that carries untruncated instants (a store that kept the input as it came) is
    /// interpreted at the same canonical precision, so it behaves exactly like the instance it
    /// becomes on Postgres.
    #[test]
    fn matches_interprets_the_meta_at_the_canonical_precision() {
        let s = 1_767_225_600;
        // 900 ns truncates to 0 us: until = 450 ns excludes it (0 us < 0 us), the next
        // microsecond includes it.
        let untruncated = meta(nano(s, 900));
        assert!(
            !InstanceFilter::default()
                .with_created_until(nano(s, 450))
                .matches(&untruncated)
        );
        assert!(
            InstanceFilter::default()
                .with_created_until(nano(s, 1_000))
                .matches(&untruncated)
        );
        // Truncated and untruncated metas of the same input are interchangeable.
        let truncated = meta(stored_instant(nano(s, 900)));
        for until in [0, 950, 1_000, 1_100] {
            let filter = InstanceFilter::default().with_created_until(nano(s, until));
            assert_eq!(
                filter.matches(&untruncated),
                filter.matches(&truncated),
                "until = +{until} ns answers the same for the truncated input"
            );
        }
    }
}
