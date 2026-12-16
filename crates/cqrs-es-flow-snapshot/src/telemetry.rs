//! Bounded telemetry hooks and metrics for snapshot loads and commits.
//!
//! Reports intentionally omit aggregate IDs and payloads so callers can safely log or export them
//! without leaking subject-linked data or creating unbounded metric cardinality.

use std::time::Duration;

/// Metric names recorded by [`SnapshotEventStore`](crate::SnapshotEventStore).
pub mod metric {
    /// Counter of snapshot load attempts, labeled by `aggregate_type` and `outcome`.
    pub const SNAPSHOT_LOADS: &str = "flow_snapshot_loads_total";
    /// Histogram of snapshot load durations in seconds, labeled by `aggregate_type` and `outcome`.
    pub const SNAPSHOT_LOAD_DURATION: &str = "flow_snapshot_load_duration_seconds";
    /// Histogram of tail events replayed per load, labeled by `aggregate_type`.
    pub const SNAPSHOT_REPLAYED_EVENTS: &str = "flow_snapshot_replayed_events";
    /// Counter of snapshot-aware commit attempts, labeled by `aggregate_type` and `outcome`.
    pub const SNAPSHOT_COMMITS: &str = "flow_snapshot_commits_total";
    /// Histogram of commit durations in seconds, labeled by `aggregate_type` and `outcome`.
    pub const SNAPSHOT_COMMIT_DURATION: &str = "flow_snapshot_commit_duration_seconds";
    /// Histogram of serialized domain snapshot payload sizes in bytes, labeled by `aggregate_type` and `direction`.
    pub const SNAPSHOT_BYTES: &str = "flow_snapshot_bytes";
    /// Histogram of storage-encoded snapshot sizes in bytes (including any backend envelope metadata),
    /// labeled by `aggregate_type` and `direction`.
    pub const SNAPSHOT_ENCODED_BYTES: &str = "flow_snapshot_encoded_bytes";
}

/// Outcome of loading an aggregate through [`SnapshotEventStore`](crate::SnapshotEventStore).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SnapshotLoadOutcome {
    /// A valid snapshot was loaded and only tail events with `sequence > S` were replayed.
    Hit,
    /// No snapshot row existed; full replay from sequence `1` ran.
    MissAbsent,
    /// A snapshot row existed with a different `schema_version`; full replay ran.
    MissIncompatibleVersion,
    /// A snapshot row existed whose JSON state failed to deserialize into the aggregate; full replay ran.
    MissCorruptState,
    /// A snapshot row existed with `last_sequence` above the stream head; full replay ran.
    MissAheadOfHead,
    /// A snapshot row existed whose stored `(aggregate_type, aggregate_id)` disagreed with the request; full replay ran.
    MissIdentityMismatch,
    /// Load failed due to corrupt event history, deserialization failure, or storage error.
    Error,
}

impl SnapshotLoadOutcome {
    /// Stable bounded label string for metrics and structured logs.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::MissAbsent => "miss_absent",
            Self::MissIncompatibleVersion => "miss_incompatible_version",
            Self::MissCorruptState => "miss_corrupt_state",
            Self::MissAheadOfHead => "miss_ahead_of_head",
            Self::MissIdentityMismatch => "miss_identity_mismatch",
            Self::Error => "error",
        }
    }
}

/// Bounded summary emitted after [`EventStore::load_aggregate`](cqrs_es::EventStore::load_aggregate).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SnapshotLoadReport {
    /// `Aggregate::TYPE`.
    pub aggregate_type: &'static str,
    /// Whether the snapshot hit or why it missed.
    pub outcome: SnapshotLoadOutcome,
    /// Sequence `S` of the valid snapshot used (`0` on a miss).
    pub snapshot_sequence: u64,
    /// Final stream head sequence after applying tail events.
    pub loaded_sequence: u64,
    /// Number of events replayed after `S`.
    pub replayed_events: usize,
    /// Compact serialized JSON size in bytes of the decoded domain payload (`0` when absent or unreadable).
    pub snapshot_bytes: usize,
    /// Compact serialized JSON size in bytes as stored in the repository, including any backend
    /// storage envelope metadata (`0` when absent).
    pub encoded_snapshot_bytes: usize,
    /// Wall-clock duration of the load operation.
    pub duration: Duration,
}

/// Outcome of committing through [`SnapshotEventStore`](crate::SnapshotEventStore).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SnapshotCommitOutcome {
    /// Command emitted zero events; nothing was written.
    NoEvents,
    /// Nonempty event batch committed without replacing the snapshot (`H - S < every`).
    EventsOnly,
    /// Nonempty event batch committed and replaced the snapshot row atomically (`H - S >= every`).
    SnapshotReplaced,
    /// Optimistic concurrency conflict rolled back the transaction.
    Conflict,
    /// Storage, serialization, or unexpected error rolled back the transaction.
    Error,
}

impl SnapshotCommitOutcome {
    /// Stable bounded label string for metrics and structured logs.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoEvents => "no_events",
            Self::EventsOnly => "events_only",
            Self::SnapshotReplaced => "snapshot_replaced",
            Self::Conflict => "conflict",
            Self::Error => "error",
        }
    }
}

/// Bounded summary emitted after [`EventStore::commit`](cqrs_es::EventStore::commit).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SnapshotCommitReport {
    /// `Aggregate::TYPE`.
    pub aggregate_type: &'static str,
    /// Commit result classification.
    pub outcome: SnapshotCommitOutcome,
    /// Number of events in the batch (`0` for no-op commands).
    pub events_committed: usize,
    /// Whether the snapshot row was replaced in the commit transaction.
    pub snapshot_written: bool,
    /// Compact serialized JSON size in bytes of the written domain payload (`0` if not written).
    pub snapshot_bytes: usize,
    /// Compact serialized JSON size in bytes as stored in the repository, including any backend
    /// storage envelope metadata (`0` if not written).
    pub encoded_snapshot_bytes: usize,
    /// Wall-clock duration of the commit operation.
    pub duration: Duration,
}

pub(crate) fn record_load(report: &SnapshotLoadReport) {
    let outcome = report.outcome.as_str();
    metrics::counter!(
        metric::SNAPSHOT_LOADS,
        "aggregate_type" => report.aggregate_type,
        "outcome" => outcome
    )
    .increment(1);
    metrics::histogram!(
        metric::SNAPSHOT_LOAD_DURATION,
        "aggregate_type" => report.aggregate_type,
        "outcome" => outcome
    )
    .record(report.duration.as_secs_f64());
    metrics::histogram!(
        metric::SNAPSHOT_REPLAYED_EVENTS,
        "aggregate_type" => report.aggregate_type
    )
    .record(report.replayed_events as f64);
    if report.snapshot_bytes > 0 {
        metrics::histogram!(
            metric::SNAPSHOT_BYTES,
            "aggregate_type" => report.aggregate_type,
            "direction" => "read"
        )
        .record(report.snapshot_bytes as f64);
    }
    if report.encoded_snapshot_bytes > 0 {
        metrics::histogram!(
            metric::SNAPSHOT_ENCODED_BYTES,
            "aggregate_type" => report.aggregate_type,
            "direction" => "read"
        )
        .record(report.encoded_snapshot_bytes as f64);
    }
}

pub(crate) fn record_commit(report: &SnapshotCommitReport) {
    let outcome = report.outcome.as_str();
    metrics::counter!(
        metric::SNAPSHOT_COMMITS,
        "aggregate_type" => report.aggregate_type,
        "outcome" => outcome
    )
    .increment(1);
    metrics::histogram!(
        metric::SNAPSHOT_COMMIT_DURATION,
        "aggregate_type" => report.aggregate_type,
        "outcome" => outcome
    )
    .record(report.duration.as_secs_f64());
    if report.snapshot_bytes > 0 {
        metrics::histogram!(
            metric::SNAPSHOT_BYTES,
            "aggregate_type" => report.aggregate_type,
            "direction" => "write"
        )
        .record(report.snapshot_bytes as f64);
    }
    if report.encoded_snapshot_bytes > 0 {
        metrics::histogram!(
            metric::SNAPSHOT_ENCODED_BYTES,
            "aggregate_type" => report.aggregate_type,
            "direction" => "write"
        )
        .record(report.encoded_snapshot_bytes as f64);
    }
}
