//! Storage repository SPI for snapshot-enabled event stores.

use std::error::Error as StdError;
use std::future::Future;

use cqrs_es::AggregateError;
use cqrs_es::persist::SerializedEvent;
use serde_json::Value;

/// A snapshot row loaded from storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredSnapshot {
    /// Aggregate type stored in the row.
    pub aggregate_type: String,
    /// Aggregate ID stored in the row.
    pub aggregate_id: String,
    /// Event sequence this snapshot state reflects.
    pub last_sequence: u64,
    /// Schema version stored in the row.
    pub schema_version: u64,
    /// Serialized aggregate state, or `None` when the stored JSON was valid in the database
    /// (for example PostgreSQL `jsonb` `1e400`) but could not be decoded into `serde_json::Value`.
    pub state: Option<Value>,
    /// Approximate or exact serialized JSON byte length.
    pub state_bytes: usize,
    /// Backend-specific optimistic concurrency token for this row (for example, PostgreSQL `xmin`).
    pub row_token: String,
}

impl StoredSnapshot {
    /// Metadata needed to conditionally update, verify, or discard this row on commit.
    pub fn observed(&self) -> ObservedSnapshot {
        ObservedSnapshot {
            last_sequence: self.last_sequence,
            schema_version: self.schema_version,
            row_token: self.row_token.clone(),
        }
    }
}

/// Identifying token of an existing snapshot row observed at load time.
///
/// Carried into [`CommitRequest`] even when the row was treated as a cache miss (e.g., wrong
/// schema version, unreadable state, or ahead-of-head sequence), so the next eligible append
/// repairs or discards storage atomically while still fencing concurrent writers or discards.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedSnapshot {
    /// Last sequence stored on the observed row.
    pub last_sequence: u64,
    /// Schema version stored on the observed row.
    pub schema_version: u64,
    /// Backend-specific optimistic concurrency token.
    pub row_token: String,
}

/// Consistent view of a stream's head, optional snapshot row, and tail events.
#[derive(Clone, Debug)]
pub struct SnapshotLoadData {
    /// Authoritative maximum event sequence present in the event stream (`0` when empty).
    pub head_sequence: u64,
    /// Snapshot row present in storage, if any.
    pub snapshot: Option<StoredSnapshot>,
    /// Sequence lower bound used when reading `events` (`sequence > tail_from_sequence`).
    pub tail_from_sequence: u64,
    /// Opaque integrity token covering the loaded tail (`sequence > tail_from_sequence`),
    /// checked on commit to detect in-place redactions or replacements of loaded events.
    pub tail_token: String,
    /// Events with `sequence > tail_from_sequence` in ascending order.
    pub events: Vec<SerializedEvent>,
}

/// Full stream reload returned when a snapshot candidate turns out to be unreadable.
#[derive(Clone, Debug)]
pub struct FullStreamData {
    /// Authoritative maximum event sequence present in the event stream (`0` when empty).
    pub head_sequence: u64,
    /// Snapshot row present in storage at the time of the full reload, if any.
    pub observed_snapshot: Option<ObservedSnapshot>,
    /// Opaque integrity token covering the full event stream (`sequence > 0`).
    pub stream_token: String,
    /// All events for the stream in ascending sequence order.
    pub events: Vec<SerializedEvent>,
}

/// New snapshot state to persist atomically with an event batch.
#[derive(Clone, Debug)]
pub struct SnapshotWrite {
    /// Final stream sequence `H` after appending the batch.
    pub last_sequence: u64,
    /// Current aggregate `Snapshot::VERSION`.
    pub schema_version: u32,
    /// Serialized aggregate state at `H`.
    pub state: Value,
}

/// Atomic event append + optional snapshot verification, invalidation, or replacement request.
#[derive(Clone, Debug)]
pub struct CommitRequest<'a> {
    /// Aggregate type (`Aggregate::TYPE`).
    pub aggregate_type: &'a str,
    /// Aggregate ID.
    pub aggregate_id: &'a str,
    /// Expected stream head before appending `events`.
    pub expected_head: u64,
    /// Sequence lower bound (`S`) of the tail loaded by `load_aggregate`.
    pub expected_tail_from: u64,
    /// Integrity token of the tail (`sequence > expected_tail_from`) observed at load time.
    pub expected_tail_token: &'a str,
    /// Nonempty batch of serialized events with sequences `expected_head + 1 ..= H`.
    pub events: &'a [SerializedEvent],
    /// Snapshot row observed when loading (`None` if no snapshot row existed at load time).
    pub expected_snapshot: Option<&'a ObservedSnapshot>,
    /// When `true` and `new_snapshot` is `None`, verify `expected_snapshot` is still intact in
    /// storage before committing (prevents an old reader from committing after a discard).
    pub verify_loaded_snapshot: bool,
    /// When `true` and `new_snapshot` is `None`, conditionally delete `expected_snapshot` in the
    /// same transaction (prevents an ahead-of-head or damaged snapshot row from becoming valid
    /// as the stream catches up).
    pub discard_invalid_snapshot: bool,
    /// Snapshot row replacement to perform in the same transaction, if threshold crossed.
    pub new_snapshot: Option<SnapshotWrite>,
}

/// Failure produced while rebuilding a snapshot inside [`SnapshotRepository::force_replace_with`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ForceReplaceBuildError {
    /// Event stream history failed continuity or identity validation.
    #[error("{0}")]
    Corrupt(String),
    /// Event or aggregate JSON serialization/deserialization failed.
    #[error("{0}")]
    Deserialization(#[source] Box<dyn StdError + Send + Sync + 'static>),
}

/// Errors returned by a [`SnapshotRepository`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SnapshotRepoError {
    /// Optimistic concurrency conflict (stale head, mutated event tail, or fenced snapshot).
    #[error("optimistic concurrency conflict")]
    Conflict,
    /// Database or transport connection failure.
    #[error("database connection error: {0}")]
    Connection(#[source] Box<dyn StdError + Send + Sync + 'static>),
    /// Serialization or deserialization error surfaced during force-rebuild.
    #[error("snapshot deserialization error: {0}")]
    Deserialization(#[source] Box<dyn StdError + Send + Sync + 'static>),
    /// Other storage failure (including database constraint/trigger refusals such as `FLW01`/`FLW02`).
    #[error("snapshot storage error: {0}")]
    Storage(#[source] Box<dyn StdError + Send + Sync + 'static>),
}

impl SnapshotRepoError {
    /// Converts a repository error into `cqrs_es::AggregateError`, preserving source chains.
    pub fn into_aggregate_error<E: StdError>(self) -> AggregateError<E> {
        match self {
            Self::Conflict => AggregateError::AggregateConflict,
            Self::Connection(err) => AggregateError::DatabaseConnectionError(err),
            Self::Deserialization(err) => AggregateError::DeserializationError(err),
            Self::Storage(err) => AggregateError::UnexpectedError(err),
        }
    }
}

/// Storage backend for [`SnapshotEventStore`](crate::SnapshotEventStore).
pub trait SnapshotRepository: Send + Sync {
    /// Returns the compact JSON byte length stored in the backend for `state` (including any
    /// storage envelope metadata). Defaults to `serde_json::to_vec(state).len()`.
    fn encoded_snapshot_bytes(&self, state: &Value) -> usize {
        serde_json::to_vec(state).map_or(0, |v| v.len())
    }

    /// Loads all events for `(aggregate_type, aggregate_id)` in ascending sequence order.
    fn load_events(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> impl Future<Output = Result<Vec<SerializedEvent>, SnapshotRepoError>> + Send;

    /// Consistently loads the stream head, optional snapshot row, and tail events (`sequence > S`
    /// when the snapshot matches `expected_version`, `last_sequence <= head_sequence`, and its
    /// JSON state decoded cleanly; or `sequence > 0` otherwise).
    fn load_snapshot_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        expected_version: u32,
    ) -> impl Future<Output = Result<SnapshotLoadData, SnapshotRepoError>> + Send;

    /// Consistently loads the stream head, observed snapshot metadata, stream integrity token,
    /// and all events (`sequence > 0`) after a snapshot candidate failed deserialization.
    fn load_full_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> impl Future<Output = Result<FullStreamData, SnapshotRepoError>> + Send;

    /// Atomically appends `request.events` at `request.expected_head`, verifies tail integrity,
    /// and conditionally verifies, discards, or replaces the snapshot row in the same transaction.
    fn commit(
        &self,
        request: CommitRequest<'_>,
    ) -> impl Future<Output = Result<(), SnapshotRepoError>> + Send;

    /// Best-effort conditional deletion of a snapshot row rejected during `load_aggregate`
    /// (`MissAheadOfHead`, `MissCorruptState`, `MissIdentityMismatch`), preventing later event-only
    /// writes from catching up and making the rejected row appear valid.
    ///
    /// Returns `Ok(true)` if the exact `observed` row was deleted (`Ok(false)` if it no longer
    /// matches, was already removed, or storage is read-only). Defaults to `Ok(false)`.
    fn invalidate_rejected_snapshot(
        &self,
        _aggregate_type: &str,
        _aggregate_id: &str,
        _observed: &ObservedSnapshot,
    ) -> impl Future<Output = Result<bool, SnapshotRepoError>> + Send {
        async { Ok(false) }
    }

    /// Deletes any snapshot row for `(aggregate_type, aggregate_id)` without emitting events.
    /// Returns `true` if a row was removed.
    fn discard_snapshot(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> impl Future<Output = Result<bool, SnapshotRepoError>> + Send;

    /// Atomically loads authoritative event history under a stream lock, invokes `build` to
    /// produce the replacement snapshot (or `None` if the stream is empty), and upserts or deletes
    /// the snapshot row in that same transaction.
    fn force_replace_with<F>(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        build: F,
    ) -> impl Future<Output = Result<Option<u64>, SnapshotRepoError>> + Send
    where
        F: FnOnce(
                u64,
                Vec<SerializedEvent>,
            ) -> Result<Option<SnapshotWrite>, ForceReplaceBuildError>
            + Send;
}
