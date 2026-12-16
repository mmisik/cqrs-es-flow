//! Opt-in aggregate snapshot policy and `EventStore` contract for `cqrs-es`.
//!
//! Aggregates opt in via `#[derive(Snapshot)]` (requires the `macros` feature, enabled by
//! default) or by implementing [`Snapshot`] directly. Events remain authoritative: snapshots
//! accelerate loading by skipping events at or below the stored snapshot sequence `S`, while
//! always replaying events with `sequence > S` in ascending order.

pub mod policy;
pub mod repo;
pub mod store;
pub mod telemetry;

#[cfg(feature = "mem")]
pub mod mem;

#[cfg(feature = "macros")]
pub use cqrs_es_flow_derive::Snapshot;

#[cfg(feature = "mem")]
pub use mem::{MemSnapshotRepository, MemSnapshotStore, mem_snapshot_store};
pub use policy::{Snapshot, should_replace_snapshot};
pub use repo::{
    CommitRequest, ForceReplaceBuildError, FullStreamData, ObservedSnapshot, SnapshotLoadData,
    SnapshotRepoError, SnapshotRepository, SnapshotWrite, StoredSnapshot,
};
pub use store::{SnapshotAggregateContext, SnapshotEventStore};
pub use telemetry::{
    SnapshotCommitOutcome, SnapshotCommitReport, SnapshotLoadOutcome, SnapshotLoadReport, metric,
};
