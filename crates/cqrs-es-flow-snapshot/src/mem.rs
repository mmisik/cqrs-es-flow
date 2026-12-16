//! In-memory [`SnapshotRepository`] for tests and non-database runs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use cqrs_es::Aggregate;
use cqrs_es::persist::SerializedEvent;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::policy::Snapshot;
use crate::repo::{
    CommitRequest, ForceReplaceBuildError, FullStreamData, ObservedSnapshot, SnapshotLoadData,
    SnapshotRepoError, SnapshotRepository, SnapshotWrite, StoredSnapshot,
};
use crate::store::SnapshotEventStore;

/// Explicit typed store alias backed by [`MemSnapshotRepository`].
pub type MemSnapshotStore<A> = SnapshotEventStore<MemSnapshotRepository, A>;

/// Explicit typed constructor for an in-memory snapshot-enabled aggregate store.
pub fn mem_snapshot_store<A>(repo: MemSnapshotRepository) -> MemSnapshotStore<A>
where
    A: Aggregate + Snapshot + Serialize + DeserializeOwned + Send + Sync,
{
    SnapshotEventStore::new(repo)
}

#[derive(Clone, Debug)]
struct MemEventEntry {
    event: SerializedEvent,
    generation: u64,
}

#[derive(Clone, Debug)]
struct MemSnapshotEntry {
    aggregate_type: String,
    aggregate_id: String,
    last_sequence: u64,
    schema_version: u64,
    state: Option<Value>,
    state_bytes: usize,
    generation: u64,
}

impl MemSnapshotEntry {
    fn to_stored(&self) -> StoredSnapshot {
        StoredSnapshot {
            aggregate_type: self.aggregate_type.clone(),
            aggregate_id: self.aggregate_id.clone(),
            last_sequence: self.last_sequence,
            schema_version: self.schema_version,
            state: self.state.clone(),
            state_bytes: self.state_bytes,
            row_token: self.generation.to_string(),
        }
    }
}

#[derive(Default)]
struct MemSnapshotState {
    events: HashMap<(String, String), Vec<MemEventEntry>>,
    snapshots: HashMap<(String, String), MemSnapshotEntry>,
    next_generation: u64,
}

impl MemSnapshotState {
    fn bump_generation(&mut self) -> u64 {
        self.next_generation += 1;
        self.next_generation
    }
}

fn tail_token_for(events: &[MemEventEntry], after_sequence: u64) -> String {
    let mut count = 0u64;
    let mut xor_hash = 0u64;
    for entry in events {
        let Ok(seq) = u64::try_from(entry.event.sequence) else {
            continue;
        };
        if after_sequence > 0 && seq <= after_sequence {
            continue;
        }
        count += 1;
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for b in seq.to_le_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        for b in entry.generation.to_le_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        xor_hash ^= h;
    }
    format!("{count}:{xor_hash:016x}")
}

fn verify_mem_stream(entries: &[MemEventEntry]) -> Result<u64, SnapshotRepoError> {
    for (expected, entry) in (1usize..).zip(entries.iter()) {
        if entry.event.sequence != expected {
            return Err(SnapshotRepoError::Storage(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "corrupt event stream: expected sequence {expected}, got {}",
                    entry.event.sequence
                ),
            ))));
        }
    }
    Ok(entries.len() as u64)
}

/// Thread-safe in-memory [`SnapshotRepository`] supporting full optimistic concurrency,
/// invalidation, and test fault/corruption injection.
#[derive(Clone, Default)]
pub struct MemSnapshotRepository {
    state: Arc<Mutex<MemSnapshotState>>,
}

impl std::fmt::Debug for MemSnapshotRepository {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemSnapshotRepository")
            .finish_non_exhaustive()
    }
}

impl MemSnapshotRepository {
    /// Creates an empty in-memory snapshot repository.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, MemSnapshotState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns a cloned copy of the stored snapshot metadata and state for inspection in tests.
    pub fn snapshot_row(&self, aggregate_type: &str, aggregate_id: &str) -> Option<StoredSnapshot> {
        let guard = self.lock();
        guard
            .snapshots
            .get(&(aggregate_type.to_owned(), aggregate_id.to_owned()))
            .map(MemSnapshotEntry::to_stored)
    }

    /// Returns the number of stored snapshot rows for `(aggregate_type, aggregate_id)` (`0` or `1`).
    pub fn snapshot_count(&self, aggregate_type: &str, aggregate_id: &str) -> usize {
        usize::from(self.snapshot_row(aggregate_type, aggregate_id).is_some())
    }

    /// Appends raw serialized events directly (simulating an external event-only writer or
    /// injecting corrupt event history in tests).
    pub fn push_raw_events(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        events: Vec<SerializedEvent>,
    ) {
        let mut guard = self.lock();
        let generation = guard.bump_generation();
        let entries = guard
            .events
            .entry((aggregate_type.to_owned(), aggregate_id.to_owned()))
            .or_default();
        for event in events {
            entries.push(MemEventEntry { event, generation });
        }
    }

    /// Redacts an event payload in place without changing its sequence (for testing in-place
    /// redaction fencing when no snapshot exists).
    pub fn redact_raw_event_in_place(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        sequence: usize,
        new_payload: Value,
    ) -> bool {
        let mut guard = self.lock();
        let generation = guard.bump_generation();
        let Some(entries) = guard
            .events
            .get_mut(&(aggregate_type.to_owned(), aggregate_id.to_owned()))
        else {
            return false;
        };
        if let Some(entry) = entries.iter_mut().find(|e| e.event.sequence == sequence) {
            entry.event.payload = new_payload;
            entry.generation = generation;
            true
        } else {
            false
        }
    }

    /// Injects an arbitrary snapshot row (including corrupt JSON, wrong version, wrong identity,
    /// or ahead-of-head sequence) for testing cache-miss recovery.
    pub fn inject_raw_snapshot(
        &self,
        key_aggregate_type: &str,
        key_aggregate_id: &str,
        snapshot: StoredSnapshot,
    ) {
        let mut guard = self.lock();
        let generation = guard.bump_generation();
        let state_bytes = snapshot
            .state
            .as_ref()
            .and_then(|v| serde_json::to_vec(v).ok())
            .map_or(snapshot.state_bytes, |b| b.len());
        guard.snapshots.insert(
            (key_aggregate_type.to_owned(), key_aggregate_id.to_owned()),
            MemSnapshotEntry {
                aggregate_type: snapshot.aggregate_type,
                aggregate_id: snapshot.aggregate_id,
                last_sequence: snapshot.last_sequence,
                schema_version: snapshot.schema_version,
                state: snapshot.state,
                state_bytes,
                generation,
            },
        );
    }

    /// Directly writes a snapshot row for tests (not atomic with event loading).
    pub fn seed_snapshot(&self, aggregate_type: &str, aggregate_id: &str, snapshot: SnapshotWrite) {
        let state_bytes = serde_json::to_vec(&snapshot.state).map_or(0, |b| b.len());
        self.inject_raw_snapshot(
            aggregate_type,
            aggregate_id,
            StoredSnapshot {
                aggregate_type: aggregate_type.to_owned(),
                aggregate_id: aggregate_id.to_owned(),
                last_sequence: snapshot.last_sequence,
                schema_version: u64::from(snapshot.schema_version),
                state: Some(snapshot.state),
                state_bytes,
                row_token: String::new(),
            },
        );
    }
}

impl SnapshotRepository for MemSnapshotRepository {
    async fn load_events(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<Vec<SerializedEvent>, SnapshotRepoError> {
        let guard = self.lock();
        Ok(guard
            .events
            .get(&(aggregate_type.to_owned(), aggregate_id.to_owned()))
            .map(|entries| entries.iter().map(|e| e.event.clone()).collect())
            .unwrap_or_default())
    }

    async fn load_snapshot_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        expected_version: u32,
    ) -> Result<SnapshotLoadData, SnapshotRepoError> {
        let guard = self.lock();
        let key = (aggregate_type.to_owned(), aggregate_id.to_owned());
        let all_events = guard.events.get(&key).map_or(&[][..], Vec::as_slice);
        let head_sequence = verify_mem_stream(all_events)?;
        let snapshot = guard.snapshots.get(&key).map(MemSnapshotEntry::to_stored);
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
        let tail_token = tail_token_for(all_events, tail_from_sequence);
        let events = all_events
            .iter()
            .filter(|e| {
                tail_from_sequence == 0
                    || u64::try_from(e.event.sequence).is_ok_and(|s| s > tail_from_sequence)
            })
            .map(|e| e.event.clone())
            .collect();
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
        let guard = self.lock();
        let key = (aggregate_type.to_owned(), aggregate_id.to_owned());
        let all_entries = guard.events.get(&key).map_or(&[][..], Vec::as_slice);
        let head_sequence = verify_mem_stream(all_entries)?;
        let observed_snapshot = guard.snapshots.get(&key).map(|e| e.to_stored().observed());
        let stream_token = tail_token_for(all_entries, 0);
        let events = all_entries.iter().map(|e| e.event.clone()).collect();
        Ok(FullStreamData {
            head_sequence,
            observed_snapshot,
            stream_token,
            events,
        })
    }

    async fn commit(&self, request: CommitRequest<'_>) -> Result<(), SnapshotRepoError> {
        let mut guard = self.lock();
        let key = (
            request.aggregate_type.to_owned(),
            request.aggregate_id.to_owned(),
        );
        let all_entries = guard.events.get(&key).map_or(&[][..], Vec::as_slice);
        let current_head = verify_mem_stream(all_entries)?;
        if current_head != request.expected_head {
            return Err(SnapshotRepoError::Conflict);
        }
        let current_tail_token = tail_token_for(all_entries, request.expected_tail_from);
        if current_tail_token != request.expected_tail_token {
            return Err(SnapshotRepoError::Conflict);
        }

        if request.verify_loaded_snapshot
            || request.discard_invalid_snapshot
            || request.new_snapshot.is_some()
        {
            match (request.expected_snapshot, guard.snapshots.get(&key)) {
                (None, Some(_)) => return Err(SnapshotRepoError::Conflict),
                (Some(_), None) => return Err(SnapshotRepoError::Conflict),
                (Some(expected), Some(current))
                    if current.last_sequence != expected.last_sequence
                        || current.schema_version != expected.schema_version
                        || current.generation.to_string() != expected.row_token =>
                {
                    return Err(SnapshotRepoError::Conflict);
                }
                _ => {}
            }
        }

        let generation = guard.bump_generation();
        let entries = guard.events.entry(key.clone()).or_default();
        for event in request.events {
            entries.push(MemEventEntry {
                event: event.clone(),
                generation,
            });
        }

        if let Some(write) = request.new_snapshot {
            let snap_gen = guard.bump_generation();
            let state_bytes = serde_json::to_vec(&write.state).map_or(0, |b| b.len());
            guard.snapshots.insert(
                key,
                MemSnapshotEntry {
                    aggregate_type: request.aggregate_type.to_owned(),
                    aggregate_id: request.aggregate_id.to_owned(),
                    last_sequence: write.last_sequence,
                    schema_version: u64::from(write.schema_version),
                    state: Some(write.state),
                    state_bytes,
                    generation: snap_gen,
                },
            );
        } else if request.discard_invalid_snapshot {
            guard.snapshots.remove(&key);
        }
        Ok(())
    }

    async fn discard_snapshot(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<bool, SnapshotRepoError> {
        let mut guard = self.lock();
        Ok(guard
            .snapshots
            .remove(&(aggregate_type.to_owned(), aggregate_id.to_owned()))
            .is_some())
    }

    async fn invalidate_rejected_snapshot(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        observed: &ObservedSnapshot,
    ) -> Result<bool, SnapshotRepoError> {
        let mut guard = self.lock();
        let key = (aggregate_type.to_owned(), aggregate_id.to_owned());
        let matches = guard.snapshots.get(&key).is_some_and(|current| {
            current.last_sequence == observed.last_sequence
                && current.schema_version == observed.schema_version
                && current.generation.to_string() == observed.row_token
        });
        if matches {
            guard.snapshots.remove(&key);
            Ok(true)
        } else {
            Ok(false)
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
        let mut guard = self.lock();
        let key = (aggregate_type.to_owned(), aggregate_id.to_owned());
        let all_entries = guard.events.get(&key).map_or(&[][..], Vec::as_slice);
        let head_sequence = all_entries
            .last()
            .and_then(|e| u64::try_from(e.event.sequence).ok())
            .unwrap_or(0);
        let events: Vec<SerializedEvent> = all_entries.iter().map(|e| e.event.clone()).collect();
        let built = build(head_sequence, events).map_err(|err| match err {
            ForceReplaceBuildError::Corrupt(msg) => {
                SnapshotRepoError::Storage(Box::new(std::io::Error::other(msg)))
            }
            ForceReplaceBuildError::Deserialization(e) => SnapshotRepoError::Deserialization(e),
        })?;
        match built {
            Some(write) => {
                let seq = write.last_sequence;
                let snap_gen = guard.bump_generation();
                let state_bytes = serde_json::to_vec(&write.state).map_or(0, |b| b.len());
                guard.snapshots.insert(
                    key,
                    MemSnapshotEntry {
                        aggregate_type: aggregate_type.to_owned(),
                        aggregate_id: aggregate_id.to_owned(),
                        last_sequence: write.last_sequence,
                        schema_version: u64::from(write.schema_version),
                        state: Some(write.state),
                        state_bytes,
                        generation: snap_gen,
                    },
                );
                Ok(Some(seq))
            }
            None => {
                guard.snapshots.remove(&key);
                Ok(None)
            }
        }
    }
}
