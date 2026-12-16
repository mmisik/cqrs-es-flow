//! [`EventStore`] implementation for snapshot-enabled aggregates.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

use cqrs_es::persist::{EventUpcaster, SerializedEvent};
use cqrs_es::{Aggregate, AggregateContext, AggregateError, EventEnvelope, EventStore};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::policy::{Snapshot, should_replace_snapshot};
use crate::repo::{
    CommitRequest, ForceReplaceBuildError, ObservedSnapshot, SnapshotLoadData, SnapshotRepoError,
    SnapshotRepository, SnapshotWrite,
};
use crate::telemetry::{
    SnapshotCommitOutcome, SnapshotCommitReport, SnapshotLoadOutcome, SnapshotLoadReport,
    record_commit, record_load,
};

type LoadHook = Arc<dyn Fn(SnapshotLoadReport) + Send + Sync>;
type CommitHook = Arc<dyn Fn(SnapshotCommitReport) + Send + Sync>;

/// Aggregate context returned by [`SnapshotEventStore::load_aggregate`].
///
/// Tracks `loaded_head` separately from the last valid snapshot sequence `snapshot_sequence`
/// (`S`), so optimistic concurrency always checks the true stream head rather than `S`.
#[derive(Debug)]
pub struct SnapshotAggregateContext<A: Aggregate> {
    aggregate_id: String,
    aggregate: A,
    loaded_head: u64,
    snapshot_sequence: u64,
    tail_token: String,
    discard_invalid_snapshot: bool,
    observed_snapshot: Option<ObservedSnapshot>,
}

impl<A: Aggregate> SnapshotAggregateContext<A> {
    /// The loaded aggregate instance ID.
    pub fn aggregate_id(&self) -> &str {
        &self.aggregate_id
    }

    /// Authoritative stream head sequence at load time (`0` when no events exist).
    pub fn loaded_head(&self) -> u64 {
        self.loaded_head
    }

    /// Last valid snapshot sequence `S` used during load (`0` on a cache miss or when absent).
    pub fn snapshot_sequence(&self) -> u64 {
        self.snapshot_sequence
    }
}

impl<A: Aggregate> AggregateContext<A> for SnapshotAggregateContext<A> {
    fn aggregate(&mut self) -> &mut A {
        &mut self.aggregate
    }
}

/// Snapshot-aware [`EventStore`] for aggregates implementing [`Snapshot`].
///
/// Events remain the single source of truth. Snapshots are treated as a disposable optimization:
///
/// * Absent, version-mismatched, identity-mismatched, unreadable, or ahead-of-head snapshot rows
///   are treated as cache misses and trigger full ordered replay from sequence `1`.
/// * Database errors and corrupt event history (gaps, non-positive sequences, identity
///   mismatches, or event deserialization failures) are surfaced explicitly across the loaded
///   stream and tail (`min`, `head`, and `sequence > S`). In backends that avoid `O(N)` prefix
///   scans during differential replay, use [`Self::verify_stream_integrity`] (or an out-of-band
///   mutation guard in the storage adapter) when auditing or protecting historical rows covered by
///   an earlier snapshot (`2..=S-1`).
/// * On commit, `context.aggregate()` is assumed to already reflect the command's events (as
///   `cqrs_es::EventSink::write` mutates it during `Aggregate::handle`) and is serialized once
///   without reapplying events.
pub struct SnapshotEventStore<R, A>
where
    R: SnapshotRepository,
    A: Aggregate + Snapshot + Serialize + DeserializeOwned + Send + Sync,
{
    repo: R,
    event_upcasters: Arc<[Box<dyn EventUpcaster>]>,
    on_load: Option<LoadHook>,
    on_commit: Option<CommitHook>,
    _aggregate: PhantomData<fn() -> A>,
}

impl<R, A> SnapshotEventStore<R, A>
where
    R: SnapshotRepository,
    A: Aggregate + Snapshot + Serialize + DeserializeOwned + Send + Sync,
{
    /// Creates an explicit snapshot-aware event store over `repo`.
    pub fn new(repo: R) -> Self {
        Self {
            repo,
            event_upcasters: Arc::from(Vec::new()),
            on_load: None,
            on_commit: None,
            _aggregate: PhantomData,
        }
    }

    /// Configures event upcasters applied in order before decoding loaded events.
    #[must_use]
    pub fn with_upcasters(mut self, event_upcasters: Vec<Box<dyn EventUpcaster>>) -> Self {
        self.event_upcasters = Arc::from(event_upcasters);
        self
    }

    /// Registers a synchronous bounded telemetry hook invoked after every `load_aggregate`.
    #[must_use]
    pub fn on_load(
        mut self,
        callback: impl Fn(SnapshotLoadReport) + Send + Sync + 'static,
    ) -> Self {
        self.on_load = Some(Arc::new(callback));
        self
    }

    /// Registers a synchronous bounded telemetry hook invoked after every `commit`.
    #[must_use]
    pub fn on_commit(
        mut self,
        callback: impl Fn(SnapshotCommitReport) + Send + Sync + 'static,
    ) -> Self {
        self.on_commit = Some(Arc::new(callback));
        self
    }

    /// Returns the underlying repository.
    pub fn repository(&self) -> &R {
        &self.repo
    }

    /// Discards the snapshot row for `aggregate_id`, if present.
    pub async fn discard_snapshot(
        &self,
        aggregate_id: &str,
    ) -> Result<bool, AggregateError<A::Error>> {
        self.repo
            .discard_snapshot(A::TYPE, aggregate_id)
            .await
            .map_err(SnapshotRepoError::into_aggregate_error)
    }

    /// Exhaustively verifies full event stream integrity (`1..=head` contiguity, aggregate
    /// identity, and upcasted event decoding) for `aggregate_id` without trusting any cached
    /// snapshot, returning the verified head sequence (`0` if empty).
    ///
    /// Separated from normal command loading/committing so routine differential replay remains
    /// proportional only to tail size while full-history audits detect any corruption covered by
    /// an earlier snapshot.
    pub async fn verify_stream_integrity(
        &self,
        aggregate_id: &str,
    ) -> Result<u64, AggregateError<A::Error>>
    where
        A::Event: DeserializeOwned,
    {
        let events = self.load_events(aggregate_id).await?;
        u64::try_from(events.len())
            .map_err(|_| corrupt_history(format!("event count overflowed u64 for {}", A::TYPE)))
    }

    /// Rebuilds and replaces the snapshot row from authoritative event history under a single
    /// repository lock/transaction regardless of interval, or deletes any stale row if the
    /// stream has no events.
    pub async fn force_replace_snapshot(
        &self,
        aggregate_id: &str,
    ) -> Result<Option<u64>, AggregateError<A::Error>>
    where
        A::Event: DeserializeOwned,
    {
        let aggregate_id_owned = aggregate_id.to_owned();
        let upcasters = Arc::clone(&self.event_upcasters);
        self.repo
            .force_replace_with(A::TYPE, aggregate_id, move |head_sequence, events| {
                if events.is_empty() {
                    if head_sequence != 0 {
                        return Err(ForceReplaceBuildError::Corrupt(format!(
                            "event stream head is {head_sequence} for {} but no events were returned",
                            A::TYPE
                        )));
                    }
                    return Ok(None);
                }
                let envelopes = decode_and_verify_stream_for_build::<A>(
                    &aggregate_id_owned,
                    0,
                    head_sequence,
                    events,
                    &upcasters,
                )?;
                let mut state = A::default();
                for env in envelopes {
                    state.apply(env.payload);
                }
                let serialized_state = serde_json::to_value(&state)
                    .map_err(|err| ForceReplaceBuildError::Deserialization(Box::new(err)))?;
                Ok(Some(SnapshotWrite {
                    last_sequence: head_sequence,
                    schema_version: A::VERSION.get(),
                    state: serialized_state,
                }))
            })
            .await
            .map_err(SnapshotRepoError::into_aggregate_error)
    }

    fn emit_load(&self, report: SnapshotLoadReport) {
        record_load(&report);
        if let Some(hook) = &self.on_load {
            hook(report);
        }
    }

    fn emit_commit(&self, report: SnapshotCommitReport) {
        record_commit(&report);
        if let Some(hook) = &self.on_commit {
            hook(report);
        }
    }

    async fn load_aggregate_inner(
        &self,
        aggregate_id: &str,
    ) -> Result<LoadedAggregate<A>, AggregateError<A::Error>>
    where
        A::Event: DeserializeOwned,
    {
        let data: SnapshotLoadData = self
            .repo
            .load_snapshot_stream(A::TYPE, aggregate_id, A::VERSION.get())
            .await
            .map_err(SnapshotRepoError::into_aggregate_error)?;

        let expected_version = u64::from(A::VERSION.get());
        let mut snapshot_bytes = 0usize;
        let mut encoded_snapshot_bytes = 0usize;
        let mut observed_snapshot = None;

        // A structurally impossible boundary is invalid for every schema version. Evict
        // it before an INSERT guard can remove it in the middle of a conditional commit.
        let candidate = match data.snapshot {
            None => Err(SnapshotLoadOutcome::MissAbsent),
            Some(snap) => {
                encoded_snapshot_bytes = snap.state_bytes;
                snapshot_bytes = snap
                    .state
                    .as_ref()
                    .and_then(|val| serde_json::to_vec(val).ok())
                    .map_or(0, |v| v.len());
                observed_snapshot = Some(snap.observed());
                if snap.aggregate_type != A::TYPE || snap.aggregate_id != aggregate_id {
                    Err(SnapshotLoadOutcome::MissIdentityMismatch)
                } else if snap.last_sequence == 0 {
                    Err(SnapshotLoadOutcome::MissCorruptState)
                } else if snap.last_sequence > data.head_sequence {
                    Err(SnapshotLoadOutcome::MissAheadOfHead)
                } else if snap.schema_version != expected_version {
                    Err(SnapshotLoadOutcome::MissIncompatibleVersion)
                } else {
                    snap.state
                        .and_then(|state| serde_json::from_value::<A>(state).ok())
                        .map(|aggregate| (aggregate, snap.last_sequence))
                        .ok_or(SnapshotLoadOutcome::MissCorruptState)
                }
            }
        };

        let mut rejected = candidate.is_err() && observed_snapshot.is_some();
        let (mut aggregate, snapshot_sequence, outcome) = match candidate {
            Ok((aggregate, sequence)) if sequence == data.tail_from_sequence => {
                (aggregate, sequence, SnapshotLoadOutcome::Hit)
            }
            Ok(_) => (A::default(), 0, SnapshotLoadOutcome::MissAbsent),
            Err(outcome) => (A::default(), 0, outcome),
        };

        let (head_sequence, tail_token, events) = if snapshot_sequence == data.tail_from_sequence {
            (data.head_sequence, data.tail_token, data.events)
        } else {
            let full = self
                .repo
                .load_full_stream(A::TYPE, aggregate_id)
                .await
                .map_err(SnapshotRepoError::into_aggregate_error)?;
            // A rebuild can finish between these two reads. The fresh token is needed
            // for a conditional write, but only the original row failed validation.
            rejected &= observed_snapshot == full.observed_snapshot;
            observed_snapshot = full.observed_snapshot;
            (full.head_sequence, full.stream_token, full.events)
        };

        if rejected
            && outcome != SnapshotLoadOutcome::MissIncompatibleVersion
            && let Some(ref obs) = observed_snapshot
            && self
                .repo
                .invalidate_rejected_snapshot(A::TYPE, aggregate_id, obs)
                .await
                .map_err(SnapshotRepoError::into_aggregate_error)?
        {
            observed_snapshot = None;
            rejected = false;
        }

        let replayed_events = events.len();
        let envelopes = decode_and_verify_stream::<A>(
            aggregate_id,
            snapshot_sequence,
            head_sequence,
            events,
            &self.event_upcasters,
        )?;
        for envelope in envelopes {
            aggregate.apply(envelope.payload);
        }

        Ok(LoadedAggregate {
            context: SnapshotAggregateContext {
                aggregate_id: aggregate_id.to_owned(),
                aggregate,
                loaded_head: head_sequence,
                snapshot_sequence,
                tail_token,
                discard_invalid_snapshot: rejected,
                observed_snapshot,
            },
            outcome,
            snapshot_sequence,
            replayed_events,
            snapshot_bytes,
            encoded_snapshot_bytes,
        })
    }
}

struct LoadedAggregate<A: Aggregate> {
    context: SnapshotAggregateContext<A>,
    outcome: SnapshotLoadOutcome,
    snapshot_sequence: u64,
    replayed_events: usize,
    snapshot_bytes: usize,
    encoded_snapshot_bytes: usize,
}

impl<R, A> EventStore<A> for SnapshotEventStore<R, A>
where
    R: SnapshotRepository,
    A: Aggregate + Snapshot + Serialize + DeserializeOwned + Send + Sync,
    A::Event: Serialize + DeserializeOwned,
{
    type AC = SnapshotAggregateContext<A>;

    async fn load_events(
        &self,
        aggregate_id: &str,
    ) -> Result<Vec<EventEnvelope<A>>, AggregateError<A::Error>> {
        let events = self
            .repo
            .load_events(A::TYPE, aggregate_id)
            .await
            .map_err(SnapshotRepoError::into_aggregate_error)?;
        let expected_head = u64::try_from(events.len())
            .map_err(|_| corrupt_history(format!("event count overflowed u64 for {}", A::TYPE)))?;
        decode_and_verify_stream::<A>(
            aggregate_id,
            0,
            expected_head,
            events,
            &self.event_upcasters,
        )
    }

    async fn load_aggregate(
        &self,
        aggregate_id: &str,
    ) -> Result<Self::AC, AggregateError<A::Error>> {
        let started = Instant::now();
        match self.load_aggregate_inner(aggregate_id).await {
            Ok(loaded) => {
                self.emit_load(SnapshotLoadReport {
                    aggregate_type: A::TYPE,
                    outcome: loaded.outcome,
                    snapshot_sequence: loaded.snapshot_sequence,
                    loaded_sequence: loaded.context.loaded_head,
                    replayed_events: loaded.replayed_events,
                    snapshot_bytes: loaded.snapshot_bytes,
                    encoded_snapshot_bytes: loaded.encoded_snapshot_bytes,
                    duration: started.elapsed(),
                });
                Ok(loaded.context)
            }
            Err(err) => {
                self.emit_load(SnapshotLoadReport {
                    aggregate_type: A::TYPE,
                    outcome: SnapshotLoadOutcome::Error,
                    snapshot_sequence: 0,
                    loaded_sequence: 0,
                    replayed_events: 0,
                    snapshot_bytes: 0,
                    encoded_snapshot_bytes: 0,
                    duration: started.elapsed(),
                });
                Err(err)
            }
        }
    }

    async fn commit(
        &self,
        events: Vec<A::Event>,
        context: Self::AC,
        metadata: HashMap<String, String>,
    ) -> Result<Vec<EventEnvelope<A>>, AggregateError<A::Error>> {
        let started = Instant::now();
        if events.is_empty() {
            self.emit_commit(SnapshotCommitReport {
                aggregate_type: A::TYPE,
                outcome: SnapshotCommitOutcome::NoEvents,
                events_committed: 0,
                snapshot_written: false,
                snapshot_bytes: 0,
                encoded_snapshot_bytes: 0,
                duration: started.elapsed(),
            });
            return Ok(Vec::new());
        }

        let events_len = events.len();
        let batch_len = u64::try_from(events_len).map_err(|_| {
            corrupt_history(format!("event batch length overflowed u64 for {}", A::TYPE))
        })?;
        let new_head = context.loaded_head.checked_add(batch_len).ok_or_else(|| {
            corrupt_history(format!("event sequence overflowed u64 for {}", A::TYPE))
        })?;
        let loaded_head_usize = usize::try_from(context.loaded_head).map_err(|_| {
            corrupt_history(format!(
                "loaded sequence {} does not fit usize for {}",
                context.loaded_head,
                A::TYPE
            ))
        })?;
        if loaded_head_usize.checked_add(events_len).is_none() {
            return Err(corrupt_history(format!(
                "resulting sequence does not fit usize for {}",
                A::TYPE
            )));
        }

        let wrapped_events: Vec<EventEnvelope<A>> = events
            .into_iter()
            .zip(loaded_head_usize + 1..)
            .map(|(payload, sequence)| EventEnvelope {
                aggregate_id: context.aggregate_id.clone(),
                sequence,
                payload,
                metadata: metadata.clone(),
            })
            .collect();

        let mut serialized_events = Vec::with_capacity(wrapped_events.len());
        for envelope in &wrapped_events {
            match SerializedEvent::try_from(envelope) {
                Ok(serialized) => serialized_events.push(serialized),
                Err(err) => {
                    self.emit_commit(SnapshotCommitReport {
                        aggregate_type: A::TYPE,
                        outcome: SnapshotCommitOutcome::Error,
                        events_committed: 0,
                        snapshot_written: false,
                        snapshot_bytes: 0,
                        encoded_snapshot_bytes: 0,
                        duration: started.elapsed(),
                    });
                    return Err(err.into());
                }
            }
        }

        let should_write = should_replace_snapshot(context.snapshot_sequence, new_head, A::EVERY);
        let (new_snapshot, snapshot_bytes, encoded_snapshot_bytes) = if should_write {
            // Serialize the post-command state corresponding to the full batch once.
            // `EventSink::write` already mutated `context.aggregate` during `handle()`.
            let state = match serde_json::to_value(&context.aggregate) {
                Ok(value) => value,
                Err(err) => {
                    self.emit_commit(SnapshotCommitReport {
                        aggregate_type: A::TYPE,
                        outcome: SnapshotCommitOutcome::Error,
                        events_committed: 0,
                        snapshot_written: false,
                        snapshot_bytes: 0,
                        encoded_snapshot_bytes: 0,
                        duration: started.elapsed(),
                    });
                    return Err(err.into());
                }
            };
            let payload_bytes = serde_json::to_vec(&state).map_or(0, |v| v.len());
            let encoded_bytes = self.repo.encoded_snapshot_bytes(&state);
            (
                Some(SnapshotWrite {
                    last_sequence: new_head,
                    schema_version: A::VERSION.get(),
                    state,
                }),
                payload_bytes,
                encoded_bytes,
            )
        } else {
            (None, 0, 0)
        };

        let request = CommitRequest {
            aggregate_type: A::TYPE,
            aggregate_id: &context.aggregate_id,
            expected_head: context.loaded_head,
            expected_tail_from: context.snapshot_sequence,
            expected_tail_token: &context.tail_token,
            events: &serialized_events,
            expected_snapshot: context.observed_snapshot.as_ref(),
            verify_loaded_snapshot: context.snapshot_sequence > 0 && new_snapshot.is_none(),
            discard_invalid_snapshot: context.discard_invalid_snapshot && new_snapshot.is_none(),
            new_snapshot,
        };

        match self.repo.commit(request).await {
            Ok(()) => {
                let outcome = if should_write {
                    SnapshotCommitOutcome::SnapshotReplaced
                } else {
                    SnapshotCommitOutcome::EventsOnly
                };
                self.emit_commit(SnapshotCommitReport {
                    aggregate_type: A::TYPE,
                    outcome,
                    events_committed: events_len,
                    snapshot_written: should_write,
                    snapshot_bytes,
                    encoded_snapshot_bytes,
                    duration: started.elapsed(),
                });
                Ok(wrapped_events)
            }
            Err(SnapshotRepoError::Conflict) => {
                self.emit_commit(SnapshotCommitReport {
                    aggregate_type: A::TYPE,
                    outcome: SnapshotCommitOutcome::Conflict,
                    events_committed: 0,
                    snapshot_written: false,
                    snapshot_bytes: 0,
                    encoded_snapshot_bytes: 0,
                    duration: started.elapsed(),
                });
                Err(AggregateError::AggregateConflict)
            }
            Err(err) => {
                self.emit_commit(SnapshotCommitReport {
                    aggregate_type: A::TYPE,
                    outcome: SnapshotCommitOutcome::Error,
                    events_committed: 0,
                    snapshot_written: false,
                    snapshot_bytes: 0,
                    encoded_snapshot_bytes: 0,
                    duration: started.elapsed(),
                });
                Err(err.into_aggregate_error())
            }
        }
    }
}

fn decode_and_verify_stream_for_build<A: Aggregate>(
    expected_aggregate_id: &str,
    start_after_sequence: u64,
    expected_head_sequence: u64,
    events: Vec<SerializedEvent>,
    upcasters: &[Box<dyn EventUpcaster>],
) -> Result<Vec<EventEnvelope<A>>, ForceReplaceBuildError>
where
    A::Event: DeserializeOwned,
{
    decode_and_verify_stream_inner::<A>(
        expected_aggregate_id,
        start_after_sequence,
        expected_head_sequence,
        events,
        upcasters,
    )
}

fn decode_and_verify_stream<A: Aggregate>(
    expected_aggregate_id: &str,
    start_after_sequence: u64,
    expected_head_sequence: u64,
    events: Vec<SerializedEvent>,
    upcasters: &[Box<dyn EventUpcaster>],
) -> Result<Vec<EventEnvelope<A>>, AggregateError<A::Error>>
where
    A::Event: DeserializeOwned,
{
    decode_and_verify_stream_inner::<A>(
        expected_aggregate_id,
        start_after_sequence,
        expected_head_sequence,
        events,
        upcasters,
    )
    .map_err(|err| match err {
        ForceReplaceBuildError::Corrupt(msg) => corrupt_history(msg),
        ForceReplaceBuildError::Deserialization(e) => AggregateError::DeserializationError(e),
    })
}

fn decode_and_verify_stream_inner<A: Aggregate>(
    expected_aggregate_id: &str,
    start_after_sequence: u64,
    expected_head_sequence: u64,
    events: Vec<SerializedEvent>,
    upcasters: &[Box<dyn EventUpcaster>],
) -> Result<Vec<EventEnvelope<A>>, ForceReplaceBuildError>
where
    A::Event: DeserializeOwned,
{
    if expected_head_sequence < start_after_sequence {
        return Err(ForceReplaceBuildError::Corrupt(format!(
            "stream head {expected_head_sequence} is behind snapshot sequence {start_after_sequence} for {}",
            A::TYPE
        )));
    }

    let mut expected_next = start_after_sequence.checked_add(1).ok_or_else(|| {
        ForceReplaceBuildError::Corrupt(format!("sequence overflow for {}", A::TYPE))
    })?;
    let mut last_seen = start_after_sequence;
    let mut envelopes = Vec::with_capacity(events.len());

    for raw in events {
        if raw.aggregate_type != A::TYPE || raw.aggregate_id != expected_aggregate_id {
            return Err(ForceReplaceBuildError::Corrupt(format!(
                "event identity mismatch while loading {}: expected {}, got {}",
                A::TYPE,
                A::TYPE,
                raw.aggregate_type
            )));
        }
        let seq = u64::try_from(raw.sequence).map_err(|_| {
            ForceReplaceBuildError::Corrupt(format!(
                "event sequence did not fit u64 for {}",
                A::TYPE
            ))
        })?;
        if seq != expected_next {
            return Err(ForceReplaceBuildError::Corrupt(format!(
                "non-contiguous event sequence for {}: expected {expected_next}, got {seq}",
                A::TYPE
            )));
        }
        last_seen = seq;
        expected_next = expected_next.checked_add(1).ok_or_else(|| {
            ForceReplaceBuildError::Corrupt(format!("sequence overflow for {}", A::TYPE))
        })?;

        let upcasted = upcasters.iter().fold(raw, |ev, upcaster| {
            if upcaster.can_upcast(&ev.event_type, &ev.event_version) {
                upcaster.upcast(ev)
            } else {
                ev
            }
        });
        let envelope = EventEnvelope::<A>::try_from(upcasted)
            .map_err(|err| ForceReplaceBuildError::Deserialization(Box::new(err)))?;
        envelopes.push(envelope);
    }

    if last_seen != expected_head_sequence {
        return Err(ForceReplaceBuildError::Corrupt(format!(
            "incomplete event stream for {}: ended at {last_seen}, expected head {expected_head_sequence}",
            A::TYPE
        )));
    }

    Ok(envelopes)
}

#[derive(Debug, thiserror::Error)]
#[error("corrupt event stream: {0}")]
struct CorruptHistoryError(String);

fn corrupt_history<E: std::error::Error>(msg: String) -> AggregateError<E> {
    AggregateError::UnexpectedError(Box::new(CorruptHistoryError(msg)))
}
