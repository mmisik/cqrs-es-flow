//! Task 5.3 — `SnapshotEventStore` reconstruction, commit decisions, cache-miss fallback,
//! corrupt-history surfacing, telemetry bounds, and exhaustive split-replay equivalence.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use cqrs_es::event_sink::EventSink;
use cqrs_es::persist::SerializedEvent;
use cqrs_es::{
    Aggregate, AggregateContext, AggregateError, CqrsFramework, DomainEvent, EventStore,
};
use cqrs_es_flow_snapshot::{
    CommitRequest, ForceReplaceBuildError, FullStreamData, MemSnapshotRepository, Snapshot,
    SnapshotCommitOutcome, SnapshotCommitReport, SnapshotEventStore, SnapshotLoadData,
    SnapshotLoadOutcome, SnapshotLoadReport, SnapshotRepoError, SnapshotRepository, SnapshotWrite,
    StoredSnapshot,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

// ---- Stateful, non-idempotent test aggregate -----------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 100, version = 3)]
struct Acc100 {
    value: i64,
    applied: u64,
    locked: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 1, version = 1)]
struct Acc1 {
    value: i64,
    applied: u64,
    locked: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 10, version = 1)]
struct Acc10 {
    value: i64,
    applied: u64,
    locked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum AccEvent {
    Added(i64),
    Multiplied(i64),
    Locked,
}

impl DomainEvent for AccEvent {
    fn event_type(&self) -> String {
        match self {
            Self::Added(_) => "Added".to_owned(),
            Self::Multiplied(_) => "Multiplied".to_owned(),
            Self::Locked => "Locked".to_owned(),
        }
    }

    fn event_version(&self) -> String {
        "1.0".to_owned()
    }
}

#[derive(Debug, Clone)]
enum AccCmd {
    Steps(Vec<AccEvent>),
    ChargeIfUnlocked(i64),
    NoOp,
    Reject,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("rejected: {0}")]
struct AccErr(&'static str);

macro_rules! impl_acc_aggregate {
    ($ty:ty, $name:literal) => {
        impl Aggregate for $ty {
            const TYPE: &'static str = $name;
            type Command = AccCmd;
            type Event = AccEvent;
            type Error = AccErr;
            type Services = ();

            async fn handle(
                &mut self,
                command: Self::Command,
                _: &(),
                sink: &EventSink<Self>,
            ) -> Result<(), Self::Error> {
                match command {
                    AccCmd::Steps(events) => {
                        for ev in events {
                            sink.write(ev, self).await;
                        }
                        Ok(())
                    }
                    AccCmd::ChargeIfUnlocked(amount) => {
                        if self.locked {
                            return Err(AccErr("locked"));
                        }
                        if self.value < amount {
                            return Err(AccErr("insufficient"));
                        }
                        sink.write(AccEvent::Added(-amount), self).await;
                        Ok(())
                    }
                    AccCmd::NoOp => Ok(()),
                    AccCmd::Reject => Err(AccErr("explicit")),
                }
            }

            fn apply(&mut self, event: Self::Event) {
                self.applied += 1;
                match event {
                    AccEvent::Added(d) => self.value += d,
                    AccEvent::Multiplied(f) => self.value *= f,
                    AccEvent::Locked => self.locked = true,
                }
            }
        }
    };
}

impl_acc_aggregate!(Acc100, "Acc100");
impl_acc_aggregate!(Acc1, "Acc1");
impl_acc_aggregate!(Acc10, "Acc10");

fn raw_event(
    aggregate_type: &str,
    aggregate_id: &str,
    seq: usize,
    ev: &AccEvent,
) -> SerializedEvent {
    SerializedEvent::new(
        aggregate_id.to_owned(),
        seq,
        aggregate_type.to_owned(),
        ev.event_type(),
        ev.event_version(),
        serde_json::to_value(ev).unwrap(),
        json!({}),
    )
}

async fn seed_events<A>(repo: &MemSnapshotRepository, id: &str, count: usize)
where
    A: Aggregate<Event = AccEvent>,
{
    let events: Vec<SerializedEvent> = (1..=count)
        .map(|seq| raw_event(A::TYPE, id, seq, &AccEvent::Added(1)))
        .collect();
    repo.push_raw_events(A::TYPE, id, events);
}

fn full_replay<A: Aggregate<Event = AccEvent> + Default>(events: &[AccEvent]) -> A {
    let mut agg = A::default();
    for ev in events {
        agg.apply(ev.clone());
    }
    agg
}

#[tokio::test]
async fn contract_table_scenarios_and_next_replay_counts() {
    // Row 1: Interval=1, S=10, head=10, emitted=3 -> stored 13, next replay empty
    {
        let repo = MemSnapshotRepository::new();
        seed_events::<Acc1>(&repo, "r1", 10).await;
        repo.seed_snapshot(
            Acc1::TYPE,
            "r1",
            SnapshotWrite {
                last_sequence: 10,
                schema_version: Acc1::VERSION.get(),
                state: serde_json::to_value(Acc1 {
                    value: 10,
                    applied: 10,
                    locked: false,
                })
                .unwrap(),
            },
        );

        let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
        let store = SnapshotEventStore::<_, Acc1>::new(repo.clone()).on_load({
            let loads = Arc::clone(&loads);
            move |r| loads.lock().unwrap().push(r)
        });
        let cqrs = CqrsFramework::new(store, vec![], ());
        cqrs.execute(
            "r1",
            AccCmd::Steps(vec![
                AccEvent::Added(2),
                AccEvent::Multiplied(3),
                AccEvent::Added(1),
            ]),
        )
        .await
        .unwrap();

        let snap = repo.snapshot_row(Acc1::TYPE, "r1").unwrap();
        assert_eq!(snap.last_sequence, 13);
        let state: Acc1 = serde_json::from_value(snap.state.unwrap()).unwrap();
        assert_eq!(state.value, (10 + 2) * 3 + 1);
        assert_eq!(state.applied, 13);

        // Next load replays 0 events
        let _ = cqrs.execute("r1", AccCmd::NoOp).await;
        let last_load = loads.lock().unwrap().pop().unwrap();
        assert_eq!(last_load.outcome, SnapshotLoadOutcome::Hit);
        assert_eq!(last_load.snapshot_sequence, 13);
        assert_eq!(last_load.replayed_events, 0);
    }

    // Row 2: Interval=100, S=0, head=98, emitted=1 -> absent, next replay 1..=99 (99 events)
    {
        let repo = MemSnapshotRepository::new();
        seed_events::<Acc100>(&repo, "r2", 98).await;
        let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
        let store = SnapshotEventStore::<_, Acc100>::new(repo.clone()).on_load({
            let loads = Arc::clone(&loads);
            move |r| loads.lock().unwrap().push(r)
        });
        let cqrs = CqrsFramework::new(store, vec![], ());
        cqrs.execute("r2", AccCmd::Steps(vec![AccEvent::Added(5)]))
            .await
            .unwrap();

        assert!(repo.snapshot_row(Acc100::TYPE, "r2").is_none());
        let _ = cqrs.execute("r2", AccCmd::NoOp).await;
        let last_load = loads.lock().unwrap().pop().unwrap();
        assert_eq!(last_load.outcome, SnapshotLoadOutcome::MissAbsent);
        assert_eq!(last_load.snapshot_sequence, 0);
        assert_eq!(last_load.replayed_events, 99);
        assert_eq!(last_load.loaded_sequence, 99);
    }

    // Row 3: Interval=100, S=0, head=98, emitted=5 -> stored 103, next replay empty
    {
        let repo = MemSnapshotRepository::new();
        seed_events::<Acc100>(&repo, "r3", 98).await;
        let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
        let store = SnapshotEventStore::<_, Acc100>::new(repo.clone()).on_load({
            let loads = Arc::clone(&loads);
            move |r| loads.lock().unwrap().push(r)
        });
        let cqrs = CqrsFramework::new(store, vec![], ());
        cqrs.execute(
            "r3",
            AccCmd::Steps(vec![
                AccEvent::Added(1),
                AccEvent::Added(1),
                AccEvent::Added(1),
                AccEvent::Added(1),
                AccEvent::Added(1),
            ]),
        )
        .await
        .unwrap();

        let snap = repo.snapshot_row(Acc100::TYPE, "r3").unwrap();
        assert_eq!(snap.last_sequence, 103);
        let _ = cqrs.execute("r3", AccCmd::NoOp).await;
        let last_load = loads.lock().unwrap().pop().unwrap();
        assert_eq!(last_load.outcome, SnapshotLoadOutcome::Hit);
        assert_eq!(last_load.replayed_events, 0);
    }

    // Row 4: Interval=100, S=103, head=201, emitted=1 -> keeps 103, next replay 104..=202 (99)
    // Row 5: Interval=100, S=103, head=202, emitted=1 -> stored 203, next replay empty
    {
        let repo = MemSnapshotRepository::new();
        seed_events::<Acc100>(&repo, "r4", 201).await;
        repo.seed_snapshot(
            Acc100::TYPE,
            "r4",
            SnapshotWrite {
                last_sequence: 103,
                schema_version: Acc100::VERSION.get(),
                state: serde_json::to_value(Acc100 {
                    value: 103,
                    applied: 103,
                    locked: false,
                })
                .unwrap(),
            },
        );

        let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
        let store = SnapshotEventStore::<_, Acc100>::new(repo.clone()).on_load({
            let loads = Arc::clone(&loads);
            move |r| loads.lock().unwrap().push(r)
        });
        let cqrs = CqrsFramework::new(store, vec![], ());

        // H=202 -> 202 - 103 = 99 < 100 -> keeps 103
        cqrs.execute("r4", AccCmd::Steps(vec![AccEvent::Added(1)]))
            .await
            .unwrap();
        assert_eq!(
            repo.snapshot_row(Acc100::TYPE, "r4").unwrap().last_sequence,
            103
        );

        // Next load replays 104..=202 (99 events), then emits 1 -> H=203 -> 203 - 103 = 100 -> stores 203
        cqrs.execute("r4", AccCmd::Steps(vec![AccEvent::Added(1)]))
            .await
            .unwrap();
        let load_before_203 = loads.lock().unwrap().pop().unwrap();
        assert_eq!(load_before_203.snapshot_sequence, 103);
        assert_eq!(load_before_203.replayed_events, 99);
        assert_eq!(
            repo.snapshot_row(Acc100::TYPE, "r4").unwrap().last_sequence,
            203
        );

        // Next load replays 0 events
        cqrs.execute("r4", AccCmd::NoOp).await.unwrap();
        let load_after_203 = loads.lock().unwrap().pop().unwrap();
        assert_eq!(load_after_203.snapshot_sequence, 203);
        assert_eq!(load_after_203.replayed_events, 0);
    }
}

#[tokio::test]
async fn multiple_thresholds_in_one_batch_write_final_state_once_and_preserve_metadata() {
    let repo = MemSnapshotRepository::new();
    let commits: Arc<Mutex<Vec<SnapshotCommitReport>>> = Arc::default();
    let store = SnapshotEventStore::<_, Acc10>::new(repo.clone()).on_commit({
        let commits = Arc::clone(&commits);
        move |r| commits.lock().unwrap().push(r)
    });

    let mut ctx = store.load_aggregate("multi").await.unwrap();
    let sink = EventSink::<Acc10>::default();
    let batch: Vec<AccEvent> = (1..=25)
        .map(|i| {
            if i % 5 == 0 {
                AccEvent::Multiplied(2)
            } else {
                AccEvent::Added(i as i64)
            }
        })
        .collect();
    ctx.aggregate()
        .handle(AccCmd::Steps(batch.clone()), &(), &sink)
        .await
        .unwrap();

    let mut meta = HashMap::new();
    meta.insert("trace_id".to_owned(), "t-99".to_owned());
    let envelopes = store
        .commit(sink.collect().await, ctx, meta.clone())
        .await
        .unwrap();

    assert_eq!(envelopes.len(), 25);
    for (idx, env) in envelopes.iter().enumerate() {
        assert_eq!(env.aggregate_id, "multi");
        assert_eq!(env.sequence, idx + 1);
        assert_eq!(env.payload, batch[idx]);
        assert_eq!(env.metadata, meta);
    }

    let snap = repo.snapshot_row(Acc10::TYPE, "multi").unwrap();
    assert_eq!(snap.last_sequence, 25);
    let snap_state: Acc10 = serde_json::from_value(snap.state.unwrap()).unwrap();
    assert_eq!(snap_state, full_replay::<Acc10>(&batch));

    let report = commits.lock().unwrap().pop().unwrap();
    assert_eq!(report.outcome, SnapshotCommitOutcome::SnapshotReplaced);
    assert_eq!(report.events_committed, 25);
    assert!(report.snapshot_written);
    assert!(report.snapshot_bytes > 0);
    assert_eq!(report.encoded_snapshot_bytes, report.snapshot_bytes);
}

#[tokio::test]
async fn rejected_and_empty_commands_write_nothing_even_when_tail_exceeds_interval() {
    let repo = MemSnapshotRepository::new();
    // Seed 25 events externally with no snapshot while interval is 10.
    seed_events::<Acc10>(&repo, "noop", 25).await;

    let commits: Arc<Mutex<Vec<SnapshotCommitReport>>> = Arc::default();
    let store = SnapshotEventStore::<_, Acc10>::new(repo.clone()).on_commit({
        let commits = Arc::clone(&commits);
        move |r| commits.lock().unwrap().push(r)
    });
    let cqrs = CqrsFramework::new(store, vec![], ());

    // Empty command: writes neither events nor snapshot.
    cqrs.execute("noop", AccCmd::NoOp).await.unwrap();
    assert!(repo.snapshot_row(Acc10::TYPE, "noop").is_none());
    let report = commits.lock().unwrap().pop().unwrap();
    assert_eq!(report.outcome, SnapshotCommitOutcome::NoEvents);
    assert!(!report.snapshot_written);

    // Rejected command: returns UserError and writes nothing.
    let err = cqrs.execute("noop", AccCmd::Reject).await.unwrap_err();
    assert!(matches!(err, AggregateError::UserError(AccErr("explicit"))));
    assert!(repo.snapshot_row(Acc10::TYPE, "noop").is_none());
    assert_eq!(
        repo.load_events(Acc10::TYPE, "noop").await.unwrap().len(),
        25
    );
}

#[tokio::test]
async fn stale_snapshot_and_missing_invalid_ahead_rows_recover_via_full_replay() {
    let cases = [
        ("missing", None),
        (
            "wrong-ver",
            Some((
                Acc10::TYPE,
                "wrong-ver",
                3u64,
                99u64,
                json!({"value": 999, "applied": 999, "locked": false}),
            )),
        ),
        (
            "corrupt-json",
            Some((
                Acc10::TYPE,
                "corrupt-json",
                3u64,
                1u64,
                json!({"corrupt": true}),
            )),
        ),
        (
            "ahead-of-head",
            Some((
                Acc10::TYPE,
                "ahead-of-head",
                50u64,
                1u64,
                json!({"value": 999, "applied": 999, "locked": false}),
            )),
        ),
        (
            "wrong-id",
            Some((
                Acc10::TYPE,
                "other-id",
                3u64,
                1u64,
                json!({"value": 999, "applied": 999, "locked": false}),
            )),
        ),
    ];

    for (id, injected) in cases {
        let repo = MemSnapshotRepository::new();
        seed_events::<Acc10>(&repo, id, 12).await;
        if let Some((rt, rid, seq, ver, state)) = injected {
            repo.inject_raw_snapshot(
                Acc10::TYPE,
                id,
                StoredSnapshot {
                    aggregate_type: rt.to_owned(),
                    aggregate_id: rid.to_owned(),
                    last_sequence: seq,
                    schema_version: ver,
                    state: Some(state),
                    state_bytes: 0,
                    row_token: String::new(),
                },
            );
        }

        let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
        let store = SnapshotEventStore::<_, Acc10>::new(repo.clone()).on_load({
            let loads = Arc::clone(&loads);
            move |r| loads.lock().unwrap().push(r)
        });
        let cqrs = CqrsFramework::new(store, vec![], ());

        // Emits 1 event -> H=13 >= 10 -> repairs snapshot at sequence 13!
        cqrs.execute(id, AccCmd::Steps(vec![AccEvent::Added(5)]))
            .await
            .unwrap();

        let load = loads.lock().unwrap().pop().unwrap();
        assert_eq!(load.snapshot_sequence, 0, "{id}");
        assert_eq!(load.replayed_events, 12, "{id}");

        let repaired = repo.snapshot_row(Acc10::TYPE, id).unwrap();
        assert_eq!(repaired.last_sequence, 13, "{id}");
        assert_eq!(repaired.schema_version, 1, "{id}");
        let state: Acc10 = serde_json::from_value(repaired.state.unwrap()).unwrap();
        assert_eq!(state.value, 17, "{id}");
        assert_eq!(state.applied, 13, "{id}");
    }
}

#[tokio::test]
async fn corrupt_event_history_and_repo_errors_surface_explicitly() {
    // 1. Gap in event sequence [1, 3]
    {
        let repo = MemSnapshotRepository::new();
        repo.push_raw_events(
            Acc1::TYPE,
            "gap",
            vec![
                raw_event(Acc1::TYPE, "gap", 1, &AccEvent::Added(1)),
                raw_event(Acc1::TYPE, "gap", 3, &AccEvent::Added(1)),
            ],
        );
        let store = SnapshotEventStore::<_, Acc1>::new(repo);
        let err = store.load_aggregate("gap").await.unwrap_err();
        assert!(matches!(err, AggregateError::UnexpectedError(_)), "{err}");
    }

    // 2. Event identity mismatch
    {
        let repo = MemSnapshotRepository::new();
        repo.push_raw_events(
            Acc1::TYPE,
            "bad-id",
            vec![raw_event(Acc1::TYPE, "other", 1, &AccEvent::Added(1))],
        );
        let store = SnapshotEventStore::<_, Acc1>::new(repo);
        let err = store.load_aggregate("bad-id").await.unwrap_err();
        assert!(matches!(err, AggregateError::UnexpectedError(_)), "{err}");
    }

    // 3. Corrupt event payload JSON
    {
        let repo = MemSnapshotRepository::new();
        repo.push_raw_events(
            Acc1::TYPE,
            "bad-json",
            vec![SerializedEvent::new(
                "bad-json".to_owned(),
                1,
                Acc1::TYPE.to_owned(),
                "Added".to_owned(),
                "1.0".to_owned(),
                json!({"NotAnAccEvent": 123}),
                json!({}),
            )],
        );
        let store = SnapshotEventStore::<_, Acc1>::new(repo);
        let err = store.load_aggregate("bad-json").await.unwrap_err();
        assert!(
            matches!(err, AggregateError::DeserializationError(_)),
            "{err}"
        );
    }

    // 4. Repository connection failure must NOT fall back to cache miss
    struct FailingRepo;
    impl SnapshotRepository for FailingRepo {
        async fn load_events(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Vec<SerializedEvent>, SnapshotRepoError> {
            Err(SnapshotRepoError::Connection(Box::new(
                std::io::Error::other("db down"),
            )))
        }
        async fn load_snapshot_stream(
            &self,
            _: &str,
            _: &str,
            _: u32,
        ) -> Result<SnapshotLoadData, SnapshotRepoError> {
            Err(SnapshotRepoError::Connection(Box::new(
                std::io::Error::other("db down"),
            )))
        }
        async fn load_full_stream(
            &self,
            _: &str,
            _: &str,
        ) -> Result<FullStreamData, SnapshotRepoError> {
            unreachable!()
        }
        async fn commit(&self, _: CommitRequest<'_>) -> Result<(), SnapshotRepoError> {
            unreachable!()
        }
        async fn discard_snapshot(&self, _: &str, _: &str) -> Result<bool, SnapshotRepoError> {
            unreachable!()
        }
        async fn force_replace_with<F>(
            &self,
            _: &str,
            _: &str,
            _: F,
        ) -> Result<Option<u64>, SnapshotRepoError>
        where
            F: FnOnce(
                    u64,
                    Vec<SerializedEvent>,
                ) -> Result<Option<SnapshotWrite>, ForceReplaceBuildError>
                + Send,
        {
            unreachable!()
        }
    }
    let store = SnapshotEventStore::<_, Acc1>::new(FailingRepo);
    let err = store.load_aggregate("x").await.unwrap_err();
    assert!(
        matches!(err, AggregateError::DatabaseConnectionError(_)),
        "{err}"
    );
}

#[tokio::test]
async fn every_split_of_generated_non_idempotent_stream_matches_full_replay() {
    // Non-idempotent sequence of 12 events where order and multiplication matter.
    let stream = vec![
        AccEvent::Added(5),
        AccEvent::Multiplied(3),
        AccEvent::Added(2),
        AccEvent::Multiplied(2),
        AccEvent::Added(-4),
        AccEvent::Multiplied(3),
        AccEvent::Added(7),
        AccEvent::Multiplied(2),
        AccEvent::Added(1),
        AccEvent::Added(9),
        AccEvent::Multiplied(2),
        AccEvent::Added(-3),
    ];
    let expected_state = full_replay::<Acc10>(&stream);

    for split in 0..=stream.len() {
        let repo = MemSnapshotRepository::new();
        let serialized: Vec<SerializedEvent> = stream
            .iter()
            .enumerate()
            .map(|(i, ev)| raw_event(Acc10::TYPE, "split", i + 1, ev))
            .collect();
        repo.push_raw_events(Acc10::TYPE, "split", serialized);

        if split > 0 {
            let prefix_state = full_replay::<Acc10>(&stream[..split]);
            repo.seed_snapshot(
                Acc10::TYPE,
                "split",
                SnapshotWrite {
                    last_sequence: split as u64,
                    schema_version: Acc10::VERSION.get(),
                    state: serde_json::to_value(&prefix_state).unwrap(),
                },
            );
        }

        let store = SnapshotEventStore::<_, Acc10>::new(repo);
        let mut ctx = store.load_aggregate("split").await.unwrap();
        assert_eq!(ctx.loaded_head(), stream.len() as u64, "split={split}");
        assert_eq!(ctx.snapshot_sequence(), split as u64, "split={split}");
        assert_eq!(*ctx.aggregate(), expected_state, "split={split}");

        // Compare next command's decision (accepted vs boundary rejection) against full replay.
        let mut oracle = expected_state.clone();
        let oracle_sink = EventSink::<Acc10>::default();
        let snap_sink = EventSink::<Acc10>::default();
        let ok_res_oracle = oracle
            .handle(AccCmd::ChargeIfUnlocked(50), &(), &oracle_sink)
            .await;
        let ok_res_snap = ctx
            .aggregate()
            .handle(AccCmd::ChargeIfUnlocked(50), &(), &snap_sink)
            .await;
        assert_eq!(ok_res_snap, ok_res_oracle, "split={split}");
        assert_eq!(
            snap_sink.collect().await,
            oracle_sink.collect().await,
            "split={split}"
        );
        assert_eq!(*ctx.aggregate(), oracle, "split={split}");

        // Boundary rejection decision (amount exceeds balance) must also match identically.
        let mut oracle_rej = expected_state.clone();
        let mut snap_rej = store.load_aggregate("split").await.unwrap();
        let rej_sink_o = EventSink::<Acc10>::default();
        let rej_sink_s = EventSink::<Acc10>::default();
        let err_o = oracle_rej
            .handle(AccCmd::ChargeIfUnlocked(10_000), &(), &rej_sink_o)
            .await;
        let err_s = snap_rej
            .aggregate()
            .handle(AccCmd::ChargeIfUnlocked(10_000), &(), &rej_sink_s)
            .await;
        assert_eq!(err_o, err_s, "split={split}");
    }
}

#[tokio::test]
async fn ahead_of_head_snapshot_is_discarded_on_sub_threshold_append() {
    let repo = MemSnapshotRepository::new();
    seed_events::<Acc100>(&repo, "ahead", 1).await;
    // Damaged snapshot claiming sequence 2 with bogus total 999 while interval = 100.
    repo.inject_raw_snapshot(
        Acc100::TYPE,
        "ahead",
        StoredSnapshot {
            aggregate_type: Acc100::TYPE.to_owned(),
            aggregate_id: "ahead".to_owned(),
            last_sequence: 2,
            schema_version: u64::from(Acc100::VERSION.get()),
            state: Some(
                serde_json::to_value(Acc100 {
                    value: 999,
                    applied: 999,
                    locked: false,
                })
                .unwrap(),
            ),
            state_bytes: 0,
            row_token: String::new(),
        },
    );

    let store = SnapshotEventStore::<_, Acc100>::new(repo.clone());
    let cqrs = CqrsFramework::new(store, vec![], ());
    cqrs.execute("ahead", AccCmd::Steps(vec![AccEvent::Added(1)]))
        .await
        .unwrap();

    // Invalid ahead-of-head row must be gone, not caught up to sequence 2.
    assert!(repo.snapshot_row(Acc100::TYPE, "ahead").is_none());

    let store2 = SnapshotEventStore::<_, Acc100>::new(repo);
    let mut loaded = store2.load_aggregate("ahead").await.unwrap();
    assert_eq!(loaded.aggregate().value, 2);
    assert_eq!(loaded.aggregate().applied, 2);
}

#[tokio::test]
async fn in_place_redaction_without_snapshot_fences_stale_reader() {
    let repo = MemSnapshotRepository::new();
    repo.push_raw_events(
        Acc1::TYPE,
        "redact-nosnap",
        vec![raw_event(
            Acc1::TYPE,
            "redact-nosnap",
            1,
            &AccEvent::Added(10),
        )],
    );

    let store = SnapshotEventStore::<_, Acc1>::new(repo.clone());
    let mut stale_ctx = store.load_aggregate("redact-nosnap").await.unwrap();
    assert_eq!(stale_ctx.snapshot_sequence(), 0);
    assert_eq!(stale_ctx.aggregate().value, 10);

    // In-place redaction changes event 1 from +10 to +3 without changing head=1 and with no snapshot.
    assert!(repo.redact_raw_event_in_place(
        Acc1::TYPE,
        "redact-nosnap",
        1,
        serde_json::to_value(AccEvent::Added(3)).unwrap(),
    ));

    let sink = EventSink::<Acc1>::default();
    stale_ctx
        .aggregate()
        .handle(AccCmd::Steps(vec![AccEvent::Added(1)]), &(), &sink)
        .await
        .unwrap();
    let err = store
        .commit(sink.collect().await, stale_ctx, HashMap::new())
        .await
        .unwrap_err();
    assert!(matches!(err, AggregateError::AggregateConflict), "{err}");
    assert!(repo.snapshot_row(Acc1::TYPE, "redact-nosnap").is_none());
}

#[tokio::test]
async fn undecodable_jsonb_state_none_triggers_cache_miss_recovery() {
    let repo = MemSnapshotRepository::new();
    seed_events::<Acc1>(&repo, "unreadable", 2).await;
    repo.inject_raw_snapshot(
        Acc1::TYPE,
        "unreadable",
        StoredSnapshot {
            aggregate_type: Acc1::TYPE.to_owned(),
            aggregate_id: "unreadable".to_owned(),
            last_sequence: 2,
            schema_version: u64::from(Acc1::VERSION.get()),
            state: None,
            state_bytes: 5,
            row_token: String::new(),
        },
    );

    let store = SnapshotEventStore::<_, Acc1>::new(repo.clone());
    let mut loaded = store.load_aggregate("unreadable").await.unwrap();
    assert_eq!(loaded.snapshot_sequence(), 0);
    assert_eq!(loaded.aggregate().value, 2);

    let cqrs = CqrsFramework::new(store, vec![], ());
    cqrs.execute("unreadable", AccCmd::Steps(vec![AccEvent::Added(5)]))
        .await
        .unwrap();
    let repaired = repo.snapshot_row(Acc1::TYPE, "unreadable").unwrap();
    assert_eq!(repaired.last_sequence, 3);
    let state: Acc1 = serde_json::from_value(repaired.state.unwrap()).unwrap();
    assert_eq!(state.value, 7);
}

#[tokio::test]
async fn sequence_zero_snapshot_is_ignored_and_discarded_on_sub_threshold_append() {
    let repo = MemSnapshotRepository::new();
    seed_events::<Acc100>(&repo, "seq-zero", 1).await;
    // Bogus sequence-zero snapshot with state value 999 must never be trusted or replayed upon.
    repo.inject_raw_snapshot(
        Acc100::TYPE,
        "seq-zero",
        StoredSnapshot {
            aggregate_type: Acc100::TYPE.to_owned(),
            aggregate_id: "seq-zero".to_owned(),
            last_sequence: 0,
            schema_version: u64::from(Acc100::VERSION.get()),
            state: Some(
                serde_json::to_value(Acc100 {
                    value: 999,
                    applied: 999,
                    locked: false,
                })
                .unwrap(),
            ),
            state_bytes: 0,
            row_token: String::new(),
        },
    );

    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store = SnapshotEventStore::<_, Acc100>::new(repo.clone()).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });
    let mut loaded = store.load_aggregate("seq-zero").await.unwrap();
    assert_eq!(loaded.snapshot_sequence(), 0);
    assert_eq!(loaded.aggregate().value, 1);
    assert_eq!(loaded.aggregate().applied, 1);
    assert_eq!(
        loads.lock().unwrap().pop().unwrap().outcome,
        SnapshotLoadOutcome::MissCorruptState
    );

    let cqrs = CqrsFramework::new(store, vec![], ());
    cqrs.execute("seq-zero", AccCmd::Steps(vec![AccEvent::Added(1)]))
        .await
        .unwrap();

    // Sub-threshold append must also discard the invalid sequence-zero row.
    assert!(repo.snapshot_row(Acc100::TYPE, "seq-zero").is_none());

    let store2 = SnapshotEventStore::<_, Acc100>::new(repo);
    let mut reloaded = store2.load_aggregate("seq-zero").await.unwrap();
    assert_eq!(reloaded.aggregate().value, 2);
    assert_eq!(reloaded.aggregate().applied, 2);
}

#[tokio::test]
async fn sequence_zero_event_in_stream_fails_load_aggregate_as_corrupt() {
    let repo = MemSnapshotRepository::new();
    repo.push_raw_events(
        Acc1::TYPE,
        "ev-zero-only",
        vec![raw_event(
            Acc1::TYPE,
            "ev-zero-only",
            0,
            &AccEvent::Added(5),
        )],
    );
    repo.push_raw_events(
        Acc1::TYPE,
        "ev-zero-and-one",
        vec![
            raw_event(Acc1::TYPE, "ev-zero-and-one", 0, &AccEvent::Added(5)),
            raw_event(Acc1::TYPE, "ev-zero-and-one", 1, &AccEvent::Added(2)),
        ],
    );
    repo.seed_snapshot(
        Acc1::TYPE,
        "ev-zero-and-one",
        SnapshotWrite {
            last_sequence: 1,
            schema_version: Acc1::VERSION.get(),
            state: serde_json::to_value(Acc1 {
                value: 2,
                applied: 1,
                locked: false,
            })
            .unwrap(),
        },
    );

    let store = SnapshotEventStore::<_, Acc1>::new(repo);
    for id in ["ev-zero-only", "ev-zero-and-one"] {
        let ev_err = store.load_events(id).await.unwrap_err();
        assert!(
            matches!(ev_err, AggregateError::UnexpectedError(_)),
            "{id}: {ev_err}"
        );
        let agg_err = store.load_aggregate(id).await.unwrap_err();
        assert!(
            matches!(agg_err, AggregateError::UnexpectedError(_)),
            "{id}: {agg_err}"
        );
    }
}

#[tokio::test]
async fn missing_event_covered_by_snapshot_fails_load_and_commit() {
    let repo = MemSnapshotRepository::new();
    repo.push_raw_events(
        Acc1::TYPE,
        "hidden-gap",
        vec![
            raw_event(Acc1::TYPE, "hidden-gap", 1, &AccEvent::Added(1)),
            raw_event(Acc1::TYPE, "hidden-gap", 3, &AccEvent::Added(1)),
        ],
    );
    repo.seed_snapshot(
        Acc1::TYPE,
        "hidden-gap",
        SnapshotWrite {
            last_sequence: 3,
            schema_version: Acc1::VERSION.get(),
            state: serde_json::to_value(Acc1 {
                value: 3,
                applied: 3,
                locked: false,
            })
            .unwrap(),
        },
    );

    let store = SnapshotEventStore::<_, Acc1>::new(repo);
    let ev_err = store.load_events("hidden-gap").await.unwrap_err();
    assert!(
        matches!(ev_err, AggregateError::UnexpectedError(_)),
        "{ev_err}"
    );
    let integrity_err = store
        .verify_stream_integrity("hidden-gap")
        .await
        .unwrap_err();
    assert!(
        matches!(integrity_err, AggregateError::UnexpectedError(_)),
        "{integrity_err}"
    );
    let agg_err = store.load_aggregate("hidden-gap").await.unwrap_err();
    assert!(
        matches!(agg_err, AggregateError::UnexpectedError(_)),
        "{agg_err}"
    );
}

#[tokio::test]
async fn failed_loads_emit_error_telemetry_and_durations() {
    let repo = MemSnapshotRepository::new();
    repo.push_raw_events(
        Acc1::TYPE,
        "broken-load",
        vec![
            raw_event(Acc1::TYPE, "broken-load", 1, &AccEvent::Added(1)),
            raw_event(Acc1::TYPE, "broken-load", 3, &AccEvent::Added(2)),
        ],
    );

    let loads: Arc<Mutex<Vec<SnapshotLoadReport>>> = Arc::default();
    let store = SnapshotEventStore::<_, Acc1>::new(repo).on_load({
        let loads = Arc::clone(&loads);
        move |r| loads.lock().unwrap().push(r)
    });

    let err = store.load_aggregate("broken-load").await.unwrap_err();
    assert!(matches!(err, AggregateError::UnexpectedError(_)), "{err}");

    let report = loads.lock().unwrap().pop().expect("load error report");
    assert_eq!(report.aggregate_type, Acc1::TYPE);
    assert_eq!(report.outcome, SnapshotLoadOutcome::Error);
    assert_eq!(report.snapshot_sequence, 0);
    assert_eq!(report.loaded_sequence, 0);
    assert_eq!(report.replayed_events, 0);
    assert_eq!(report.snapshot_bytes, 0);
    assert_eq!(report.encoded_snapshot_bytes, 0);
}
