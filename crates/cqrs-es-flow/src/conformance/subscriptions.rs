//! Subscription checks: checkpoints, consumer exclusion, atomic commit, rollback, batch reads,
//! and fenced failure recording.

use std::time::{Duration, Instant};

use super::Harness;
use super::support::{
    append, begin, begin_at, eventually, failure, now, read_log, reset, schedule_req, secs,
    spawn_req,
};
use crate::FlowError;
use crate::deadline::COMMAND_ID_KEY;
use crate::log::LogPosition;
use crate::store::{FailureOutcome, FlowStore, SubscriptionInfo, SubscriptionTx};
use cqrs_es::Aggregate;
use uuid::Uuid;

use super::fixture::{Counter, CounterCommand};

fn fresh(name: &str) -> SubscriptionInfo {
    SubscriptionInfo {
        name: name.to_owned(),
        position: LogPosition::START,
        parked: false,
        parked_position: None,
        attempts: 0,
        last_error: None,
        retry_at: None,
    }
}

/// `begin_subscription` on an unknown name creates its checkpoint at `START` (unparked, no
/// failures) and yields a transaction that sees an empty log.
pub async fn begin_creates_the_checkpoint_at_start<H: Harness>(h: &H) {
    let store = h.store();
    assert_eq!(
        store.subscription("s").await.expect("subscription"),
        None,
        "a subscription that never began has no state"
    );
    let mut tx = begin(h, "s").await;
    assert_eq!(tx.checkpoint(), LogPosition::START);
    assert!(
        tx.read_batch(10).await.expect("read_batch").is_empty(),
        "empty log"
    );
    tx.rollback().await.expect("rollback");
    assert_eq!(
        store.subscription("s").await.expect("subscription"),
        Some(fresh("s"))
    );
}

/// While a transaction is open on a name (and events are readable) `begin_subscription` returns
/// `None` without blocking; other names are free; commit and rollback release the name.
pub async fn one_consumer_at_a_time<H: Harness>(h: &H) {
    let store = h.store();
    append(h, "a", 3).await;
    let first = begin(h, "s").await;
    let second = tokio::time::timeout(
        Duration::from_secs(10),
        store.begin_subscription("s", now(h)),
    )
    .await
    .expect("begin_subscription must not block on a held checkpoint")
    .expect("begin_subscription");
    assert!(second.is_none(), "a second consumer got the checkpoint");
    begin(h, "other").await.rollback().await.expect("rollback");
    first.rollback().await.expect("rollback");

    let again = begin(h, "s").await;
    again.commit().await.expect("commit");
    begin(h, "s").await.rollback().await.expect("rollback");
}

/// Two names have independent checkpoints.
pub async fn checkpoints_are_per_subscription<H: Harness>(h: &H) {
    let store = h.store();
    append(h, "a", 2).await;
    let mut tx = begin(h, "one").await;
    let batch = tx.read_batch(10).await.expect("read_batch");
    assert_eq!(batch.len(), 2);
    tx.advance(batch[0].position).await.expect("advance");
    tx.commit().await.expect("commit");

    let other = begin(h, "two").await;
    assert_eq!(other.checkpoint(), LogPosition::START);
    other.rollback().await.expect("rollback");
    let one = begin(h, "one").await;
    assert_eq!(one.checkpoint(), batch[0].position);
    one.rollback().await.expect("rollback");
    assert_eq!(
        store
            .subscription("one")
            .await
            .expect("info")
            .map(|i| i.position),
        Some(batch[0].position)
    );
}

/// `read_batch` returns events after the checkpoint in log order, honours the limit, is
/// repeatable until the checkpoint moves, and keeps each aggregate's events in sequence.
pub async fn read_batch_orders_and_limits_events<H: Harness>(h: &H) {
    append(h, "a", 3).await;
    append(h, "b", 2).await;
    reset(h, "a").await;
    let mut tx = begin(h, "s").await;
    let all = tx.read_batch(100).await.expect("read_batch");
    let order: Vec<(&str, u64, &str)> = all
        .iter()
        .map(|e| (e.aggregate_id.as_str(), e.sequence, e.event_type.as_str()))
        .collect();
    assert_eq!(
        order,
        [
            ("a", 1, "Added"),
            ("a", 2, "Added"),
            ("a", 3, "Added"),
            ("b", 1, "Added"),
            ("b", 2, "Added"),
            ("a", 4, "Reset"),
        ],
        "commit order, per-aggregate sequences"
    );
    assert!(
        all.windows(2).all(|w| w[0].position < w[1].position),
        "positions strictly increase: {all:?}"
    );
    for limit in [1, 2, 5] {
        let part = tx.read_batch(limit).await.expect("read_batch");
        assert_eq!(part, all[..limit], "limit {limit} is a prefix");
    }
    assert_eq!(
        tx.read_batch(100).await.expect("read_batch"),
        all,
        "reading again without advancing returns the same events"
    );
    tx.rollback().await.expect("rollback");
}

/// A logged event identifies its aggregate and carries the command metadata.
pub async fn log_events_carry_identity_and_command_metadata<H: Harness>(h: &H) {
    let command_id = Uuid::new_v4();
    let metadata = std::collections::HashMap::from([
        (COMMAND_ID_KEY.to_owned(), command_id.to_string()),
        ("conformance.note".to_owned(), "hello".to_owned()),
    ]);
    h.commands()
        .execute("m1", CounterCommand::Add(1), metadata)
        .await
        .expect("command");
    let log = read_log(h).await;
    assert_eq!(log.len(), 1);
    let e = &log[0];
    assert_eq!(e.aggregate_type, Counter::TYPE);
    assert_eq!(e.aggregate_id, "m1");
    assert_eq!(
        (e.sequence, e.event_type.as_str(), e.event_version.as_str()),
        (1, "Added", "1.0")
    );
    assert!(e.payload.is_object(), "payload: {}", e.payload);
    assert_eq!(
        e.metadata_str(COMMAND_ID_KEY),
        Some(command_id.to_string().as_str())
    );
    assert_eq!(e.metadata_str("conformance.note"), Some("hello"));
}

/// Writes made through the transaction (spawn, schedule) and the checkpoint advance become
/// visible together on commit.
pub async fn advance_and_commit_apply_the_writes_with_the_checkpoint<H: Harness>(h: &H) {
    let store = h.store();
    append(h, "a", 3).await;
    let id = Uuid::new_v4();
    let mut tx = begin(h, "s").await;
    let batch = tx.read_batch(2).await.expect("read_batch");
    assert_eq!(batch.iter().map(|e| e.sequence).collect::<Vec<_>>(), [1, 2]);
    assert!(
        tx.spawn_workflow(spawn_req(id, now(h)))
            .await
            .expect("spawn"),
        "new instance"
    );
    let scheduled = tx
        .schedule_deadline(schedule_req("o1", now(h) + secs(5), "x"))
        .await
        .expect("schedule");
    tx.advance(batch[1].position).await.expect("advance");
    tx.commit().await.expect("commit");

    assert_eq!(
        store
            .subscription("s")
            .await
            .expect("info")
            .map(|i| i.position),
        Some(batch[1].position)
    );
    assert!(store.instance(id).await.expect("instance").is_some());
    assert!(
        store
            .deadline(scheduled.id)
            .await
            .expect("deadline")
            .is_some()
    );

    let mut next = begin(h, "s").await;
    assert_eq!(next.checkpoint(), batch[1].position);
    let rest = next.read_batch(10).await.expect("read_batch");
    assert_eq!(rest.iter().map(|e| e.sequence).collect::<Vec<_>>(), [3]);
    next.rollback().await.expect("rollback");
}

/// `checkpoint()` is the checkpoint the transaction locked: `advance` does not change it
/// (the new position only takes effect on commit).
pub async fn checkpoint_is_the_locked_one_until_commit<H: Harness>(h: &H) {
    append(h, "a", 2).await;
    let mut tx = begin(h, "s").await;
    let batch = tx.read_batch(10).await.expect("read_batch");
    tx.advance(batch[0].position).await.expect("advance");
    assert_eq!(
        tx.checkpoint(),
        LogPosition::START,
        "checkpoint() reports the locked checkpoint, not the pending one"
    );
    tx.rollback().await.expect("rollback");
}

async fn assert_nothing_left<H: Harness>(h: &H, id: Uuid, deadline_id: Uuid) {
    let store = h.store();
    assert!(
        store.instance(id).await.expect("instance").is_none(),
        "spawned instance survived"
    );
    assert!(store.history(id, 10).await.expect("history").is_empty());
    assert!(
        store
            .deadline(deadline_id)
            .await
            .expect("deadline")
            .is_none(),
        "scheduled deadline survived"
    );
    assert!(
        store
            .history(deadline_id, 10)
            .await
            .expect("history")
            .is_empty()
    );
    assert_eq!(
        store
            .subscription("s")
            .await
            .expect("info")
            .map(|i| i.position),
        Some(LogPosition::START),
        "the checkpoint moved"
    );
}

async fn write_everything<H: Harness>(h: &H, tx: &mut dyn SubscriptionTx, id: Uuid) -> Uuid {
    let batch = tx.read_batch(10).await.expect("read_batch");
    assert_eq!(batch.len(), 2);
    assert!(
        tx.spawn_workflow(spawn_req(id, now(h)))
            .await
            .expect("spawn")
    );
    let scheduled = tx
        .schedule_deadline(schedule_req("o1", now(h) + secs(5), "x"))
        .await
        .expect("schedule");
    assert_eq!(scheduled.generation, 1);
    tx.advance(batch[1].position).await.expect("advance");
    scheduled.id
}

/// Rolling back leaves nothing: no checkpoint move, no instance, no deadline, no history; the
/// ids can be used again with fresh generations.
pub async fn rollback_leaves_nothing<H: Harness>(h: &H) {
    append(h, "a", 2).await;
    let id = Uuid::new_v4();
    let mut tx = begin(h, "s").await;
    let deadline_id = write_everything(h, &mut *tx, id).await;
    tx.rollback().await.expect("rollback");
    assert_nothing_left(h, id, deadline_id).await;

    let mut again = begin(h, "s").await;
    assert_eq!(again.checkpoint(), LogPosition::START);
    assert_eq!(again.read_batch(10).await.expect("read_batch").len(), 2);
    assert!(
        again
            .spawn_workflow(spawn_req(id, now(h)))
            .await
            .expect("spawn"),
        "the id is free again"
    );
    again.rollback().await.expect("rollback");
}

/// Dropping a transaction without committing rolls it back (a backend may finish that in the
/// background, so the subscription becomes available again shortly after).
pub async fn dropping_a_transaction_rolls_back<H: Harness>(h: &H) {
    append(h, "a", 2).await;
    let id = Uuid::new_v4();
    let mut tx = begin(h, "s").await;
    let deadline_id = write_everything(h, &mut *tx, id).await;
    drop(tx);
    eventually(
        "the dropped transaction to release its subscription",
        || async {
            match h.store().begin_subscription("s", now(h)).await {
                Ok(Some(tx)) => {
                    tx.rollback().await.expect("rollback");
                    true
                }
                _ => false,
            }
        },
    )
    .await;
    assert_nothing_left(h, id, deadline_id).await;
}

/// A failure observed at an older checkpoint is `Stale` (nothing changes, parking included); at
/// the current checkpoint attempts count up and `park_now` parks regardless of the budget.
pub async fn failure_recording_is_fenced_on_the_observed_checkpoint<H: Harness>(h: &H) {
    let store = h.store();
    append(h, "a", 2).await;
    let t = now(h);
    let later = t + secs(30);

    let mut tx = begin_at(h, "s", later).await;
    let first = tx.read_batch(1).await.expect("read_batch")[0].position;
    tx.advance(first).await.expect("advance");
    tx.commit().await.expect("commit");

    for park_now in [false, true] {
        let outcome = store
            .record_subscription_failure(
                "s",
                LogPosition::START,
                failure("late", later, 1, park_now),
            )
            .await
            .expect("record failure");
        assert_eq!(outcome, FailureOutcome::Stale, "park_now = {park_now}");
    }
    let info = store
        .subscription("s")
        .await
        .expect("info")
        .expect("exists");
    assert_eq!(
        (info.attempts, info.parked, info.last_error, info.retry_at),
        (0, false, None, None),
        "a stale failure changes nothing"
    );

    let outcome = store
        .record_subscription_failure("s", first, failure("fatal", later, 10, true))
        .await
        .expect("record failure");
    assert_eq!(
        outcome,
        FailureOutcome::Recorded {
            attempts: 1,
            parked: true,
            retry_at: later
        },
        "park_now parks at once and retries `now`"
    );
    let info = store
        .subscription("s")
        .await
        .expect("info")
        .expect("exists");
    assert!(info.parked);
    assert_eq!(info.position, first, "the checkpoint is untouched");
}

/// Attempts count up with the policy's backoff; the exhausted budget parks; `begin` honours
/// `retry_at` against the worker's clock and refuses a parked subscription.
pub async fn failure_attempts_backoff_and_park<H: Harness>(h: &H) {
    let store = h.store();
    append(h, "a", 1).await;
    let t = now(h);
    let record = |error: &'static str| async move {
        store
            .record_subscription_failure("s", LogPosition::START, failure(error, t, 3, false))
            .await
            .expect("record failure")
    };
    assert_eq!(
        record("e1").await,
        FailureOutcome::Recorded {
            attempts: 1,
            parked: false,
            retry_at: t + secs(10)
        }
    );
    assert!(
        store
            .begin_subscription("s", t)
            .await
            .expect("begin")
            .is_none(),
        "backing off"
    );
    assert!(
        store
            .begin_subscription("s", t + secs(9))
            .await
            .expect("begin")
            .is_none(),
        "still backing off"
    );
    begin_at(h, "s", t + secs(11))
        .await
        .rollback()
        .await
        .expect("rollback");

    assert_eq!(
        record("e2").await,
        FailureOutcome::Recorded {
            attempts: 2,
            parked: false,
            retry_at: t + secs(20)
        }
    );
    assert_eq!(
        record("e3").await,
        FailureOutcome::Recorded {
            attempts: 3,
            parked: true,
            retry_at: t + secs(40)
        },
        "the third failure exhausts the budget"
    );
    let info = store
        .subscription("s")
        .await
        .expect("info")
        .expect("exists");
    assert_eq!(
        (info.attempts, info.parked, info.last_error.as_deref()),
        (3, true, Some("e3"))
    );
    assert!(
        store
            .begin_subscription("s", t + secs(100_000))
            .await
            .expect("begin")
            .is_none(),
        "a parked subscription stays parked whatever the time"
    );
}

/// A failure on a subscription that never began creates its checkpoint at `START`.
pub async fn a_failure_on_a_subscription_that_never_began_creates_it<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let outcome = store
        .record_subscription_failure("fresh", LogPosition::START, failure("boom", t, 3, false))
        .await
        .expect("record failure");
    assert!(
        matches!(
            outcome,
            FailureOutcome::Recorded {
                attempts: 1,
                parked: false,
                ..
            }
        ),
        "{outcome:?}"
    );
    let info = store
        .subscription("fresh")
        .await
        .expect("info")
        .expect("created");
    assert_eq!(
        (info.position, info.attempts, info.last_error.as_deref()),
        (LogPosition::START, 1, Some("boom"))
    );
}

/// `advance` + `commit` set the checkpoint and clear attempts, error and `retry_at`.
pub async fn advance_and_commit_clear_the_failure_state<H: Harness>(h: &H) {
    let store = h.store();
    append(h, "a", 2).await;
    let t = now(h);
    for error in ["e1", "e2"] {
        store
            .record_subscription_failure("s", LogPosition::START, failure(error, t, 5, false))
            .await
            .expect("record failure");
    }
    assert_eq!(
        store
            .subscription("s")
            .await
            .expect("info")
            .expect("exists")
            .attempts,
        2
    );
    let mut tx = begin_at(h, "s", t + secs(60)).await;
    let batch = tx.read_batch(10).await.expect("read_batch");
    tx.advance(batch[0].position).await.expect("advance");
    tx.commit().await.expect("commit");
    let info = store
        .subscription("s")
        .await
        .expect("info")
        .expect("exists");
    assert_eq!(info.position, batch[0].position);
    assert_eq!(
        (info.attempts, info.last_error, info.retry_at, info.parked),
        (0, None, None, false)
    );
}

/// `resume_subscription` unparks, resets the attempt budget and `retry_at`, keeps the last
/// error and the checkpoint; an unknown name is `NotFound`.
pub async fn resume_unparks_and_resets_the_budget<H: Harness>(h: &H) {
    let store = h.store();
    assert!(
        matches!(
            store.resume_subscription("nope").await,
            Err(FlowError::NotFound(_))
        ),
        "unknown subscription"
    );
    append(h, "a", 1).await;
    let t = now(h);
    let outcome = store
        .record_subscription_failure("s", LogPosition::START, failure("fatal", t, 10, true))
        .await
        .expect("record failure");
    assert!(matches!(
        outcome,
        FailureOutcome::Recorded { parked: true, .. }
    ));
    assert!(
        store
            .begin_subscription("s", t + secs(1000))
            .await
            .expect("begin")
            .is_none(),
        "parked"
    );
    store.resume_subscription("s").await.expect("resume");
    let info = store
        .subscription("s")
        .await
        .expect("info")
        .expect("exists");
    assert_eq!(
        (info.parked, info.attempts, info.retry_at, info.position),
        (false, 0, None, LogPosition::START)
    );
    assert_eq!(
        info.last_error.as_deref(),
        Some("fatal"),
        "kept for diagnosis"
    );
    begin_at(h, "s", t)
        .await
        .rollback()
        .await
        .expect("rollback");
}

/// A failure recorded while another consumer holds the checkpoint is `Stale` once that consumer
/// commits past it (the backend may answer before or after the commit).
pub async fn a_failure_against_a_lock_holder_is_stale_once_it_moves_on<H: Harness>(h: &H) {
    append(h, "a", 1).await;
    let t = now(h);
    let mut tx = begin(h, "s").await;
    let event = tx.read_batch(1).await.expect("read_batch")[0].position;
    let late = tokio::spawn({
        let store = h.store().clone();
        async move {
            store
                .record_subscription_failure("s", LogPosition::START, failure("late", t, 1, true))
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    tx.advance(event).await.expect("advance");
    tx.commit().await.expect("commit");
    let outcome = late.await.expect("task").expect("record failure");
    assert_eq!(outcome, FailureOutcome::Stale);
    let info = h
        .store()
        .subscription("s")
        .await
        .expect("info")
        .expect("exists");
    assert_eq!(
        (info.parked, info.attempts, info.position),
        (false, 0, event)
    );
}

/// `wait_for_log` resolves (well before `max`) once a new event is readable for a subscription
/// the store has begun.
pub async fn wait_for_log_resolves_when_events_arrive<H: Harness>(h: &H) {
    let store = h.store();
    begin(h, "s").await.rollback().await.expect("rollback");
    let started = Instant::now();
    let wait = async {
        store.wait_for_log(Duration::from_secs(30)).await;
        started.elapsed()
    };
    let writer = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        append(h, "a", 1).await;
    };
    let (elapsed, ()) = tokio::join!(wait, writer);
    assert!(
        elapsed < Duration::from_secs(20),
        "waited {elapsed:?} for a new event"
    );
}

/// `wait_for_log` never outlives `max`, even with nothing to read.
pub async fn wait_for_log_returns_by_max_when_idle<H: Harness>(h: &H) {
    let store = h.store();
    begin(h, "s").await.rollback().await.expect("rollback");
    tokio::time::timeout(
        Duration::from_secs(10),
        store.wait_for_log(Duration::from_millis(200)),
    )
    .await
    .expect("wait_for_log overran its maximum");
}

/// Backends that can detect per-aggregate ordering violations (see
/// [`Harness::inject_ordering_violation`]): the safe prefix is delivered, then `read_batch`
/// reports [`FlowError::OrderingViolation`] and the caller can park the subscription. Other
/// backends pass trivially.
pub async fn an_ordering_violation_delivers_the_safe_prefix_then_reports_it<H: Harness>(h: &H) {
    let store = h.store();
    append(h, "warm", 3).await;
    if !h.inject_ordering_violation("victim").await {
        return;
    }
    h.settle().await;

    let mut tx = begin(h, "s").await;
    let prefix = tx
        .read_batch(100)
        .await
        .expect("the safe prefix is delivered, not an error");
    assert_eq!(prefix.len(), 3, "{prefix:?}");
    assert!(prefix.iter().all(|e| e.aggregate_id == "warm"));
    let last = prefix[2].position;
    tx.advance(last).await.expect("advance");
    tx.commit().await.expect("commit");

    let mut tx = begin(h, "s").await;
    match tx.read_batch(100).await {
        Err(FlowError::OrderingViolation(message)) => {
            // The message names the offending row by aggregate type, sequence and
            // `(tx, position)` — never by aggregate id: an id is subject-linked for
            // several aggregate types, and this text lands in logs and
            // `flow_checkpoints.last_error`.
            assert!(
                message.contains("Counter") && message.contains("sequence 2"),
                "names the offending row by type and sequence: {message}"
            );
            assert!(
                !message.contains("victim"),
                "the aggregate id must not appear: {message}"
            );
        }
        other => panic!("expected OrderingViolation with no safe prefix left, got {other:?}"),
    }
    tx.rollback().await.expect("rollback");

    let t = now(h);
    let outcome = store
        .record_subscription_failure("s", last, failure("ordering", t, 10, true))
        .await
        .expect("record failure");
    assert_eq!(
        outcome,
        FailureOutcome::Recorded {
            attempts: 1,
            parked: true,
            retry_at: t
        }
    );
    assert!(
        store
            .begin_subscription("s", t)
            .await
            .expect("begin")
            .is_none()
    );
}
