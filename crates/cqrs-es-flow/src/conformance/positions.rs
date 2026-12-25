//! Position checks: `FlowStore::latest_position` (the token a read-your-writes wait targets)
//! and that a subscription's checkpoint reaches it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use cqrs_es::Aggregate;

use super::Harness;
use super::fixture::Counter;
use super::support::{append, begin, failure, now, read_log};
use crate::consistency::{Consistency, Sources, WaitError};
use crate::log::{LogEvent, LogPosition};
use crate::store::FlowStore;

/// The logged events of counter `id`, in log order.
fn events_of(log: &[LogEvent], id: &str) -> Vec<LogEvent> {
    log.iter()
        .filter(|e| e.aggregate_type == Counter::TYPE && e.aggregate_id == id)
        .cloned()
        .collect()
}

async fn latest<H: Harness>(h: &H, id: &str) -> Option<LogPosition> {
    h.store()
        .latest_position(Counter::TYPE, id)
        .await
        .expect("latest_position")
}

/// An aggregate that never committed an event has no position, even when others have, and the
/// type is part of the key.
pub async fn none_for_an_unknown_aggregate<H: Harness>(h: &H) {
    assert_eq!(latest(h, "nobody").await, None, "empty log");
    append(h, "somebody", 2).await;
    assert_eq!(
        latest(h, "nobody").await,
        None,
        "another aggregate has events"
    );
    assert_eq!(
        h.store()
            .latest_position("Other", "somebody")
            .await
            .expect("latest_position"),
        None,
        "same id, other aggregate type"
    );
}

/// With events of two aggregates interleaved, each aggregate's position is that of its own
/// newest event, never the other's (I10).
pub async fn newest_event_of_the_aggregate<H: Harness>(h: &H) {
    // I10
    append(h, "a", 1).await;
    append(h, "b", 1).await;
    append(h, "a", 1).await;
    append(h, "b", 1).await;
    append(h, "a", 1).await;
    let log = read_log(h).await;
    let a = events_of(&log, "a");
    let b = events_of(&log, "b");
    assert_eq!((a.len(), b.len()), (3, 2), "setup: {log:?}");
    let a3 = a.iter().find(|e| e.sequence == 3).expect("a's third event");
    let b2 = b
        .iter()
        .find(|e| e.sequence == 2)
        .expect("b's second event");
    assert_eq!(latest(h, "a").await, Some(a3.position), "a");
    assert_eq!(latest(h, "b").await, Some(b2.position), "b");
    assert!(
        a3.position > b2.position,
        "setup: a's newest event is the newest overall"
    );

    append(h, "b", 1).await;
    let b3 = events_of(&read_log(h).await, "b")
        .into_iter()
        .find(|e| e.sequence == 3)
        .expect("b's third event");
    assert_eq!(
        latest(h, "b").await,
        Some(b3.position),
        "b after more events"
    );
    assert_eq!(latest(h, "a").await, Some(a3.position), "a is unaffected");
}

/// One command that commits two events: the position is that of the second, so at or after
/// every event the command committed.
pub async fn at_or_after_every_event_of_the_command<H: Harness>(h: &H) {
    // I10
    append(h, "a", 1).await;
    let before = latest(h, "a").await.expect("position after one event");
    append(h, "a", 2).await;
    let events = events_of(&read_log(h).await, "a");
    assert_eq!(events.len(), 3, "setup: {events:?}");
    let (second, first_of_command) = (&events[2], &events[1]);
    let got = latest(h, "a").await.expect("position after the command");
    assert_eq!(got, second.position, "the command's last event");
    assert!(got >= first_of_command.position, "its first event too");
    assert!(got > before, "and past the previous command");
}

/// Once a subscription has handled everything up to the token and committed, its checkpoint is
/// at or past the token and `Consistency::wait` returns `Ok`; before that it does not (I11).
pub async fn checkpoint_reaches_the_token<H: Harness>(h: &H) {
    // I11
    const NAME: &str = "conformance.positions";
    let consistency = Consistency::new(Arc::new(h.store().clone()))
        .with_timeout(Duration::from_millis(100))
        .with_poll(Duration::from_millis(5), Duration::from_millis(20));
    let sources = Sources::new().named(NAME);

    append(h, "a", 1).await;
    append(h, "b", 1).await;
    append(h, "a", 2).await;
    let token = consistency
        .token_for(Counter::TYPE, "a")
        .await
        .expect("token_for")
        .expect("a token for an aggregate with events");
    assert_eq!(Some(token.position()), latest(h, "a").await);

    begin(h, NAME).await.rollback().await.expect("rollback");
    let err = consistency
        .wait(&sources, token)
        .await
        .expect_err("the subscription has not handled anything yet");
    assert!(
        matches!(err, WaitError::Timeout { .. } | WaitError::Flow(_)),
        "{err:?}"
    );

    let mut tx = begin(h, NAME).await;
    let batch = tx.read_batch(10_000).await.expect("read_batch");
    let last = batch.last().expect("events to handle").position;
    assert!(last >= token.position(), "the batch reaches the token");
    tx.advance(last).await.expect("advance");
    tx.commit().await.expect("commit");

    let info = h
        .store()
        .subscription(NAME)
        .await
        .expect("subscription")
        .expect("the checkpoint exists");
    assert!(
        info.position >= token.position(),
        "checkpoint {:?} before the token {:?}",
        info.position,
        token.position()
    );
    consistency
        .with_timeout(Duration::from_secs(5))
        .wait(&sources, token)
        .await
        .expect("wait after the checkpoint passed the token");
}

/// Every required source must cover the target. Parking on a later event
/// leaves earlier committed coverage valid even when another source is ahead.
pub async fn parked_coverage_is_target_specific<H: Harness>(h: &H) {
    const FAST: &str = "conformance.fast";
    const SLOW: &str = "conformance.slow";
    let consistency = Consistency::new(Arc::new(h.store().clone()));
    let sources = Sources::new().named(FAST).named(SLOW);
    append(h, "a", 1).await;
    let first = consistency
        .token_for(Counter::TYPE, "a")
        .await
        .expect("lookup")
        .expect("first");
    append(h, "a", 1).await;
    let second = consistency
        .token_for(Counter::TYPE, "a")
        .await
        .expect("lookup")
        .expect("second");
    for (name, limit, target) in [(FAST, 2, second), (SLOW, 1, first)] {
        let mut tx = begin(h, name).await;
        let batch = tx.read_batch(limit).await.expect("read");
        assert_eq!(batch.last().expect("event").position, target.position());
        tx.advance(target.position()).await.expect("advance");
        tx.commit().await.expect("commit");
    }
    h.store()
        .record_subscription_failure(
            SLOW,
            first.position(),
            failure("second event", now(h), 1, false),
        )
        .await
        .expect("park");
    consistency
        .wait(&sources, first)
        .await
        .expect("both covered");
    assert!(matches!(
        consistency.wait(&sources, second).await,
        Err(WaitError::SourceParked { name: SLOW, .. })
    ));
}

/// A source parked on a failing event fails the wait with `SourceParked`, well before the
/// timeout (I12).
pub async fn wait_on_a_parked_source_fails_fast<H: Harness>(h: &H) {
    // I12
    const NAME: &str = "conformance.parked";
    append(h, "a", 1).await;
    let consistency = Consistency::new(Arc::new(h.store().clone()))
        .with_timeout(Duration::from_secs(30))
        .with_poll(Duration::from_millis(5), Duration::from_millis(20));
    let token = consistency
        .token_for(Counter::TYPE, "a")
        .await
        .expect("token_for")
        .expect("a token");

    // A handler that always fails: attempts are charged against the checkpoint until the
    // retry policy (2 attempts) parks it.
    let at = now(h);
    let mut tx = begin(h, NAME).await;
    let checkpoint = tx.checkpoint();
    assert!(!tx.read_batch(10).await.expect("read_batch").is_empty());
    tx.rollback().await.expect("rollback");
    for _ in 0..2 {
        h.store()
            .record_subscription_failure(NAME, checkpoint, failure("handler failed", at, 2, false))
            .await
            .expect("record failure");
    }
    let info = h
        .store()
        .subscription(NAME)
        .await
        .expect("subscription")
        .expect("exists");
    assert!(info.parked, "setup: {info:?}");

    let started = Instant::now();
    let err = consistency
        .wait(&Sources::new().named(NAME), token)
        .await
        .expect_err("a parked source cannot catch up");
    match err {
        WaitError::SourceParked { name, last_error } => {
            assert_eq!(name, NAME);
            assert_eq!(last_error.as_deref(), Some("handler failed"));
        }
        other => panic!("expected SourceParked, got {other:?}"),
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "failed after {:?}, not at the first poll that saw it",
        started.elapsed()
    );
}

/// `write_position` finds one write by the id its events carry under `flow.write_id`: the
/// position of that write's newest event, whatever the aggregate committed before or after it;
/// `None` for a write id that no event carries (a command without events) or another
/// aggregate's.
pub async fn write_position_is_the_writes_own<H: Harness>(h: &H) {
    use std::collections::HashMap;

    use super::fixture::CounterCommand;
    use crate::command::WRITE_ID_KEY;
    async fn write<H: Harness>(h: &H, id: &str, n: u64, write_id: uuid::Uuid) {
        let metadata = HashMap::from([(WRITE_ID_KEY.to_owned(), write_id.to_string())]);
        h.commands()
            .execute(id, CounterCommand::Add(n), metadata)
            .await
            .expect("execute");
        h.settle().await;
    }
    let lookup = |id: &'static str, write_id: uuid::Uuid| async move {
        h.store()
            .write_position(Counter::TYPE, id, write_id)
            .await
            .expect("write_position")
    };
    let (w1, w2, unknown) = (
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
    );
    append(h, "w", 1).await;
    write(h, "w", 2, w1).await;
    let after_w1 = latest(h, "w").await;
    write(h, "w", 1, w2).await;
    append(h, "w", 1).await;

    let log = events_of(&read_log(h).await, "w");
    let tagged = |w: uuid::Uuid| {
        log.iter()
            .filter(|e| e.metadata_str(WRITE_ID_KEY) == Some(w.to_string().as_str()))
            .map(|e| e.position)
            .max()
    };
    assert_eq!(
        tagged(w1),
        after_w1,
        "setup: w1 wrote the newest event then"
    );
    assert!(
        tagged(w1).is_some() && tagged(w2).is_some(),
        "setup: {log:?}"
    );
    assert_eq!(lookup("w", w1).await, tagged(w1), "w1's own newest event");
    assert_eq!(lookup("w", w2).await, tagged(w2), "w2's own");
    assert_ne!(
        lookup("w", w2).await,
        latest(h, "w").await,
        "not the aggregate's newest, which a later command wrote"
    );
    assert_eq!(lookup("w", unknown).await, None, "no event carries it");
    assert_eq!(lookup("other", w1).await, None, "another aggregate");
}
