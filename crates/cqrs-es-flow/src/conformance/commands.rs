//! Command-id deduplication on the event store side (the receiver half of the idempotency
//! contract in [`crate::idempotency`]).

use std::sync::Arc;

use cqrs_es::AggregateError;
use uuid::Uuid;

use super::Harness;
use super::fixture::{CounterCommand, CounterError};
use super::support::{append, logged, send};
use crate::idempotency::{Executed, is_duplicate_command};

/// Sends a command and classifies the outcome: applied, or refused as a duplicate. Any other
/// error is a failure of the check.
async fn dedupe<H: Harness>(
    h: &H,
    id: &str,
    command: CounterCommand,
    command_id: Uuid,
) -> Executed {
    match send(h, id, command, Some(command_id)).await {
        Ok(()) => Executed::Applied,
        Err(e) if is_duplicate_command(&e) => Executed::Duplicate,
        Err(e) => panic!("expected the command to apply or be a duplicate, got {e:?}"),
    }
}

/// A repeated command id is recognised by `is_duplicate_command` and writes nothing; a
/// different id still applies.
pub async fn a_repeated_command_id_is_a_recognised_duplicate_and_writes_nothing<H: Harness>(h: &H) {
    append(h, "o1", 1).await;
    let id = Uuid::new_v4();
    send(h, "o1", CounterCommand::Add(1), Some(id))
        .await
        .expect("first delivery");
    let err = send(h, "o1", CounterCommand::Add(1), Some(id))
        .await
        .expect_err("the second delivery must be refused");
    assert!(
        is_duplicate_command(&err),
        "not recognised as a duplicate: {err:?}"
    );
    assert!(
        !matches!(
            err,
            AggregateError::UserError(CounterError) | AggregateError::AggregateConflict
        ),
        "a duplicate is neither a domain rejection nor a retryable conflict: {err:?}"
    );
    assert_eq!(logged(h, "o1").await, 2, "the refused commit wrote nothing");
    send(h, "o1", CounterCommand::Add(1), Some(Uuid::new_v4()))
        .await
        .expect("another command id applies");
    assert_eq!(logged(h, "o1").await, 3);
}

/// The key is scoped to the aggregate instance: the same command id on two instances is two
/// independent commands.
pub async fn dedupe_is_scoped_per_aggregate_instance<H: Harness>(h: &H) {
    let id = Uuid::new_v4();
    for agg in ["o1", "o2"] {
        assert_eq!(
            dedupe(h, agg, CounterCommand::Add(1), id).await,
            Executed::Applied,
            "{agg}"
        );
    }
    assert_eq!(
        dedupe(h, "o1", CounterCommand::Add(1), id).await,
        Executed::Duplicate
    );
    assert_eq!(
        dedupe(h, "o2", CounterCommand::Add(1), id).await,
        Executed::Duplicate
    );
    assert_eq!((logged(h, "o1").await, logged(h, "o2").await), (1, 1));
}

/// Several events of one command are one entry: they commit together and dedupe as one.
pub async fn a_command_with_several_events_dedupes_as_one<H: Harness>(h: &H) {
    let id = Uuid::new_v4();
    assert_eq!(
        dedupe(h, "c", CounterCommand::Add(3), id).await,
        Executed::Applied
    );
    assert_eq!(logged(h, "c").await, 3);
    assert_eq!(
        dedupe(h, "c", CounterCommand::Add(3), id).await,
        Executed::Duplicate
    );
    assert_eq!(logged(h, "c").await, 3);
    assert_eq!(
        dedupe(h, "c", CounterCommand::Add(2), Uuid::new_v4()).await,
        Executed::Applied
    );
    assert_eq!(logged(h, "c").await, 5);
}

/// Not deduplicated: commands without an id, commands the aggregate rejected, and commands that
/// produced no events (a later command with the same id applies).
pub async fn commands_without_an_id_or_without_events_are_not_deduplicated<H: Harness>(h: &H) {
    for _ in 0..2 {
        send(h, "c-1", CounterCommand::Add(1), None)
            .await
            .expect("no command id");
    }
    assert_eq!(logged(h, "c-1").await, 2);

    let id = Uuid::new_v4();
    let rejected = send(h, "c-2", CounterCommand::Reject, Some(id)).await;
    assert!(
        matches!(rejected, Err(AggregateError::UserError(CounterError))),
        "{rejected:?}"
    );
    assert_eq!(
        dedupe(h, "c-2", CounterCommand::Add(1), id).await,
        Executed::Applied
    );

    let id = Uuid::new_v4();
    assert_eq!(
        dedupe(h, "c-3", CounterCommand::Add(0), id).await,
        Executed::Applied
    );
    assert_eq!(
        logged(h, "c-3").await,
        0,
        "a command without events writes nothing"
    );
    assert_eq!(
        dedupe(h, "c-3", CounterCommand::Add(1), id).await,
        Executed::Applied
    );
    assert_eq!(logged(h, "c-3").await, 1);
}

/// Concurrent deliveries of one command: exactly one commits, the others are duplicates (after
/// at most some optimistic-concurrency retries).
pub async fn concurrent_duplicate_commits_commit_exactly_once<H: Harness>(h: &H) {
    let bus = h.commands();
    let id = Uuid::new_v4();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let bus = Arc::clone(&bus);
        tasks.push(tokio::spawn(async move {
            let metadata = std::collections::HashMap::from([(
                crate::deadline::COMMAND_ID_KEY.to_owned(),
                id.to_string(),
            )]);
            loop {
                match bus
                    .execute("c", CounterCommand::Add(2), metadata.clone())
                    .await
                {
                    Ok(()) => return Executed::Applied,
                    Err(AggregateError::AggregateConflict) => tokio::task::yield_now().await,
                    Err(e) if is_duplicate_command(&e) => return Executed::Duplicate,
                    Err(e) => panic!("unexpected error: {e:?}"),
                }
            }
        }));
    }
    let mut applied = 0;
    for task in tasks {
        if task.await.expect("task") == Executed::Applied {
            applied += 1;
        }
    }
    assert_eq!(applied, 1, "exactly one delivery commits");
    h.settle().await;
    assert_eq!(logged(h, "c").await, 2, "one command, two events");
}
