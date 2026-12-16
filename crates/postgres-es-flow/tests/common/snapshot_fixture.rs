//! Shared deterministic counter fixture and full-replay oracle for snapshot baseline and
//! adapter verification tests.
#![allow(
    dead_code,
    unreachable_pub,
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used
)]

use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::DomainEvent as DeriveDomainEvent;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};

/// Upstream `postgres-es` 0.5.0 `snapshots` table DDL (three-column primary key).
pub const UPSTREAM_SNAPSHOTS_DDL: &str = "CREATE TABLE snapshots
(
    aggregate_type   text                                 NOT NULL,
    aggregate_id     text                                 NOT NULL,
    last_sequence    bigint CHECK (last_sequence >= 0)    NOT NULL,
    current_snapshot bigint CHECK (current_snapshot >= 0) NOT NULL,
    payload          json                                 NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id, last_sequence)
)";

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeterministicCounter {
    pub total: u64,
    pub applied_events: u64,
    pub last_delta: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, DeriveDomainEvent)]
pub enum CounterDeltaEvent {
    Incremented { delta: u64 },
}

#[derive(Debug, Clone)]
pub enum CounterCommand {
    IncrementMany { deltas: Vec<u64> },
    Reject,
    NoOp,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("counter rejected")]
pub struct CounterError;

impl Aggregate for DeterministicCounter {
    const TYPE: &'static str = "DeterministicCounter";
    type Command = CounterCommand;
    type Event = CounterDeltaEvent;
    type Error = CounterError;
    type Services = ();

    async fn handle(
        &mut self,
        command: Self::Command,
        _services: &Self::Services,
        sink: &EventSink<Self>,
    ) -> Result<(), Self::Error> {
        match command {
            CounterCommand::IncrementMany { deltas } => {
                for delta in deltas {
                    sink.write(CounterDeltaEvent::Incremented { delta }, self)
                        .await;
                }
                Ok(())
            }
            CounterCommand::Reject => Err(CounterError),
            CounterCommand::NoOp => Ok(()),
        }
    }

    fn apply(&mut self, event: Self::Event) {
        let CounterDeltaEvent::Incremented { delta } = event;
        // Intentionally non-idempotent: re-applying an event changes state and reveals
        // double-application bugs immediately.
        self.total += delta;
        self.applied_events += 1;
        self.last_delta = delta;
    }
}

/// Oracle: loads every committed event from `events` in ascending `sequence` order,
/// verifies contiguous `1..=n` numbering, and replays onto `A::default()`.
pub async fn full_replay_oracle<A>(pool: &PgPool, aggregate_id: &str) -> (A, u64)
where
    A: Aggregate,
    A::Event: serde::de::DeserializeOwned,
{
    let rows = sqlx::query(
        "SELECT sequence, payload
           FROM events
          WHERE aggregate_type = $1 AND aggregate_id = $2
          ORDER BY sequence ASC",
    )
    .bind(A::TYPE)
    .bind(aggregate_id)
    .fetch_all(pool)
    .await
    .unwrap();

    let mut state = A::default();
    let mut expected_seq = 0u64;
    for row in rows {
        let seq_i64: i64 = row.get("sequence");
        let seq = u64::try_from(seq_i64).unwrap();
        expected_seq += 1;
        assert_eq!(
            seq,
            expected_seq,
            "oracle observed non-contiguous event sequence for {}/{aggregate_id}",
            A::TYPE
        );
        let payload: serde_json::Value = row.get("payload");
        let event: A::Event = serde_json::from_value(payload).unwrap();
        state.apply(event);
    }
    (state, expected_seq)
}
