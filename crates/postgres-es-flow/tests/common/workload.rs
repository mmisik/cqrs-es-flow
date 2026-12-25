//! Design 0004, 6.1. Both stores consume the same serial command trace on fresh databases.
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::common::snapshot_fixture::{
    CounterCommand, CounterDeltaEvent, DeterministicCounter, full_replay_oracle,
};
use crate::common::{eventually, insert_event};
use cqrs_es::{Aggregate, AggregateContext, AggregateError, CqrsFramework, EventStore};
use cqrs_es_flow::deadline::COMMAND_ID_KEY;
use cqrs_es_flow::log::{Filter, LogEvent};
use cqrs_es_flow::{EventHandler, EventHandlerError, Executed, FlowTx, Worker, execute_command};
use postgres_es_flow::{PgFlowStore, PgTx};
use sqlx::PgPool;

const SEED: u64 = 0x5eed;
const STREAMS: usize = 8;
const COMMANDS: usize = 400;

#[derive(Clone, Copy, Debug)]
pub(super) enum Traffic {
    Uniform,
    Skewed,
}

struct Totals;

impl EventHandler for Totals {
    const NAME: &'static str = "totals";

    fn filter(&self) -> Filter {
        Filter::all()
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let CounterDeltaEvent::Incremented { delta } =
            serde_json::from_value(event.payload.clone()).map_err(EventHandlerError::other)?;
        // A duplicate or out-of-order delivery cannot advance the projection.
        let result = sqlx::query(
            "INSERT INTO totals (id, seq, total) VALUES ($1, $2, $3)
             ON CONFLICT (id) DO UPDATE SET seq = excluded.seq, total = totals.total + excluded.total
             WHERE totals.seq + 1 = excluded.seq",
        )
        .bind(&event.aggregate_id)
        .bind(i64::try_from(event.sequence).unwrap())
        .bind(i64::try_from(delta).unwrap())
        .execute(tx.backend::<PgTx>().unwrap().sqlx())
        .await
        .map_err(EventHandlerError::other)?;
        assert_eq!(result.rows_affected(), 1);
        Ok(())
    }
}

pub(super) type Streams = BTreeMap<String, Vec<(String, CounterDeltaEvent)>>;

pub(super) async fn run<S: EventStore<DeterministicCounter>>(
    pool: &PgPool,
    traffic: Traffic,
    store: impl Fn() -> S,
) -> Streams {
    let cqrs = CqrsFramework::new(store(), vec![], ());
    let expected = submit(&cqrs, traffic).await;
    let count = i64::try_from(expected.values().map(Vec::len).sum::<usize>()).unwrap();
    if matches!(traffic, Traffic::Skewed) {
        assert_eq!(expected["0"].len() * 2, count as usize);
    }
    check_capture(pool, count).await;
    project(pool, count).await;
    verify(pool, traffic, store(), &expected).await;
    expected
}

async fn submit<S: EventStore<DeterministicCounter>>(
    cqrs: &CqrsFramework<DeterministicCounter, S>,
    traffic: Traffic,
) -> Streams {
    let mut expected = Streams::new();
    let mut rng = fastrand::Rng::with_seed(SEED);
    // Keep payloads identical across traffic modes. Equal batch sizes within a pair
    // give stream zero exactly half of both commands and events under skew.
    let mut routing = fastrand::Rng::with_seed(SEED + 1);
    for pair in 0..COMMANDS / 2 {
        let size = rng.usize(1..=4);
        for side in 0..2 {
            let index = 2 * pair + side;
            let stream = match traffic {
                Traffic::Uniform => routing.usize(0..STREAMS),
                Traffic::Skewed if side == 0 => 0,
                Traffic::Skewed => routing.usize(1..STREAMS),
            };
            let id = stream.to_string();
            let deltas: Vec<_> = (0..size).map(|_| rng.u64(1..=100)).collect();
            let command = CounterCommand::IncrementMany {
                deltas: deltas.clone(),
            };
            let metadata = HashMap::from([(COMMAND_ID_KEY.into(), index.to_string())]);
            assert_eq!(
                execute_command(cqrs, &id, command.clone(), metadata.clone())
                    .await
                    .unwrap(),
                Executed::Applied
            );
            expected.entry(id.clone()).or_default().extend(
                deltas
                    .into_iter()
                    .map(|delta| (index.to_string(), CounterDeltaEvent::Incremented { delta })),
            );
            if index % 10 == 0 {
                assert_eq!(
                    execute_command(cqrs, &id, command, metadata).await.unwrap(),
                    Executed::Duplicate
                );
            }
            if index % 20 == 0 {
                let rejected = HashMap::from([(COMMAND_ID_KEY.into(), format!("reject-{index}"))]);
                assert!(matches!(
                    execute_command(cqrs, &id, CounterCommand::Reject, rejected).await,
                    Err(AggregateError::UserError(_))
                ));
            }
        }
    }

    expected
}

async fn check_capture(pool: &PgPool, count: i64) {
    // Fail after the trigger has captured the first row of a transaction.
    let mut tx = pool.begin().await.unwrap();
    insert_event(&mut tx, DeterministicCounter::TYPE, "failed", 1)
        .await
        .unwrap();
    let error = insert_event(&mut tx, DeterministicCounter::TYPE, "failed", 1)
        .await
        .unwrap_err();
    assert!(crate::common::is_conflict(&error));
    tx.rollback().await.unwrap();

    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events), (SELECT count(*) FROM flow_log),
                (SELECT count(*) FROM flow_commands)",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(counts, (count, count, COMMANDS as i64));
    let matched: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events e JOIN flow_log l USING (aggregate_type, aggregate_id, sequence)
         WHERE l.payload = e.payload::jsonb AND l.metadata = e.metadata::jsonb",
    ).fetch_one(pool).await.unwrap();
    assert_eq!(matched, count);
}

pub(super) async fn project(pool: &PgPool, count: i64) {
    sqlx::query("CREATE TABLE totals (id text PRIMARY KEY, seq bigint, total bigint)")
        .execute(pool)
        .await
        .unwrap();
    let worker = Worker::builder(PgFlowStore::new(pool.clone()))
        .event_handler(Totals)
        .build()
        .unwrap();
    eventually("counter projection", Duration::from_secs(30), || async {
        worker.run_once().await.unwrap();
        sqlx::query_scalar::<_, i64>("SELECT coalesce(sum(seq), 0)::bigint FROM totals")
            .fetch_one(pool)
            .await
            .unwrap()
            == count
    })
    .await;
}

pub(super) async fn verify<S: EventStore<DeterministicCounter>>(
    pool: &PgPool,
    traffic: Traffic,
    reader: S,
    expected: &Streams,
) {
    for (id, deltas) in expected {
        let (state, sequence) = full_replay_oracle::<DeterministicCounter>(pool, id).await;
        let rows: Vec<(String, sqlx::types::Json<CounterDeltaEvent>)> = sqlx::query_as(
            "SELECT metadata->>'flow.command_id', payload FROM events
             WHERE aggregate_id = $1 ORDER BY sequence",
        )
        .bind(id)
        .fetch_all(pool)
        .await
        .unwrap();
        let actual: Vec<_> = rows
            .into_iter()
            .map(|(key, event)| (key, event.0))
            .collect();
        assert_eq!(&actual, deltas, "stream {id}");
        let total: u64 = deltas
            .iter()
            .map(|(_, CounterDeltaEvent::Incremented { delta })| delta)
            .sum();
        assert_eq!(state.total, total);
        assert_eq!(*reader.load_aggregate(id).await.unwrap().aggregate(), state);
        let projected: (i64, i64) = sqlx::query_as("SELECT seq, total FROM totals WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(projected, (sequence as i64, state.total as i64));
        println!(
            "{traffic:?} seed={SEED} stream={id} events={sequence} total={}",
            state.total
        );
    }
}
