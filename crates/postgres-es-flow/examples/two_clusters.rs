//! Run from the repository root with `python -B tests/topology/shards.py 16 --example`.
//! Only use disposable, empty databases named flow for the setup phase.
#![allow(clippy::print_stdout)]

use std::{collections::BTreeMap, env, sync::Arc, time::Duration};

use cqrs_es::{Aggregate, event_sink::EventSink};
use cqrs_es_flow::{DomainEvent, Executed, FlowError, Handle, LogEvent};
use postgres_es::postgres_cqrs;
use postgres_es_flow::shards::{
    COMBINED_DDL, Combined, CombinedRow, CombinedView, Owner, Ownership, Placement, Shard, Target,
};
use postgres_es_flow::{CaptureOptions, PgFlowStore, install_capture, migrate};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[derive(Default, Debug, Serialize, Deserialize)]
struct Counter(u64);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum Event {
    Incremented,
}

impl Aggregate for Counter {
    const TYPE: &'static str = "Counter";
    type Command = ();
    type Event = Event;
    type Error = std::convert::Infallible;
    type Services = ();

    async fn handle(&mut self, (): (), _: &(), sink: &EventSink<Self>) -> Result<(), Self::Error> {
        sink.write(Event::Incremented, self).await;
        Ok(())
    }

    fn apply(&mut self, _: Event) {
        self.0 += 1;
    }
}

// Each counter gets its own destination row. Neither source can overwrite the other.
struct Counts;

impl CombinedView for Counts {
    const NAME: &'static str = "counts";

    fn apply(previous: Option<Value>, event: &LogEvent) -> Result<Option<Value>, FlowError> {
        if event.aggregate_type != Counter::TYPE {
            return Ok(previous);
        }
        let count = match previous {
            None => 0,
            Some(value) => value
                .as_u64()
                .ok_or_else(|| FlowError::Invalid("invalid count".into()))?,
        };
        Ok(Some(Value::from(count + 1)))
    }
}

fn shard(name: &str) -> Result<Shard> {
    Ok(Shard {
        name: name.into(),
        database: "flow".into(),
        system: env::var(format!("FLOW_SYSTEM_{name}"))?.parse()?,
    })
}

async fn provision(map: &Ownership, name: &str, store: &PgFlowStore) -> Result<()> {
    let pool = store.pool();
    migrate(pool).await?;
    sqlx::query(
        "CREATE TABLE events (
        aggregate_type text NOT NULL, aggregate_id text NOT NULL,
        sequence bigint NOT NULL CHECK (sequence >= 0),
        event_type text NOT NULL, event_version text NOT NULL,
        payload json NOT NULL, metadata json NOT NULL,
        PRIMARY KEY (aggregate_type, aggregate_id, sequence))",
    )
    .execute(pool)
    .await?;
    install_capture(pool, "events", CaptureOptions::default()).await?;
    map.provision(name, pool).await?;
    if name == "B" {
        sqlx::raw_sql(COMBINED_DDL).execute(pool).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let expected = match env::args().nth(1).as_deref() {
        Some("setup") => Executed::Applied,
        Some("retry") => Executed::Duplicate,
        _ => return Err("choose setup or retry".into()),
    };
    let placements = [("north", "A"), ("south", "B")].map(|(group, shard)| Placement {
        owner: Owner::Group(group.into()),
        shard: shard.into(),
        generation: 7,
    });
    let map = Ownership::new(4, vec![shard("A")?, shard("B")?], placements.into())?;
    let mut stores = BTreeMap::new();
    for name in ["A", "B"] {
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(3))
            .connect(&env::var(format!("FLOW_URL_{name}"))?)
            .await?;
        stores.insert(name.to_owned(), PgFlowStore::new(pool));
    }
    if expected == Executed::Applied {
        for (name, store) in &stores {
            provision(&map, name, store).await?;
        }
    }

    let destination = stores["B"].pool().clone();
    let router = map
        .connect_bounded(stores, 16, |store| {
            Handle::<Counter>::new(Arc::new(postgres_cqrs(store.pool().clone(), vec![], ())))
        })
        .await?;
    let view = Combined::<_, Counts>::open(&router, destination).await?;
    let north = router.group(4, "north", 7, "42")?;
    let south = router.group(4, "south", 7, "42")?;
    // The command ledger is scoped by stream. Reuse this key only for this demo increment.
    let key = Uuid::from_u128(42);
    let a = north.send(Clone::clone, (), key).await?;
    let b = south.send(Clone::clone, (), key).await?;
    assert_eq!(a.local().executed, expected);
    assert_eq!(b.local().executed, expected);

    // One batch suffices for this finite input. A service schedules each input independently.
    for source in ["A", "B"] {
        view.import(source, 100).await?;
    }
    let targets = [Target::all([Target::Sent(&a), Target::Sent(&b)])];
    let keys = [
        CombinedRow::of::<Counts>("A", Counter::TYPE, &north.id),
        CombinedRow::of::<Counts>("B", Counter::TYPE, &south.id),
    ];
    let counts = view
        .ask(&targets, &keys, Duration::from_secs(3), |rows| rows)
        .await?;
    for ((source, id), count) in [("A", north.id), ("B", south.id)].into_iter().zip(counts) {
        assert_eq!(count, Some(Value::from(1)));
        println!("{source} {id} {expected:?} count=1");
    }
    Ok(())
}
