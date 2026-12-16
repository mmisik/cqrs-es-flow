//! Compile-pass fixtures for `#[derive(Snapshot)]`: defaults, overrides, generics,
//! where clauses, merged attributes, crate overrides, and non-snapshot aggregates.
#![allow(missing_docs, dead_code, unreachable_pub)]

use std::num::{NonZeroU32, NonZeroU64};

use cqrs_es::Aggregate;
use cqrs_es::CqrsFramework;
use cqrs_es::event_sink::EventSink;
use cqrs_es::mem_store::MemStore;
use cqrs_es_flow_snapshot::Snapshot;
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize, Snapshot)]
struct DefaultPolicy {
    count: u64,
}

#[derive(Default, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 100, version = 2)]
struct ExplicitPolicy {
    count: u64,
}

#[derive(Default, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 50)]
struct OnlyEvery {
    count: u64,
}

#[derive(Default, Serialize, Deserialize, Snapshot)]
#[snapshot(version = 7)]
struct OnlyVersion {
    count: u64,
}

#[derive(Default, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 25)]
#[snapshot(version = 3)]
struct MergedAttrs {
    count: u64,
}

#[derive(Serialize, Deserialize, Snapshot)]
#[snapshot(every = 10, version = 4)]
enum EnumAggregate {
    Empty,
    Active { balance: i64 },
}

#[derive(Default, Serialize, Deserialize, Snapshot)]
#[snapshot(every = 16, version = 2)]
struct GenericAggregate<T, const N: usize>
where
    T: Clone + Default + Send + Sync,
{
    value: T,
    #[serde(skip)]
    marker: std::marker::PhantomData<[u8; N]>,
}

mod reexport {
    pub use cqrs_es_flow_snapshot::Snapshot;
}

#[derive(Default, Serialize, Deserialize, Snapshot)]
#[snapshot(crate = reexport, every = 5, version = 9)]
struct CrateOverride {
    x: u8,
}

/// Consumer aggregate that does NOT opt into `Snapshot`; continues to work on event-only stores.
#[derive(Default, Serialize, Deserialize)]
struct EventOnlyAggregate {
    n: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct EventOnlyEvent;

impl cqrs_es::DomainEvent for EventOnlyEvent {
    fn event_type(&self) -> String {
        "EventOnlyEvent".to_owned()
    }
    fn event_version(&self) -> String {
        "1.0".to_owned()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("err")]
struct EventOnlyErr;

impl Aggregate for EventOnlyAggregate {
    const TYPE: &'static str = "EventOnlyAggregate";
    type Command = ();
    type Event = EventOnlyEvent;
    type Error = EventOnlyErr;
    type Services = ();

    async fn handle(&mut self, _: (), _: &(), sink: &EventSink<Self>) -> Result<(), EventOnlyErr> {
        sink.write(EventOnlyEvent, self).await;
        Ok(())
    }

    fn apply(&mut self, _: EventOnlyEvent) {
        self.n += 1;
    }
}

#[test]
fn derive_produces_validated_positive_constants() {
    assert_eq!(DefaultPolicy::EVERY, NonZeroU64::new(1).unwrap());
    assert_eq!(DefaultPolicy::VERSION, NonZeroU32::new(1).unwrap());

    assert_eq!(ExplicitPolicy::EVERY, NonZeroU64::new(100).unwrap());
    assert_eq!(ExplicitPolicy::VERSION, NonZeroU32::new(2).unwrap());

    assert_eq!(OnlyEvery::EVERY, NonZeroU64::new(50).unwrap());
    assert_eq!(OnlyEvery::VERSION, NonZeroU32::new(1).unwrap());

    assert_eq!(OnlyVersion::EVERY, NonZeroU64::new(1).unwrap());
    assert_eq!(OnlyVersion::VERSION, NonZeroU32::new(7).unwrap());

    assert_eq!(MergedAttrs::EVERY, NonZeroU64::new(25).unwrap());
    assert_eq!(MergedAttrs::VERSION, NonZeroU32::new(3).unwrap());

    assert_eq!(EnumAggregate::EVERY, NonZeroU64::new(10).unwrap());
    assert_eq!(EnumAggregate::VERSION, NonZeroU32::new(4).unwrap());

    assert_eq!(
        GenericAggregate::<String, 4>::EVERY,
        NonZeroU64::new(16).unwrap()
    );
    assert_eq!(
        GenericAggregate::<String, 4>::VERSION,
        NonZeroU32::new(2).unwrap()
    );

    assert_eq!(CrateOverride::EVERY, NonZeroU64::new(5).unwrap());
    assert_eq!(CrateOverride::VERSION, NonZeroU32::new(9).unwrap());
}

#[tokio::test]
async fn event_only_aggregate_still_works_without_snapshot_derive() {
    let cqrs = CqrsFramework::new(MemStore::<EventOnlyAggregate>::default(), vec![], ());
    cqrs.execute("eo-1", ()).await.unwrap();
}
