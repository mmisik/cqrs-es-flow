//! `MemFlowStore` against the shared conformance suite (`cqrs_es_flow::conformance`).
#![allow(missing_docs, unreachable_pub)]

use std::sync::Arc;

use cqrs_es::CqrsFramework;
use cqrs_es_flow::conformance::{Commands, Counter, Harness};
use cqrs_es_flow::{ManualClock, MemEventStore, MemFlowStore};

struct MemHarness {
    store: MemFlowStore,
    clock: ManualClock,
    bus: Arc<CqrsFramework<Counter, MemEventStore<Counter>>>,
}

impl MemHarness {
    fn new() -> Self {
        let clock = ManualClock::default();
        let store = MemFlowStore::with_clock(clock.clone());
        let bus = Arc::new(CqrsFramework::new(
            store.event_store::<Counter>(),
            vec![],
            (),
        ));
        Self { store, clock, bus }
    }
}

impl Harness for MemHarness {
    type Store = MemFlowStore;

    fn store(&self) -> &MemFlowStore {
        &self.store
    }

    fn clock(&self) -> &ManualClock {
        &self.clock
    }

    fn commands(&self) -> Arc<dyn Commands> {
        self.bus.clone()
    }

    async fn settle(&self) {}
}

cqrs_es_flow::conformance_tests! {
    #[tokio::test]
    fn() => MemHarness::new()
}
