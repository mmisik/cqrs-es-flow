//! Reference implementation of the public recovery suite.
#![cfg(feature = "mem")]
use cqrs_es_flow::{
    conformance::messaging::*,
    messaging::{BoxError, recoverable::MemoryCommands},
};
use std::time::Duration;

#[derive(Default)]
struct Fixture(MemoryCommands);
impl CommandFixture for Fixture {
    type Store = MemoryCommands;
    async fn reset(&mut self) -> Result<(), BoxError> {
        self.0 = MemoryCommands::default();
        Ok(())
    }
    fn store(&self) -> &Self::Store {
        &self.0
    }
    async fn advance(&self, by: Duration) -> Result<(), BoxError> {
        self.0.advance(by);
        Ok(())
    }
    async fn conflicts(&self) -> Result<usize, BoxError> {
        Ok(self.0.conflicts())
    }
}
#[tokio::test]
async fn crash_windows() {
    cqrs_es_flow::conformance::messaging::crash_windows(&mut Fixture::default()).await;
}
#[tokio::test]
async fn identity_and_replays() {
    cqrs_es_flow::conformance::messaging::identity_and_replays(&mut Fixture::default()).await;
}
#[tokio::test]
async fn poison_and_redrive() {
    cqrs_es_flow::conformance::messaging::poison_and_redrive(&mut Fixture::default()).await;
}
#[tokio::test]
async fn stale_owner() {
    cqrs_es_flow::conformance::messaging::stale_owner(&mut Fixture::default()).await;
}
