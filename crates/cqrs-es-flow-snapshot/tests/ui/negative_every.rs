use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(every = -5)]
struct NegativeEvery;

fn main() {}
