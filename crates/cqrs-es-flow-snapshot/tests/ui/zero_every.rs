use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(every = 0)]
struct ZeroEvery;

fn main() {}
