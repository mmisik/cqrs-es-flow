use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(every = 10)]
#[snapshot(every = 20)]
struct DuplicateEvery;

fn main() {}
