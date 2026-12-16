use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(every = 18446744073709551616)]
struct OverflowEvery;

fn main() {}
