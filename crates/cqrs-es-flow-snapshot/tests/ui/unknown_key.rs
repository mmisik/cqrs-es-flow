use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(unknown_key = 1)]
struct UnknownKey;

fn main() {}
