use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(version = 0)]
struct ZeroVersion;

fn main() {}
