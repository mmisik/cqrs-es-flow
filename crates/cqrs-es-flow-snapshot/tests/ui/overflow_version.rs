use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(version = 4294967296)]
struct OverflowVersion;

fn main() {}
