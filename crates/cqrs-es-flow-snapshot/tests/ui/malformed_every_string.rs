use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(every = "100")]
struct MalformedEveryString;

fn main() {}
