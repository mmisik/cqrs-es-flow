use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(max_age = 60)]
struct UnknownMaxAge;

fn main() {}
