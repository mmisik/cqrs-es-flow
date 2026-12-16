use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot]
struct MalformedBareAttr;

fn main() {}
