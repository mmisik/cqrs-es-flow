use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
struct FieldAttr {
    #[snapshot(every = 1)]
    x: u32,
}

fn main() {}
