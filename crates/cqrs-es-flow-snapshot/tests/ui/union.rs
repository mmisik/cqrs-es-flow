use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
union NotAUnion {
    a: u32,
    b: f32,
}

fn main() {}
