use cqrs_es_flow_derive::DomainEvent;

#[derive(DomainEvent)]
union U {
    a: u32,
    b: f32,
}
fn main() {}
