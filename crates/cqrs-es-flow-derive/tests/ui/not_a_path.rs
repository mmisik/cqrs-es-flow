use cqrs_es_flow_derive::DomainEvent;

#[derive(DomainEvent)]
#[domain_event(version = twice())]
enum E {
    A,
}
fn main() {}
