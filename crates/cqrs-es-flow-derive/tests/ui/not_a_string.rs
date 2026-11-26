use cqrs_es_flow_derive::DomainEvent;

#[derive(DomainEvent)]
#[domain_event(version = 2)]
enum E {
    A,
}
fn main() {}
