use cqrs_es_flow_derive::DomainEvent;

#[derive(DomainEvent)]
#[domain_event(version = "")]
enum E {
    A,
}
fn main() {}
