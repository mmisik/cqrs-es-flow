use cqrs_es_flow_derive::DomainEvent;

#[derive(DomainEvent)]
#[domain_event(version = "1.0", version = "2.0")]
enum E {
    A,
}
fn main() {}
