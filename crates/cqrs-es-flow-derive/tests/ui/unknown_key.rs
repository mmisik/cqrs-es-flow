use cqrs_es_flow_derive::DomainEvent;

#[derive(DomainEvent)]
#[domain_event(rename = "X")]
enum E {
    A,
}
fn main() {}
