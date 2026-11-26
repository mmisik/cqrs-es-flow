use cqrs_es_flow_derive::DomainEvent;

#[derive(DomainEvent)]
enum E {
    A {
        #[domain_event(version = "2.0")]
        x: u8,
    },
}
fn main() {}
