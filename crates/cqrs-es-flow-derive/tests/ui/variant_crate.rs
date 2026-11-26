use cqrs_es_flow_derive::DomainEvent;

#[derive(DomainEvent)]
enum E {
    #[domain_event(crate = ::cqrs_es)]
    A,
}
fn main() {}
