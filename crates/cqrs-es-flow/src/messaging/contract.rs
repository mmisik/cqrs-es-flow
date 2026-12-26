use super::{Codec, Envelope, Message, Registry};

/// Identity of one [`Message`], available at compile time.
#[derive(Debug, Clone, Copy)]
pub struct Contract {
    kind: &'static str,
    version: u16,
    route: &'static str,
    ty: &'static str,
}

impl Contract {
    /// The contract implemented by a payload type.
    pub const fn of<M: Message>() -> Self {
        Self {
            kind: M::KIND,
            version: M::VERSION,
            route: M::ROUTE,
            ty: M::TYPE,
        }
    }

    const fn same_message(&self, other: &Self) -> bool {
        self.version == other.version && same(self.kind, other.kind)
    }
}

/// A [`Registry`] that also lists its contracts, so `#[outbox]` can reject an unregistered
/// message at compile time. `#[derive(MessageRegistry)]` exposes one as `REGISTRY`.
#[derive(Debug, Clone, Copy)]
pub struct ContractRegistry {
    contracts: &'static [Contract],
    accepts: fn(&Envelope) -> bool,
    codec: Codec,
}

impl ContractRegistry {
    /// Pair a contract list with the check that validates an envelope against it.
    pub const fn new(contracts: &'static [Contract], accepts: fn(&Envelope) -> bool) -> Self {
        Self {
            contracts,
            accepts,
            codec: Codec::JSON,
        }
    }

    /// Replace the outbox wire format. Bind the result to one constant and use it for both
    /// `#[outbox(registry = ..)]` and [`publish_one`](super::publish_one).
    #[must_use]
    pub const fn with_codec(self, codec: Codec) -> Self {
        Self { codec, ..self }
    }

    /// The registered contracts.
    pub const fn contracts(&self) -> &'static [Contract] {
        self.contracts
    }
}

impl Registry for ContractRegistry {
    fn accepts(&self, message: &Envelope) -> bool {
        (self.accepts)(message)
    }

    fn codec(&self) -> Codec {
        self.codec
    }
}

// String equality is not const on the MSRV. Keep these checks in the core so macro
// expansion stays linear even for registries with many contracts.
const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// Each contract may be dispatched to one place only.
#[doc(hidden)]
pub const fn assert_unique_contracts(contracts: &[Contract]) {
    let mut i = 0;
    while i < contracts.len() {
        let mut j = 0;
        while j < i {
            assert!(
                !contracts[i].same_message(&contracts[j]),
                "duplicate message kind and version"
            );
            j += 1;
        }
        i += 1;
    }
}

/// Several events may publish the same type, but not two types under one contract.
#[doc(hidden)]
pub const fn assert_unambiguous_outputs(outputs: &[Contract]) {
    let mut i = 0;
    while i < outputs.len() {
        let mut j = 0;
        while j < i {
            let (a, b) = (&outputs[i], &outputs[j]);
            assert!(
                !a.same_message(b) || (!a.ty.is_empty() && same(a.ty, b.ty)),
                "different message types share a kind and version"
            );
            j += 1;
        }
        i += 1;
    }
}

/// The relay rejects what its registry does not list, so staging it could never succeed.
#[doc(hidden)]
pub const fn assert_registered(registry: &[Contract], output: Contract) {
    let mut i = 0;
    while i < registry.len() {
        let entry = &registry[i];
        if entry.same_message(&output)
            && same(entry.route, output.route)
            && (entry.ty.is_empty() || output.ty.is_empty() || same(entry.ty, output.ty))
        {
            return;
        }
        i += 1;
    }
    panic!("published message is missing from `registry`");
}

/// A second mapping for the same event would never run.
#[doc(hidden)]
pub const fn assert_unique_events(events: &[&str]) {
    let mut i = 0;
    while i < events.len() {
        let mut j = 0;
        while j < i {
            assert!(
                !same(events[i], events[j]),
                "duplicate private event mapping"
            );
            j += 1;
        }
        i += 1;
    }
}
