# cqrs-es-flow-derive

`#[derive(DomainEvent)]` for [cqrs-es](https://crates.io/crates/cqrs-es). It has no dependency on
cqrs-es-flow, and works for any cqrs-es user. With cqrs-es-flow, use it through
`cqrs_es_flow::DomainEvent` (the `macros` feature, on by default).

```rust
use cqrs_es::DomainEvent as _; // the trait, for calling `event_type()`
use cqrs_es_flow_derive::DomainEvent; // the derive: a different namespace, so both can be imported
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = "1.0")]
pub enum OrderEvent {
    Placed { customer: String, total_cents: u64 },
    #[domain_event(version = "2.0")]
    StockReserved,
    Paid(u64),
}

assert_eq!(OrderEvent::Paid(5).event_type(), "Paid");
assert_eq!(OrderEvent::StockReserved.event_version(), "2.0");
```

The `version` may also be a path to a `&'static str` constant, so every event of a crate can
point at one canonical version:

```rust
mod schema_version {
    pub const CANONICAL_EVENT_VERSION: &str = "1.0";
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = schema_version::CANONICAL_EVENT_VERSION)]
pub enum CartEvent {
    Cleared,
}
```

## What it generates

An `impl ::cqrs_es::DomainEvent` (marked `#[automatically_derived]`):

* `event_type()` is the variant's identifier, exactly (`r#type` gives `"type"`). On a struct it is
  the struct's identifier.
* `event_version()` is the variant's `version`, else the type's `version`, else `"1.0"`.
* Generics are carried over as written. The derive adds no bounds: put the ones `DomainEvent`
  needs (`Serialize`, `DeserializeOwned`, `Clone`, `PartialEq`, `Debug`, `Send`, `Sync`) on the
  type yourself.
* An enum with no variants compiles (it has no values).
* Unions are an error.

The generated code names only `::cqrs_es`, so your crate needs `cqrs-es` as a dependency and
nothing else.

## Attributes

Helper attribute `#[domain_event(..)]`:

| Where | Key | |
|---|---|---|
| type | `version = ..` | Default version of every variant: a non-empty string literal or a path to a `&'static str` constant. |
| type | `crate = <path>` | Replaces `::cqrs_es`, for a crate that re-exports it (`crate = ::my_crate::cqrs_es`). |
| variant | `version = ..` | Version of this variant; the same two forms as on the type. |

Several attributes on one item are merged; a key given twice is an error, as is an unknown key,
an empty `version`, a `crate` on a variant, or any `#[domain_event]` on a field. The content of a
version is not checked: cqrs-es upcasters decide what it means. A path version is emitted
verbatim into the generated `let version: &'static str = ..;`, so it resolves in the enum's
module; literals and paths mix freely, and variants that share one version collapse to a single
`let`.

## No renaming

There is deliberately no `rename`. cqrs-es-flow selects events by name
(`#[event_handler(events = ..)]`, `#[awaits]`, `#[wakes_on]`, `Filter`), and relies on
`event_type()` being the variant's name. A rename would break those filters silently.

## `#[derive(Snapshot)]`

Opt-in aggregate snapshot policy for [`cqrs-es-flow-snapshot`](https://crates.io/crates/cqrs-es-flow-snapshot):

```rust,ignore
use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(every = 100, version = 1)]
pub struct Discount {
    pub code: String,
    pub uses: u64,
}
```

Both `every` (snapshot interval in events, `1..=u64::MAX`) and `version` (state schema version,
`1..=u32::MAX`) default to `1`. Attributes may be split across multiple `#[snapshot(..)]` lines;
zero values, overflows, duplicate keys, field/variant attributes, unions, and unknown keys
(including `max_age`) are rejected at compile time. Generics and `where` clauses are preserved.
Use `crate = <path>` to point at a re-export of `cqrs_es_flow_snapshot`.

## License

Licensed under either of Apache License, Version 2.0 or
MIT license at your option.
