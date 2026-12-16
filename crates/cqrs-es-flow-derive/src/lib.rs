//! `#[derive(DomainEvent)]` for [cqrs-es](https://crates.io/crates/cqrs-es).
//!
//! The derive implements `cqrs_es::DomainEvent`. `event_type()` is the variant's identifier
//! (the struct's identifier on a struct) and `event_version()` is the `version` from
//! `#[domain_event(version = ..)]` — a string literal or a path to a `&'static str` constant —
//! on the variant, else on the type, else `"1.0"`.
//!
//! cqrs-es-flow's name-based filters rely on `event_type() == variant name`, so the derive never
//! renames. This crate has no dependency on cqrs-es-flow; the generated code only names
//! `::cqrs_es` (or the path given with `crate = ..`).
//!
//! ```
//! use cqrs_es::DomainEvent as _;
//! use cqrs_es_flow_derive::DomainEvent;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
//! #[domain_event(version = "1.0")]
//! enum OrderEvent {
//!     Placed { total_cents: u64 },
//!     #[domain_event(version = "2.0")]
//!     Shipped,
//! }
//!
//! assert_eq!(OrderEvent::Shipped.event_type(), "Shipped");
//! assert_eq!(OrderEvent::Shipped.event_version(), "2.0");
//! assert_eq!(OrderEvent::Placed { total_cents: 1 }.event_version(), "1.0");
//! ```
//!
//! The `version` may also be a path to a `&'static str` constant, emitted verbatim, so every
//! event of a crate can point at one canonical version:
//!
//! ```
//! use cqrs_es::DomainEvent as _;
//! use cqrs_es_flow_derive::DomainEvent;
//! use serde::{Deserialize, Serialize};
//!
//! mod schema_version {
//!     pub const CANONICAL_EVENT_VERSION: &str = "1.0";
//! }
//!
//! #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
//! #[domain_event(version = schema_version::CANONICAL_EVENT_VERSION)]
//! enum CartEvent {
//!     Cleared,
//! }
//!
//! assert_eq!(CartEvent::Cleared.event_version(), "1.0");
//! ```

mod snapshot;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{ToTokens, quote};
use syn::spanned::Spanned;
use syn::{
    Data, DeriveInput, Expr, ExprLit, Fields, Ident, Lit, LitStr, Path, Result, parse_macro_input,
};

const ATTR: &str = "domain_event";

/// Implements `cqrs_es::DomainEvent` for an enum or a struct.
///
/// `event_type()` returns the variant's identifier (the struct's identifier on a struct), exactly.
/// `event_version()` returns the variant's `version`, else the type's, else `"1.0"`.
///
/// Attributes (`#[domain_event(..)]`):
///
/// * on the type: `version = ..` (a non-empty string literal or a path to a `&'static str`
///   constant) and `crate = <path>` (the path that replaces `::cqrs_es`, for crates that
///   re-export it);
/// * on a variant: `version = ..` (the same two forms).
///
/// A path version is emitted verbatim into the generated
/// `let version: &'static str = ..;`, so it resolves in the enum's module. Several attributes
/// on one item are merged; a key given twice is an error.
#[proc_macro_derive(DomainEvent, attributes(domain_event))]
pub fn derive_domain_event(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `cqrs_es_flow_snapshot::Snapshot` for a struct or an enum.
///
/// Attributes (`#[snapshot(..)]`):
///
/// * `every = <positive integer>` (defaults to `1`): number of committed events between snapshot
///   replacements (`1..=u64::MAX`).
/// * `version = <positive integer>` (defaults to `1`): serialized aggregate state schema version
///   (`1..=u32::MAX`), independent of domain event versions.
/// * `crate = <path>`: replaces `::cqrs_es_flow_snapshot` for crates that re-export it.
///
/// Several `#[snapshot(..)]` attributes on one item are merged; duplicate keys, zero values,
/// overflows, and unknown keys (including `max_age`) are compile errors.
#[proc_macro_derive(Snapshot, attributes(snapshot))]
pub fn derive_snapshot(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    snapshot::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[derive(Default)]
struct Attrs {
    version: Option<Version>,
    crate_path: Option<Path>,
}

/// The `version` value: a string literal, or a path to a `&'static str` constant.
#[derive(Clone)]
enum Version {
    Literal(String),
    Path(Path),
}

impl Version {
    /// Parses the attribute's value expression. Anything but a string literal and a path is
    /// rejected here, so a wrong `version` fails at the attribute instead of inside the
    /// generated `let version: &'static str = ..;`.
    fn parse(expr: Expr) -> Result<Self> {
        match expr {
            Expr::Lit(ExprLit {
                lit: Lit::Str(lit), ..
            }) => {
                if lit.value().trim().is_empty() {
                    return Err(syn::Error::new(lit.span(), "`version` must not be empty"));
                }
                Ok(Version::Literal(lit.value()))
            }
            Expr::Path(path) => Ok(Version::Path(path.path)),
            other => Err(syn::Error::new(
                other.span(),
                "expected a string literal or a path to a `&'static str` constant",
            )),
        }
    }

    /// The tokens the generated `let version: &'static str = ..;` binds.
    fn tokens(&self) -> TokenStream2 {
        match self {
            Version::Literal(literal) => quote!(#literal),
            Version::Path(path) => quote!(#path),
        }
    }
}

impl PartialEq for Version {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Version::Literal(left), Version::Literal(right)) => left == right,
            (Version::Path(left), Version::Path(right)) => {
                left.to_token_stream().to_string() == right.to_token_stream().to_string()
            }
            _ => false,
        }
    }
}

/// Where an attribute sits, which decides the keys it may carry.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Site {
    Type,
    Variant,
}

fn parse_attrs(attrs: &[syn::Attribute], site: Site) -> Result<Attrs> {
    let mut out = Attrs::default();
    for attr in attrs.iter().filter(|a| a.path().is_ident(ATTR)) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("version") {
                let value = meta.value()?;
                let expr: Expr = value.parse()?;
                let version = Version::parse(expr)?;
                if out.version.is_some() {
                    return Err(meta.error("duplicate `version`"));
                }
                out.version = Some(version);
                Ok(())
            } else if meta.path.is_ident("crate") {
                if site != Site::Type {
                    return Err(meta.error("`crate` is only allowed on the type"));
                }
                if out.crate_path.is_some() {
                    return Err(meta.error("duplicate `crate`"));
                }
                out.crate_path = Some(meta.value()?.parse()?);
                Ok(())
            } else {
                let key = meta
                    .path
                    .get_ident()
                    .map_or_else(|| "<path>".to_owned(), ToString::to_string);
                Err(meta.error(format!(
                    "unknown key `{key}`; expected `version` or `crate`"
                )))
            }
        })?;
    }
    Ok(out)
}

fn reject_field_attrs(fields: &Fields) -> Result<()> {
    for field in fields {
        if let Some(attr) = field.attrs.iter().find(|a| a.path().is_ident(ATTR)) {
            return Err(syn::Error::new(
                attr.span(),
                "`#[domain_event]` is not allowed on fields",
            ));
        }
    }
    Ok(())
}

fn expand(input: &DeriveInput) -> Result<TokenStream2> {
    let container = parse_attrs(&input.attrs, Site::Type)?;
    let default_version = container
        .version
        .unwrap_or_else(|| Version::Literal("1.0".to_owned()));
    let cqrs_es: TokenStream2 = match &container.crate_path {
        Some(path) => quote!(#path),
        None => quote!(::cqrs_es),
    };
    let name = &input.ident;

    let (type_body, version_body) = match &input.data {
        Data::Union(_) => {
            return Err(syn::Error::new(
                input.ident.span(),
                "`#[derive(DomainEvent)]` supports enums and structs",
            ));
        }
        Data::Struct(data) => {
            reject_field_attrs(&data.fields)?;
            let ty = unraw(name);
            (quote!(#ty), default_version.tokens())
        }
        Data::Enum(data) if data.variants.is_empty() => {
            (quote!(match *self {}), quote!(match *self {}))
        }
        Data::Enum(data) => {
            let mut type_arms = Vec::new();
            let mut version_arms = Vec::new();
            let mut versions = Vec::new();
            for variant in &data.variants {
                reject_field_attrs(&variant.fields)?;
                let attrs = parse_attrs(&variant.attrs, Site::Variant)?;
                let ident = &variant.ident;
                let pattern = match &variant.fields {
                    Fields::Unit => quote!(Self::#ident),
                    Fields::Unnamed(_) => quote!(Self::#ident(..)),
                    Fields::Named(_) => quote!(Self::#ident { .. }),
                };
                let ty = unraw(ident);
                let version = attrs.version.unwrap_or_else(|| default_version.clone());
                let version_tokens = version.tokens();
                type_arms.push(quote!(#pattern => #ty));
                version_arms.push(quote!(#pattern => #version_tokens));
                versions.push(version);
            }
            let version_body = if versions.iter().all(|v| *v == versions[0]) {
                versions[0].tokens()
            } else {
                quote!(match self { #(#version_arms,)* })
            };
            (quote!(match self { #(#type_arms,)* }), version_body)
        }
    };

    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics #cqrs_es::DomainEvent for #name #ty_generics #where_clause {
            fn event_type(&self) -> ::std::string::String {
                let name: &'static str = #type_body;
                ::std::string::ToString::to_string(name)
            }

            fn event_version(&self) -> ::std::string::String {
                let version: &'static str = #version_body;
                ::std::string::ToString::to_string(version)
            }
        }
    })
}

/// The identifier as a string literal, without a raw-identifier prefix.
fn unraw(ident: &Ident) -> LitStr {
    let s = syn::ext::IdentExt::unraw(ident).to_string();
    LitStr::new(&s, ident.span())
}
