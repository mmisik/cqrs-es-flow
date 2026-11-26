//! `#[derive(DomainEvent)]` for [cqrs-es](https://crates.io/crates/cqrs-es).
//!
//! The derive implements `cqrs_es::DomainEvent`. `event_type()` is the variant's identifier
//! (the struct's identifier on a struct) and `event_version()` is the `version` from
//! `#[domain_event(version = "..")]` on the variant, else on the type, else `"1.0"`.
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

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::spanned::Spanned;
use syn::{Data, DeriveInput, Fields, Ident, LitStr, Path, Result, parse_macro_input};

const ATTR: &str = "domain_event";

/// Implements `cqrs_es::DomainEvent` for an enum or a struct.
///
/// `event_type()` returns the variant's identifier (the struct's identifier on a struct), exactly.
/// `event_version()` returns the variant's `version`, else the type's, else `"1.0"`.
///
/// Attributes (`#[domain_event(..)]`):
///
/// * on the type: `version = "<non-empty string>"` and `crate = <path>` (the path that replaces
///   `::cqrs_es`, for crates that re-export it);
/// * on a variant: `version = "<non-empty string>"`.
///
/// Several attributes on one item are merged; a key given twice is an error.
#[proc_macro_derive(DomainEvent, attributes(domain_event))]
pub fn derive_domain_event(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[derive(Default)]
struct Attrs {
    version: Option<String>,
    crate_path: Option<Path>,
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
                let lit: syn::Lit = value.parse()?;
                let syn::Lit::Str(lit) = lit else {
                    return Err(syn::Error::new(lit.span(), "expected a string literal"));
                };
                if out.version.is_some() {
                    return Err(meta.error("duplicate `version`"));
                }
                if lit.value().trim().is_empty() {
                    return Err(syn::Error::new(lit.span(), "`version` must not be empty"));
                }
                out.version = Some(lit.value());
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
    let default_version = container.version.as_deref().unwrap_or("1.0").to_owned();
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
            (quote!(#ty), quote!(#default_version))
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
                type_arms.push(quote!(#pattern => #ty));
                version_arms.push(quote!(#pattern => #version));
                versions.push(version);
            }
            let version_body = if versions.iter().all(|v| *v == versions[0]) {
                let v = &versions[0];
                quote!(#v)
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
