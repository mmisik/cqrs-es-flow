//! Public contracts and typed integration handlers.
mod handlers;
pub(crate) use handlers::{inbox, outbox};

use proc_macro2::TokenStream;
use quote::quote;
use syn::{
    Data, DeriveInput, Error, Fields, LitInt, LitStr, Path, meta::ParseNestedMeta, parse::Parse,
};

fn arg<T: Parse>(meta: ParseNestedMeta<'_>, slot: &mut Option<T>) -> syn::Result<()> {
    if slot.is_some() {
        return Err(meta.error("duplicate argument"));
    }
    *slot = Some(meta.value()?.parse()?);
    Ok(())
}

fn required(value: Option<LitStr>, name: &str) -> syn::Result<LitStr> {
    let text = value
        .ok_or_else(|| Error::new(proc_macro2::Span::call_site(), format!("missing `{name}`")))?;
    if text.value().trim().is_empty() || text.value().contains('\0') {
        return Err(Error::new_spanned(text, format!("invalid `{name}`")));
    }
    Ok(text)
}

pub(crate) fn message(input: DeriveInput) -> syn::Result<TokenStream> {
    let mut kind = None;
    let mut route = None;
    let mut version: Option<LitInt> = None;
    let mut validate: Option<Path> = None;
    for attr in input.attrs.iter().filter(|a| a.path().is_ident("message")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("kind") {
                arg(meta, &mut kind)
            } else if meta.path.is_ident("route") {
                arg(meta, &mut route)
            } else if meta.path.is_ident("version") {
                arg(meta, &mut version)
            } else if meta.path.is_ident("validate") {
                arg(meta, &mut validate)
            } else {
                Err(meta.error("expected `kind`, `route`, `version` or `validate`"))
            }
        })?;
    }
    let kind = required(kind, "kind")?;
    let route = required(route, "route")?;
    let version = version.ok_or_else(|| Error::new_spanned(&input.ident, "missing `version`"))?;
    if version.base10_parse::<u16>()? == 0 {
        return Err(Error::new_spanned(
            version,
            "message version must be positive",
        ));
    }
    let valid = validate.map(|check| quote! { fn valid(&self) -> bool { #check(self) } });
    let name = &input.ident;
    // One generic definition covers several types, so its name does not identify any of them.
    let identity = input.generics.params.is_empty().then(|| {
        quote! { const TYPE: &'static str = concat!(module_path!(), "::", stringify!(#name)); }
    });
    let (generics, ty, bounds) = input.generics.split_for_impl();
    Ok(quote! {
        impl #generics ::cqrs_es_flow::messaging::Message for #name #ty #bounds {
            const KIND: &'static str = #kind;
            const ROUTE: &'static str = #route;
            const VERSION: u16 = #version;
            #identity
            #valid
        }
    })
}

pub(crate) fn registry(input: DeriveInput) -> syn::Result<TokenStream> {
    let name = &input.ident;
    let Data::Enum(data) = &input.data else {
        return Err(Error::new_spanned(name, "MessageRegistry requires an enum"));
    };
    if data.variants.is_empty() || !input.generics.params.is_empty() {
        return Err(Error::new_spanned(
            name,
            "a registry needs a non-empty, concrete list of messages",
        ));
    }
    let mut types = Vec::new();
    let mut variants = Vec::new();
    for variant in &data.variants {
        match &variant.fields {
            Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                variants.push(&variant.ident);
                types.push(fields.unnamed[0].ty.clone());
            }
            _ => {
                return Err(Error::new_spanned(
                    variant,
                    "expected a single payload, e.g. `Placed(OrderPlaced)`",
                ));
            }
        }
    }
    Ok(quote! {
        const _: () = ::cqrs_es_flow::__private::assert_unique_contracts(#name::REGISTRY.contracts());
        impl #name {
            /// Validator for all variants, usable without a payload instance.
            pub const REGISTRY: ::cqrs_es_flow::messaging::ContractRegistry =
                ::cqrs_es_flow::messaging::ContractRegistry::new(
                    &[#(::cqrs_es_flow::messaging::Contract::of::<#types>()),*],
                    |message| Self::decode(message).is_some(),
                );

            /// Decode a known, valid message into its corresponding variant.
            pub fn decode(message: &::cqrs_es_flow::messaging::Envelope) -> ::core::option::Option<Self> {
                #(if let Some(body) = message.decode::<#types>() {
                    return Some(Self::#variants(body));
                })*
                None
            }
        }
        impl ::cqrs_es_flow::messaging::Registry for #name {
            fn accepts(&self, message: &::cqrs_es_flow::messaging::Envelope) -> bool {
                Self::decode(message).is_some()
            }
        }
    })
}
