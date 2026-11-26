use proc_macro2::TokenStream;
use quote::quote;
use syn::{DeriveInput, LitStr};

pub(crate) fn expand(input: &DeriveInput) -> syn::Result<TokenStream> {
    let mut kind: Option<LitStr> = None;
    for attr in input.attrs.iter().filter(|a| a.path().is_ident("deadline")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("kind") {
                if kind.is_some() {
                    return Err(meta.error("duplicate `kind`"));
                }
                kind = Some(meta.value()?.parse()?);
                Ok(())
            } else {
                Err(meta.error("expected `kind = \"...\"`"))
            }
        })?;
    }
    let kind = kind.ok_or_else(|| {
        syn::Error::new_spanned(
            &input.ident,
            "missing `#[deadline(kind = \"...\")]`: a deadline needs a stable kind name",
        )
    })?;
    if kind.value().is_empty() {
        return Err(syn::Error::new_spanned(
            &kind,
            "deadline kind must not be empty",
        ));
    }
    let ident = &input.ident;
    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    Ok(quote! {
        impl #impl_g ::cqrs_es_flow::Deadline for #ident #ty_g #where_g {
            const KIND: &'static str = #kind;
        }
    })
}
