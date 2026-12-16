use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::spanned::Spanned;
use syn::{Data, DeriveInput, Expr, ExprLit, Fields, Lit, Path, Result};

const ATTR: &str = "snapshot";

#[derive(Default)]
struct Attrs {
    every: Option<u64>,
    version: Option<u32>,
    crate_path: Option<Path>,
}

fn parse_positive_u64(expr: Expr, key: &str) -> Result<u64> {
    match expr {
        Expr::Lit(ExprLit {
            lit: Lit::Int(lit), ..
        }) => {
            if !matches!(lit.suffix(), "" | "u64") {
                return Err(syn::Error::new(
                    lit.span(),
                    format!("`{key}` must be an unsuffixed or `u64` positive integer literal"),
                ));
            }
            let value = lit.base10_parse::<u64>().map_err(|_| {
                syn::Error::new(
                    lit.span(),
                    format!("`{key}` must be a positive integer within `1..=u64::MAX`"),
                )
            })?;
            if value == 0 {
                return Err(syn::Error::new(
                    lit.span(),
                    format!("`{key}` must be at least 1"),
                ));
            }
            Ok(value)
        }
        other => Err(syn::Error::new(
            other.span(),
            format!("`{key}` must be a positive integer literal"),
        )),
    }
}

fn parse_positive_u32(expr: Expr, key: &str) -> Result<u32> {
    match expr {
        Expr::Lit(ExprLit {
            lit: Lit::Int(lit), ..
        }) => {
            if !matches!(lit.suffix(), "" | "u32") {
                return Err(syn::Error::new(
                    lit.span(),
                    format!("`{key}` must be an unsuffixed or `u32` positive integer literal"),
                ));
            }
            let value = lit.base10_parse::<u32>().map_err(|_| {
                syn::Error::new(
                    lit.span(),
                    format!("`{key}` must be a positive integer within `1..=u32::MAX`"),
                )
            })?;
            if value == 0 {
                return Err(syn::Error::new(
                    lit.span(),
                    format!("`{key}` must be at least 1"),
                ));
            }
            Ok(value)
        }
        other => Err(syn::Error::new(
            other.span(),
            format!("`{key}` must be a positive integer literal"),
        )),
    }
}

fn parse_attrs(attrs: &[syn::Attribute]) -> Result<Attrs> {
    let mut out = Attrs::default();
    for attr in attrs.iter().filter(|a| a.path().is_ident(ATTR)) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("every") {
                if out.every.is_some() {
                    return Err(meta.error("duplicate `every`"));
                }
                let expr: Expr = meta.value()?.parse()?;
                out.every = Some(parse_positive_u64(expr, "every")?);
                Ok(())
            } else if meta.path.is_ident("version") {
                if out.version.is_some() {
                    return Err(meta.error("duplicate `version`"));
                }
                let expr: Expr = meta.value()?.parse()?;
                out.version = Some(parse_positive_u32(expr, "version")?);
                Ok(())
            } else if meta.path.is_ident("crate") {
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
                if key == "max_age" {
                    return Err(meta.error(
                        "unknown key `max_age`; expected `every`, `version`, or `crate` \
                         (age-based snapshots are not supported)",
                    ));
                }
                Err(meta.error(format!(
                    "unknown key `{key}`; expected `every`, `version`, or `crate`"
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
                "`#[snapshot]` is not allowed on fields",
            ));
        }
    }
    Ok(())
}

pub(crate) fn expand(input: &DeriveInput) -> Result<TokenStream2> {
    let attrs = parse_attrs(&input.attrs)?;
    match &input.data {
        Data::Union(_) => {
            return Err(syn::Error::new(
                input.ident.span(),
                "`#[derive(Snapshot)]` supports structs and enums",
            ));
        }
        Data::Struct(data) => {
            reject_field_attrs(&data.fields)?;
        }
        Data::Enum(data) => {
            for variant in &data.variants {
                if let Some(attr) = variant.attrs.iter().find(|a| a.path().is_ident(ATTR)) {
                    return Err(syn::Error::new(
                        attr.span(),
                        "`#[snapshot]` is not allowed on variants",
                    ));
                }
                reject_field_attrs(&variant.fields)?;
            }
        }
    }

    let every = attrs.every.unwrap_or(1);
    let version = attrs.version.unwrap_or(1);
    let crate_path: TokenStream2 = match &attrs.crate_path {
        Some(path) => quote!(#path),
        None => quote!(::cqrs_es_flow_snapshot),
    };
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics #crate_path::Snapshot for #name #ty_generics #where_clause {
            const EVERY: ::core::num::NonZeroU64 = match ::core::num::NonZeroU64::new(#every) {
                ::core::option::Option::Some(v) => v,
                ::core::option::Option::None => panic!("snapshot `every` must be positive"),
            };

            const VERSION: ::core::num::NonZeroU32 = match ::core::num::NonZeroU32::new(#version) {
                ::core::option::Option::Some(v) => v,
                ::core::option::Option::None => panic!("snapshot `version` must be positive"),
            };
        }
    })
}
