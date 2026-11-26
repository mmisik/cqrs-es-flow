use proc_macro2::{Span, TokenStream};
use quote::{quote, quote_spanned};
use syn::spanned::Spanned;
use syn::{Data, DataEnum, DeriveInput, Field, Fields, Ident, LitInt, Type};

const ATTR: &str = "command";

/// The container attribute: `#[command(aggregate = Order, id = order_id)]`.
struct Container {
    aggregate: Type,
    id: Option<Ident>,
}

/// Which field of a variant (or struct) is the aggregate id.
enum Pick {
    Named(Ident),
    Index(usize),
}

pub(crate) fn expand(input: &DeriveInput) -> syn::Result<TokenStream> {
    let container = container_attrs(input)?;
    let arms = match &input.data {
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                &input.ident,
                "`#[derive(Command)]` supports enums and structs",
            ));
        }
        Data::Struct(data) => {
            let pick = pick_field(
                &input.ident,
                "struct",
                &data.fields,
                None,
                container.id.as_ref(),
                input.ident.span(),
            )?;
            vec![arm(quote!(Self), &data.fields, &pick)]
        }
        Data::Enum(data) => enum_arms(data, &container)?,
    };

    let ident = &input.ident;
    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    let aggregate = &container.aggregate;
    // The span of `aggregate = ..` so that the `Aggregate<Command = Self>` mismatch points there.
    let assoc = quote_spanned!(aggregate.span()=> type Aggregate = #aggregate;);
    let body = if arms.is_empty() {
        quote!(match *self {})
    } else {
        quote!(match self { #(#arms)* })
    };
    Ok(quote! {
        #[automatically_derived]
        impl #impl_g ::cqrs_es_flow::command::Command for #ident #ty_g #where_g {
            #assoc
            fn aggregate_id(&self) -> ::std::string::String {
                #body
            }
        }
    })
}

fn container_attrs(input: &DeriveInput) -> syn::Result<Container> {
    let mut aggregate: Option<Type> = None;
    let mut id: Option<Ident> = None;
    for attr in input.attrs.iter().filter(|a| a.path().is_ident(ATTR)) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("aggregate") {
                if aggregate.is_some() {
                    return Err(meta.error("duplicate `aggregate`"));
                }
                aggregate = Some(meta.value()?.parse()?);
                Ok(())
            } else if meta.path.is_ident("id") {
                if id.is_some() {
                    return Err(meta.error("duplicate `id`"));
                }
                id = Some(meta.value()?.parse().map_err(|e| {
                    syn::Error::new(e.span(), "expected the name of a field: `id = order_id`")
                })?);
                Ok(())
            } else {
                Err(meta.error("unknown key; expected `aggregate` or `id`"))
            }
        })?;
    }
    let aggregate = aggregate.ok_or_else(|| {
        syn::Error::new_spanned(
            &input.ident,
            "missing `#[command(aggregate = ..)]`: a command needs the aggregate it is sent to",
        )
    })?;
    Ok(Container { aggregate, id })
}

fn enum_arms(data: &DataEnum, container: &Container) -> syn::Result<Vec<TokenStream>> {
    let mut arms = Vec::with_capacity(data.variants.len());
    for variant in &data.variants {
        let variant_id = variant_id(variant)?;
        let pick = pick_field(
            &variant.ident,
            "variant",
            &variant.fields,
            variant_id,
            container.id.as_ref(),
            variant.ident.span(),
        )?;
        let name = &variant.ident;
        arms.push(arm(quote!(Self::#name), &variant.fields, &pick));
    }
    Ok(arms)
}

/// The variant attribute `#[command(id = field | index)]`.
fn variant_id(variant: &syn::Variant) -> syn::Result<Option<Pick>> {
    let mut pick: Option<Pick> = None;
    for attr in variant.attrs.iter().filter(|a| a.path().is_ident(ATTR)) {
        attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident("id") {
                return Err(meta.error("unknown key; expected `id`"));
            }
            if pick.is_some() {
                return Err(meta.error("duplicate `id`"));
            }
            let value = meta.value()?;
            if value.peek(LitInt) {
                let lit: LitInt = value.parse()?;
                if !matches!(variant.fields, Fields::Unnamed(_)) {
                    return Err(syn::Error::new(
                        lit.span(),
                        format!(
                            "`id = {lit}` is an index, which only fits a tuple variant; \
                             `{}` needs `id = field_name`",
                            variant.ident
                        ),
                    ));
                }
                let index: usize = lit.base10_parse()?;
                if index >= variant.fields.len() {
                    return Err(syn::Error::new(
                        lit.span(),
                        format!(
                            "variant `{}` has {} field(s); there is no field {index}",
                            variant.ident,
                            variant.fields.len()
                        ),
                    ));
                }
                pick = Some(Pick::Index(index));
            } else {
                let name: Ident = value.parse().map_err(|e| {
                    syn::Error::new(
                        e.span(),
                        "expected a field name or an index: `id = order_id`",
                    )
                })?;
                let ok = matches!(&variant.fields, Fields::Named(f)
                    if f.named.iter().any(|f| f.ident.as_ref() == Some(&name)));
                if !ok {
                    let why = if matches!(variant.fields, Fields::Named(_)) {
                        format!("variant `{}` has no field `{name}`", variant.ident)
                    } else {
                        format!(
                            "`id = {name}` names a field, which only fits a struct variant; \
                             `{}` needs `id = <index>`",
                            variant.ident
                        )
                    };
                    return Err(syn::Error::new(name.span(), why));
                }
                pick = Some(Pick::Named(name));
            }
            Ok(())
        })?;
    }
    Ok(pick)
}

/// The field-level marker `#[command(id)]`.
fn marked(field: &Field) -> syn::Result<bool> {
    let mut found = false;
    for attr in field.attrs.iter().filter(|a| a.path().is_ident(ATTR)) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("id") {
                if found {
                    return Err(meta.error("duplicate `id`"));
                }
                if meta.input.peek(syn::Token![=]) {
                    return Err(meta.error(
                        "on a field the marker is just `#[command(id)]`; \
                         `id = ..` goes on the variant or the type",
                    ));
                }
                found = true;
                Ok(())
            } else {
                Err(meta.error("unknown key; on a field only `#[command(id)]` is allowed"))
            }
        })?;
    }
    Ok(found)
}

/// Resolves the id field: marker, then the variant's `id`, then the container's `id`.
fn pick_field(
    name: &Ident,
    what: &str,
    fields: &Fields,
    variant_id: Option<Pick>,
    container_id: Option<&Ident>,
    span: Span,
) -> syn::Result<Pick> {
    let mut marker: Option<Pick> = None;
    for (index, field) in fields.iter().enumerate() {
        if marked(field)? {
            if marker.is_some() {
                return Err(syn::Error::new(
                    field.span(),
                    format!("`{name}` has two fields marked `#[command(id)]`; mark exactly one"),
                ));
            }
            marker = Some(match &field.ident {
                Some(ident) => Pick::Named(ident.clone()),
                None => Pick::Index(index),
            });
        }
    }
    if let Some(pick) = marker {
        return Ok(pick);
    }
    if let Some(pick) = variant_id {
        return Ok(pick);
    }
    // A container-level id must name a field on every variant.
    if let (Some(wanted), Fields::Named(named)) = (container_id, fields) {
        if named.named.iter().any(|f| f.ident.as_ref() == Some(wanted)) {
            return Ok(Pick::Named(wanted.clone()));
        }
        return Err(syn::Error::new(
            span,
            format!(
                "{what} `{name}` has no field `{wanted}`; add it or mark the id field with \
                 `#[command(id)]`"
            ),
        ));
    }
    let unit = if matches!(fields, Fields::Unit) {
        " (a unit variant has no fields)"
    } else {
        ""
    };
    let hint = match container_id {
        Some(wanted) if !matches!(fields, Fields::Unit) => format!(
            "{what} `{name}` has no field `{wanted}`; add it or mark the id field with \
             `#[command(id)]`"
        ),
        _ => format!(
            "cannot tell which field of `{name}` is the aggregate id: add `id = field` to \
             `#[command(..)]` or mark the field with `#[command(id)]`{unit}"
        ),
    };
    Err(syn::Error::new(span, hint))
}

/// `Self::V { field: __id, .. } => ToString::to_string(__id)`.
fn arm(path: TokenStream, fields: &Fields, pick: &Pick) -> TokenStream {
    let (pattern, span) = match (fields, pick) {
        (Fields::Named(named), Pick::Named(name)) => {
            let span = named
                .named
                .iter()
                .find(|f| f.ident.as_ref() == Some(name))
                .map_or_else(|| name.span(), Field::span);
            (quote!(#path { #name: __id, .. }), span)
        }
        (Fields::Unnamed(unnamed), Pick::Index(index)) => {
            let span = unnamed
                .unnamed
                .iter()
                .nth(*index)
                .map_or_else(Span::call_site, Field::span);
            let before = (0..*index).map(|_| quote!(_));
            (quote!(#path ( #(#before,)* __id, .. )), span)
        }
        // `pick_field` only returns a pick that fits the shape.
        _ => (quote!(#path { .. }), Span::call_site()),
    };
    let call = quote_spanned!(span=> ::std::string::ToString::to_string(__id));
    quote! { #pattern => #call, }
}
