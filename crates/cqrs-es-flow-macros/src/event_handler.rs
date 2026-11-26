use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::parse::Parser as _;
use syn::{Ident, ImplItem, ItemImpl, LitStr, Type};

struct Args {
    name: LitStr,
    on: Type,
    events: Option<Vec<Ident>>,
}

fn parse_args(args: TokenStream) -> syn::Result<Args> {
    let mut name: Option<LitStr> = None;
    let mut on: Option<Type> = None;
    let mut events: Option<Vec<Ident>> = None;
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("name") {
            name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("on") {
            on = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("events") {
            let mut list: Vec<Ident> = Vec::new();
            meta.parse_nested_meta(|ev| {
                let ident = ev
                    .path
                    .get_ident()
                    .cloned()
                    .ok_or_else(|| ev.error("expected an event variant name"))?;
                if list.contains(&ident) {
                    return Err(ev.error("duplicate event"));
                }
                list.push(ident);
                Ok(())
            })?;
            events = Some(list);
        } else {
            return Err(meta.error("unknown argument; expected `name`, `on` or `events(..)`"));
        }
        Ok(())
    });
    parser.parse2(args)?;
    let name = name.ok_or_else(|| {
        syn::Error::new(
            Span::call_site(),
            "missing `name = \"...\"` (the subscription name)",
        )
    })?;
    if name.value().is_empty() {
        return Err(syn::Error::new_spanned(
            &name,
            "handler name must not be empty",
        ));
    }
    let on = on.ok_or_else(|| {
        syn::Error::new(
            Span::call_site(),
            "missing `on = Aggregate` (the aggregate type)",
        )
    })?;
    Ok(Args { name, on, events })
}

pub(crate) fn expand(args: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let args = parse_args(args)?;
    let imp: ItemImpl = syn::parse2(item)?;
    if let Some((_, path, _)) = &imp.trait_ {
        return Err(syn::Error::new_spanned(
            path,
            "`#[event_handler]` goes on an inherent `impl Type { .. }` block, not a trait impl",
        ));
    }
    let has_handle = imp.items.iter().any(
        |i| matches!(i, ImplItem::Fn(f) if f.sig.ident == "handle" && f.sig.asyncness.is_some()),
    );
    if !has_handle {
        return Err(syn::Error::new_spanned(
            &imp.self_ty,
            "the impl block must contain `async fn handle(&self, tx: &mut FlowTx<'_>, \
             event: &EventEnvelope<Aggregate>, log: &LogEvent) -> Result<(), EventHandlerError>`",
        ));
    }

    let Args { name, on, events } = args;
    let (impl_g, _, where_g) = imp.generics.split_for_impl();
    let self_ty = &imp.self_ty;

    let (event_types, check) = match &events {
        None => (TokenStream::new(), TokenStream::new()),
        Some(events) => {
            let names = events.iter().map(Ident::to_string);
            (
                quote! {
                    fn event_types(&self) -> ::core::option::Option<::std::vec::Vec<::std::string::String>> {
                        ::core::option::Option::Some(::std::vec![#(::std::string::ToString::to_string(#names)),*])
                    }
                },
                crate::check::event_variants_exist(&on, events),
            )
        }
    };

    Ok(quote! {
        #imp

        impl #impl_g ::cqrs_es_flow::TypedEventHandler<#on> for #self_ty #where_g {
            const NAME: &'static str = #name;

            #event_types

            async fn handle(
                &self,
                tx: &mut ::cqrs_es_flow::FlowTx<'_>,
                event: &::cqrs_es_flow::__private::cqrs_es::EventEnvelope<#on>,
                log: &::cqrs_es_flow::LogEvent,
            ) -> ::core::result::Result<(), ::cqrs_es_flow::EventHandlerError> {
                // Inherent associated functions take precedence over trait ones.
                <#self_ty>::handle(self, tx, event, log).await
            }
        }

        #check
    })
}
