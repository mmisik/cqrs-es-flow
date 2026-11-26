use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};
use syn::Ident;

/// A never-called check that every ident in `events` is a variant of `<agg as Aggregate>::Event`.
///
/// It matches `Self::Variant { .. }` inside an impl of a private helper trait for the event type,
/// so a typo is reported by rustc as "no variant named `X` found for enum `..`" (with a
/// "did you mean" hint) pointing at the identifier written in the macro arguments.
pub(crate) fn event_variants_exist(agg: &impl quote::ToTokens, events: &[Ident]) -> TokenStream {
    let arms = events
        .iter()
        .map(|ev| quote_spanned!(ev.span()=> Self::#ev { .. } => {},));
    quote! {
        #[allow(unreachable_patterns, dead_code, clippy::all)]
        const _: () = {
            trait __EventVariants {
                fn __check(event: Self) where Self: Sized;
            }
            impl __EventVariants for <#agg as ::cqrs_es_flow::__private::cqrs_es::Aggregate>::Event {
                fn __check(event: Self) {
                    match event {
                        #(#arms)*
                        _ => {},
                    }
                }
            }
        };
    }
}
