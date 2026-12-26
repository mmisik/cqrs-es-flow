use super::{arg, required};
use proc_macro2::TokenStream;
use quote::{ToTokens, quote, quote_spanned};
use syn::{
    Attribute, Error, Expr, FnArg, GenericArgument, Generics, Ident, ImplItem, ItemImpl, LitStr,
    Meta, PathArguments, ReturnType, Type, parse::Parser, spanned::Spanned,
};

// Remove only our method markers. Preserve helpers, visibility and the original methods.
struct Method {
    marker: Attribute,
    name: Ident,
    args: Vec<Type>,
    output: Type,
    cfg: Cfg,
}

// Predicate under which a method exists. Everything generated for the method carries it too.
#[derive(Clone)]
struct Cfg(Option<TokenStream>);

impl Cfg {
    fn of(attrs: &[Attribute]) -> syn::Result<Self> {
        let mut all = Vec::new();
        for attr in attrs.iter().filter(|a| a.path().is_ident("cfg")) {
            all.push(attr.meta.require_list()?.tokens.clone());
        }
        Ok(Self((!all.is_empty()).then(|| quote!(all(#(#all),*)))))
    }

    fn or(&self, other: &Self) -> Self {
        Self(match (&self.0, &other.0) {
            (Some(a), Some(b)) => Some(quote!(any(#a, #b))),
            _ => None,
        })
    }
}

impl ToTokens for Cfg {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        if let Some(predicate) = &self.0 {
            tokens.extend(quote!(#[cfg(#predicate)]));
        }
    }
}

// Constant checks. A free constant reports errors under `cargo check`, but only an inline one
// can name the impl's type parameters. Those are checked once the handler is instantiated.
#[derive(Default)]
struct Checks {
    items: TokenStream,
    inline: TokenStream,
}

impl Checks {
    fn add(&mut self, generics: &Generics, cfg: &Cfg, check: TokenStream) {
        if generics.type_params().next().is_some() || generics.const_params().next().is_some() {
            self.inline.extend(quote!(#cfg const { #check };));
        } else {
            self.items.extend(quote!(#cfg const _: () = #check;));
        }
    }
}

const ALWAYS: Cfg = Cfg(None);

fn methods(imp: &mut ItemImpl, marker: &str) -> syn::Result<Vec<Method>> {
    if imp.trait_.is_some() {
        return Err(Error::new_spanned(
            &imp.self_ty,
            "expected an inherent impl",
        ));
    }
    let mut methods = Vec::new();
    for item in &mut imp.items {
        let ImplItem::Fn(method) = item else { continue };
        let Some(index) = method.attrs.iter().position(|a| a.path().is_ident(marker)) else {
            continue;
        };
        let attr = method.attrs.remove(index);
        if let Some(duplicate) = method.attrs.iter().find(|a| a.path().is_ident(marker)) {
            return Err(Error::new_spanned(duplicate, "duplicate handler marker"));
        }
        let sig = &method.sig;
        if sig.asyncness.is_none()
            || !matches!(sig.receiver(), Some(r) if r.reference.is_some() && r.mutability.is_none())
        {
            return Err(Error::new_spanned(
                sig,
                "expected an async method taking &self",
            ));
        }
        let ReturnType::Type(_, output) = &sig.output else {
            return Err(Error::new_spanned(sig, "missing handler return type"));
        };
        let args = sig
            .inputs
            .iter()
            .filter_map(|input| match input {
                FnArg::Typed(arg) => Some(*arg.ty.clone()),
                FnArg::Receiver(_) => None,
            })
            .collect();
        methods.push(Method {
            marker: attr,
            name: sig.ident.clone(),
            args,
            output: *output.clone(),
            cfg: Cfg::of(&method.attrs)?,
        });
    }
    if methods.is_empty() {
        return Err(Error::new_spanned(
            &imp.self_ty,
            format!("expected at least one `#[{marker}]` method"),
        ));
    }
    Ok(methods)
}

pub(crate) fn inbox(args: TokenStream, mut imp: ItemImpl) -> syn::Result<TokenStream> {
    let mut consumer = None;
    syn::meta::parser(|meta| {
        if meta.path.is_ident("consumer") {
            arg(meta, &mut consumer)
        } else {
            Err(meta.error("expected `consumer`"))
        }
    })
    .parse2(args)?;
    let consumer = required(consumer, "consumer")?;
    let mut connection = None;
    let mut contracts = Vec::new();
    let mut dispatch = Vec::new();
    for Method {
        name,
        args,
        marker,
        cfg,
        ..
    } in methods(&mut imp, "consume")?
    {
        if !matches!(marker.meta, Meta::Path(_)) {
            return Err(Error::new_spanned(marker, "expected `#[consume]`"));
        }
        let [Type::Reference(db), rest @ ..] = args.as_slice() else {
            return Err(Error::new_spanned(
                name,
                "expected a mutable transaction reference",
            ));
        };
        if db.mutability.is_none() {
            return Err(Error::new_spanned(
                db,
                "expected a mutable transaction reference",
            ));
        }
        connection.get_or_insert_with(|| db.elem.clone());
        let (envelope, payload) = match rest {
            [payload] => (TokenStream::new(), payload),
            [Type::Reference(_), payload] => (quote!(message,), payload),
            _ => {
                return Err(Error::new_spanned(
                    name,
                    "expected &mut connection, optional &Envelope and one owned message",
                ));
            }
        };
        contracts.push(quote!(#cfg ::cqrs_es_flow::messaging::Contract::of::<#payload>()));
        dispatch.push(quote! {
            #cfg
            if let Some(body) = message.decode::<#payload>() {
                return Ok(self.#name(connection, #envelope body).await?);
            }
        });
    }
    let mut checks = Checks::default();
    checks.add(
        &imp.generics,
        &ALWAYS,
        quote!(::cqrs_es_flow::__private::assert_unique_contracts(&[#(#contracts),*])),
    );
    let Checks { items, inline } = checks;
    let ty = &imp.self_ty;
    let (generics, _, bounds) = imp.generics.split_for_impl();
    Ok(quote! {
        #imp
        #items
        impl #generics #ty #bounds {
            /// Stable inbox deduplication scope.
            pub const CONSUMER: &'static str = #consumer;
        }
        impl #generics ::cqrs_es_flow::messaging::InboxHandler<#connection> for #ty #bounds {
            async fn handle(&self, connection: &mut #connection, message: &::cqrs_es_flow::messaging::Envelope)
                -> ::core::result::Result<::cqrs_es_flow::messaging::Disposition, ::cqrs_es_flow::messaging::BoxError>
            {
                #inline
                #(#dispatch)*
                Ok(::cqrs_es_flow::messaging::Disposition::Reject)
            }
        }
    })
}

fn event_name(marker: &Attribute, method: &Ident) -> syn::Result<LitStr> {
    if matches!(marker.meta, Meta::Path(_)) {
        let mut name = String::new();
        for word in method.to_string().trim_start_matches("r#").split('_') {
            let mut chars = word.chars();
            if let Some(first) = chars.next() {
                name.extend(first.to_uppercase());
                name.push_str(chars.as_str());
            }
        }
        return required(Some(LitStr::new(&name, method.span())), "event");
    }
    let mut event = None;
    marker.parse_nested_meta(|meta| {
        if meta.path.is_ident("event") {
            arg(meta, &mut event)
        } else {
            Err(meta.error("expected `event`"))
        }
    })?;
    required(event, "event")
}

fn inner<'a>(ty: &'a Type, wrapper: &str) -> Option<&'a Type> {
    let Type::Path(path) = ty else { return None };
    let segment = path.path.segments.last()?;
    if segment.ident != wrapper {
        return None;
    }
    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return None;
    };
    let GenericArgument::Type(payload) = args.args.first()? else {
        return None;
    };
    Some(payload)
}

pub(crate) fn outbox(args: TokenStream, mut imp: ItemImpl) -> syn::Result<TokenStream> {
    let mut subscription = None;
    let mut source = None;
    let mut aggregate: Option<LitStr> = None;
    let mut registry: Option<Expr> = None;
    let mut malformed: Option<Ident> = None;
    syn::meta::parser(|meta| {
        if meta.path.is_ident("subscription") {
            arg(meta, &mut subscription)
        } else if meta.path.is_ident("source") {
            arg(meta, &mut source)
        } else if meta.path.is_ident("aggregate") {
            arg(meta, &mut aggregate)
        } else if meta.path.is_ident("registry") {
            arg(meta, &mut registry)
        } else if meta.path.is_ident("malformed") {
            arg(meta, &mut malformed)
        } else {
            Err(meta
                .error("expected `subscription`, `source`, `aggregate`, `registry` or `malformed`"))
        }
    })
    .parse2(args)?;
    let subscription = required(subscription, "subscription")?;
    let source = required(source, "source")?;
    let record = match &malformed {
        None => false,
        Some(policy) if policy == "park" => false,
        Some(policy) if policy == "record" => true,
        Some(policy) => return Err(Error::new_spanned(policy, "expected `park` or `record`")),
    };
    let (filter, guard) = if aggregate.is_some() {
        let name = required(aggregate, "aggregate")?;
        (
            quote!(.and_aggregate_type(#name)),
            quote!(|| log.aggregate_type != #name),
        )
    } else {
        (TokenStream::new(), TokenStream::new())
    };
    let mut events: Vec<(LitStr, Cfg)> = Vec::new();
    let mut outputs: Vec<(Type, Cfg)> = Vec::new();
    let mut arms = Vec::new();
    for Method {
        name,
        marker,
        args,
        output,
        cfg,
    } in methods(&mut imp, "publish")?
    {
        let event = event_name(&marker, &name)?;
        // Methods behind a cfg may be alternatives. The constant check below sees what is left.
        if cfg.0.is_none()
            && events
                .iter()
                .any(|(e, cfg)| cfg.0.is_none() && e.value() == event.value())
        {
            return Err(Error::new_spanned(event, "duplicate private event mapping"));
        }
        let (result, payload) = match inner(&output, "Result") {
            Some(success) => (true, success),
            None => (false, &output),
        };
        let (option, payload) = match inner(payload, "Option") {
            Some(body) => (true, body),
            None => (false, payload),
        };
        let convert = match (result, option) {
            (true, true) => quote!(.map_err(::core::convert::From::from)),
            (true, false) => {
                quote!(.map(::core::option::Option::Some).map_err(::core::convert::From::from))
            }
            (false, _) => TokenStream::new(),
        };
        let call = |input: TokenStream| {
            let call = quote!(self.#name(#input).await #convert);
            match (result, option) {
                (true, _) => call,
                (false, true) => quote!(::core::result::Result::Ok(#call)),
                (false, false) => {
                    quote!(::core::result::Result::Ok(::core::option::Option::Some(#call)))
                }
            }
        };
        let mapped = match args.as_slice() {
            [Type::Reference(_)] => call(quote!(log)),
            [ty] => {
                let call = call(quote!(event));
                quote! {
                    match log.payload_as::<#ty>() {
                        ::core::result::Result::Ok(event) => #call,
                        ::core::result::Result::Err(error) => {
                            ::core::result::Result::Err(::core::convert::From::from(error))
                        }
                    }
                }
            }
            _ => {
                return Err(Error::new_spanned(
                    name,
                    "expected an owned private event or &LogEvent",
                ));
            }
        };
        arms.push(quote! {
            #cfg
            #event => {
                let mapped: ::core::result::Result<
                    ::core::option::Option<#payload>,
                    ::cqrs_es_flow::EventHandlerError,
                > = #mapped;
                ::cqrs_es_flow::__private::stage_mapped(tx, registry, TARGET, log, mapped).await
            }
        });
        match outputs.iter_mut().find(|(ty, _)| ty == payload) {
            Some((_, known)) => *known = known.or(&cfg),
            None => outputs.push((payload.clone(), cfg.clone())),
        }
        events.push((event, cfg));
    }
    let contract = |ty: &Type| quote!(::cqrs_es_flow::messaging::Contract::of::<#ty>());
    let events: Vec<_> = events
        .iter()
        .map(|(event, cfg)| quote!(#cfg #event))
        .collect();
    let contracts = outputs.iter().map(|(ty, cfg)| {
        let contract = contract(ty);
        quote!(#cfg #contract)
    });
    let mut checks = Checks::default();
    checks.add(
        &imp.generics,
        &ALWAYS,
        quote!(::cqrs_es_flow::__private::assert_unique_events(&[#(#events),*])),
    );
    checks.add(
        &imp.generics,
        &ALWAYS,
        quote!(::cqrs_es_flow::__private::assert_unambiguous_outputs(&[#(#contracts),*])),
    );
    if let Some(registry) = &registry {
        for (ty, cfg) in &outputs {
            let contract = contract(ty);
            let check = quote_spanned! {ty.span()=>
                ::cqrs_es_flow::__private::assert_registered((#registry).contracts(), #contract)
            };
            checks.add(&imp.generics, cfg, check);
        }
    }
    let Checks { items, inline } = checks;
    let ty = &imp.self_ty;
    let (generics, _, bounds) = imp.generics.split_for_impl();
    let (validator, registry) = match registry {
        Some(expr) => (TokenStream::new(), quote!(&(#expr))),
        None => {
            let accepts = outputs.iter().map(
                |(ty, cfg)| quote!(#cfg if message.decode::<#ty>().is_some() { return true; }),
            );
            (
                quote! {
                    impl #generics ::cqrs_es_flow::messaging::Registry for #ty #bounds {
                        fn accepts(&self, message: &::cqrs_es_flow::messaging::Envelope) -> bool {
                            #(#accepts)*
                            false
                        }
                    }
                },
                quote!(self),
            )
        }
    };
    Ok(quote! {
        #imp
        #items
        #validator
        impl #generics ::cqrs_es_flow::EventHandler for #ty #bounds {
            const NAME: &'static str = #subscription;
            fn filter(&self) -> ::cqrs_es_flow::Filter {
                let events: &[&str] = &[#(#events),*];
                ::cqrs_es_flow::Filter::all() #filter .events(events.iter().copied())
            }
            async fn handle(&self, tx: &mut ::cqrs_es_flow::FlowTx<'_>, log: &::cqrs_es_flow::LogEvent)
                -> ::core::result::Result<(), ::cqrs_es_flow::EventHandlerError>
            {
                const TARGET: ::cqrs_es_flow::__private::OutboxTarget =
                    ::cqrs_es_flow::__private::OutboxTarget {
                        subscription: #subscription,
                        source: #source,
                        record_malformed: #record,
                    };
                #inline
                if log.erased #guard {
                    return ::core::result::Result::Ok(());
                }
                let registry = #registry;
                match log.event_type.as_str() {
                    #(#arms)*
                    _ => ::core::result::Result::Ok(()),
                }
            }
        }
    })
}
