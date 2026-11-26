//! Parsing and validation of the `#[workflow]` enum with transition syntax.

use proc_macro2::{Span, TokenStream};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Attribute, Field, Ident, LitStr, Path, Token, Type, Visibility, braced, parenthesized};

pub(crate) struct Args {
    pub name: LitStr,
    pub workflow: Type,
    pub retry: Option<Path>,
    pub module: Option<Ident>,
}

pub(crate) struct Awaited {
    pub aggregate: Path,
    pub events: Vec<Ident>,
}

/// `#[wakes_on(Aggregate: Event | Event, id = expr)]`: the wake-up hint of a state.
pub(crate) struct WakesOn {
    pub aggregate: Path,
    pub events: Vec<Ident>,
    /// The aggregate id, an expression over `self` (the state being entered).
    pub id: syn::Expr,
}

pub(crate) enum Body {
    /// `Name(Type)`: the state type is defined by the user.
    Type(Type),
    /// `Name { fields }` or `Name`: the macro defines the struct.
    Inline { fields: Vec<Field>, unit: bool },
}

pub(crate) struct State {
    /// Attributes passed through (doc comments, ...).
    pub attrs: Vec<Attribute>,
    pub ident: Ident,
    pub body: Body,
    pub targets: Vec<Ident>,
    pub start: bool,
    pub compensating: bool,
    pub sleeps: Option<Span>,
    pub awaits: Vec<Awaited>,
    pub awaits_span: Option<Span>,
    pub wakes_on: Option<WakesOn>,
    pub wakes_on_span: Option<Span>,
    pub tag: Option<LitStr>,
}

impl State {
    pub(crate) fn step_name(&self) -> String {
        self.tag
            .as_ref()
            .map_or_else(|| self.ident.to_string(), LitStr::value)
    }
}

pub(crate) struct Def {
    pub attrs: Vec<Attribute>,
    pub vis: Visibility,
    pub ident: Ident,
    pub states: Vec<State>,
}

pub(crate) fn parse_args(args: TokenStream) -> syn::Result<Args> {
    use syn::parse::Parser as _;
    let mut name = None;
    let mut workflow = None;
    let mut retry = None;
    let mut module = None;
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("name") {
            name = Some(meta.value()?.parse::<LitStr>()?);
        } else if meta.path.is_ident("workflow") {
            workflow = Some(meta.value()?.parse::<Type>()?);
        } else if meta.path.is_ident("retry") {
            retry = Some(meta.value()?.parse::<Path>()?);
        } else if meta.path.is_ident("module") {
            module = Some(meta.value()?.parse::<Ident>()?);
        } else {
            return Err(
                meta.error("unknown argument; expected `name`, `workflow`, `retry` or `module`")
            );
        }
        Ok(())
    });
    parser.parse2(args)?;
    let name = name.ok_or_else(|| {
        syn::Error::new(
            Span::call_site(),
            "missing `name = \"...\"` (the stored workflow name)",
        )
    })?;
    if name.value().is_empty() {
        return Err(syn::Error::new_spanned(
            &name,
            "workflow name must not be empty",
        ));
    }
    let workflow = workflow.ok_or_else(|| {
        syn::Error::new(
            Span::call_site(),
            "missing `workflow = Type` (the struct that holds the workflow's services; it gets `impl Workflow`)",
        )
    })?;
    Ok(Args {
        name,
        workflow,
        retry,
        module,
    })
}

impl Parse for Def {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let attrs = input.call(Attribute::parse_outer)?;
        let vis: Visibility = input.parse()?;
        input.parse::<Token![enum]>()?;
        let ident: Ident = input.parse()?;
        if input.peek(Token![<]) || input.peek(Token![where]) {
            return Err(input.error("`#[workflow]` enums cannot have generics or where clauses"));
        }
        let content;
        braced!(content in input);
        let states = Punctuated::<State, Token![,]>::parse_terminated(&content)?
            .into_iter()
            .collect();
        Ok(Self {
            attrs,
            vis,
            ident,
            states,
        })
    }
}

fn expect_plain(attr: &Attribute) -> syn::Result<()> {
    attr.meta.require_path_only().map(|_| ()).map_err(|_| {
        syn::Error::new_spanned(
            attr,
            format!(
                "`#[{}]` takes no arguments",
                attr.path()
                    .get_ident()
                    .map(ToString::to_string)
                    .unwrap_or_default()
            ),
        )
    })
}

fn set_flag(flag: &mut bool, attr: &Attribute) -> syn::Result<()> {
    expect_plain(attr)?;
    if *flag {
        return Err(syn::Error::new_spanned(attr, "duplicate attribute"));
    }
    *flag = true;
    Ok(())
}

fn parse_awaited(input: ParseStream<'_>) -> syn::Result<Awaited> {
    let aggregate = Path::parse_mod_style(input)?;
    input.parse::<Token![:]>()?;
    let mut events = vec![input.parse::<Ident>()?];
    while input.peek(Token![|]) {
        input.parse::<Token![|]>()?;
        events.push(input.parse::<Ident>()?);
    }
    if !input.is_empty() {
        return Err(input.error("expected `|` or the end of `#[awaits(Aggregate: Event | Event)]`"));
    }
    Ok(Awaited { aggregate, events })
}

fn parse_wakes_on(input: ParseStream<'_>) -> syn::Result<WakesOn> {
    let aggregate = Path::parse_mod_style(input)?;
    input.parse::<Token![:]>()?;
    let mut events = vec![input.parse::<Ident>()?];
    while input.peek(Token![|]) {
        input.parse::<Token![|]>()?;
        events.push(input.parse::<Ident>()?);
    }
    let usage = "expected `#[wakes_on(Aggregate: Event | Event, id = expression)]`";
    if input.parse::<Token![,]>().is_err() {
        return Err(input.error(usage));
    }
    let key: Ident = input.parse()?;
    if key != "id" {
        return Err(syn::Error::new_spanned(key, usage));
    }
    input.parse::<Token![=]>()?;
    let id: syn::Expr = input.parse()?;
    let _ = input.parse::<Option<Token![,]>>()?;
    if !input.is_empty() {
        return Err(input.error(usage));
    }
    Ok(WakesOn {
        aggregate,
        events,
        id,
    })
}

impl Parse for State {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut state = Self {
            attrs: Vec::new(),
            ident: Ident::new("_", Span::call_site()),
            body: Body::Inline {
                fields: Vec::new(),
                unit: true,
            },
            targets: Vec::new(),
            start: false,
            compensating: false,
            sleeps: None,
            awaits: Vec::new(),
            awaits_span: None,
            wakes_on: None,
            wakes_on_span: None,
            tag: None,
        };
        let mut sleeps = false;
        for attr in input.call(Attribute::parse_outer)? {
            let Some(name) = attr.path().get_ident().map(ToString::to_string) else {
                state.attrs.push(attr);
                continue;
            };
            match name.as_str() {
                "start" => set_flag(&mut state.start, &attr)?,
                "compensating" => set_flag(&mut state.compensating, &attr)?,
                "sleeps" => {
                    set_flag(&mut sleeps, &attr)?;
                    state.sleeps = Some(attr.pound_token.span);
                }
                "awaits" => {
                    let list = attr.meta.require_list().map_err(|_| {
                        syn::Error::new_spanned(
                            &attr,
                            "expected `#[awaits(Aggregate: Event | Event)]`",
                        )
                    })?;
                    state.awaits.push(list.parse_args_with(parse_awaited)?);
                    state.awaits_span.get_or_insert(attr.pound_token.span);
                }
                "wakes_on" => {
                    if state.wakes_on.is_some() {
                        return Err(syn::Error::new_spanned(&attr, "duplicate attribute"));
                    }
                    let list = attr.meta.require_list().map_err(|_| {
                        syn::Error::new_spanned(
                            &attr,
                            "expected `#[wakes_on(Aggregate: Event | Event, id = expression)]`",
                        )
                    })?;
                    state.wakes_on = Some(list.parse_args_with(parse_wakes_on)?);
                    state.wakes_on_span = Some(attr.pound_token.span);
                }
                "workflow" => {
                    if state.tag.is_some() {
                        return Err(syn::Error::new_spanned(
                            &attr,
                            "duplicate `#[workflow(tag = ..)]`",
                        ));
                    }
                    attr.parse_nested_meta(|meta| {
                        if meta.path.is_ident("tag") {
                            state.tag = Some(meta.value()?.parse()?);
                            Ok(())
                        } else {
                            Err(meta.error("expected `tag = \"StableStepName\"`"))
                        }
                    })?;
                }
                "sensitive" => {
                    return Err(syn::Error::new_spanned(
                        &attr,
                        "`#[sensitive]` goes on a field of an inline state",
                    ));
                }
                _ => state.attrs.push(attr),
            }
        }
        state.ident = input.parse()?;
        if input.peek(syn::token::Paren) {
            let content;
            parenthesized!(content in input);
            let ty: Type = content.parse()?;
            let _ = content.parse::<Option<Token![,]>>()?;
            if !content.is_empty() {
                return Err(content.error("a state wraps exactly one type: `Name(Type)`"));
            }
            state.body = Body::Type(ty);
        } else if input.peek(syn::token::Brace) {
            let content;
            braced!(content in input);
            let fields = Punctuated::<Field, Token![,]>::parse_terminated_with(
                &content,
                Field::parse_named,
            )?;
            state.body = Body::Inline {
                fields: fields.into_iter().collect(),
                unit: false,
            };
        }
        // rustc parses the enum before the attribute macro runs, so the arrow must be valid enum
        // syntax: `Variant(Type) = A | B` (a discriminant-like expression). `=>` is accepted too
        // for function-like use.
        if input.peek(Token![=>]) || input.peek(Token![=]) {
            if input.peek(Token![=>]) {
                input.parse::<Token![=>]>()?;
            } else {
                input.parse::<Token![=]>()?;
            }
            state.targets.push(input.parse()?);
            while input.peek(Token![|]) {
                input.parse::<Token![|]>()?;
                state.targets.push(input.parse()?);
            }
        }
        Ok(state)
    }
}

fn err(errors: &mut Option<syn::Error>, e: syn::Error) {
    match errors {
        Some(existing) => existing.combine(e),
        None => *errors = Some(e),
    }
}

impl Def {
    /// Checks the structure of the workflow; reports every problem found.
    pub(crate) fn validate(&self) -> syn::Result<()> {
        let mut errors: Option<syn::Error> = None;

        if self.states.is_empty() {
            err(
                &mut errors,
                syn::Error::new_spanned(&self.ident, "a workflow needs at least one state"),
            );
        }

        for (i, s) in self.states.iter().enumerate() {
            if self.states[..i].iter().any(|o| o.ident == s.ident) {
                err(
                    &mut errors,
                    syn::Error::new_spanned(&s.ident, format!("duplicate state `{}`", s.ident)),
                );
            }
            if let Some(tag) = &s.tag {
                if tag.value().is_empty() {
                    err(
                        &mut errors,
                        syn::Error::new_spanned(tag, "a step tag must not be empty"),
                    );
                }
                if let Some(other) = self.states[..i]
                    .iter()
                    .find(|o| o.step_name() == s.step_name())
                {
                    err(
                        &mut errors,
                        syn::Error::new_spanned(
                            tag,
                            format!(
                                "duplicate step name `{}` (already used by state `{}`)",
                                s.step_name(),
                                other.ident
                            ),
                        ),
                    );
                }
            } else if let Some(other) = self.states[..i]
                .iter()
                .find(|o| o.tag.is_some() && o.step_name() == s.step_name())
            {
                err(
                    &mut errors,
                    syn::Error::new_spanned(
                        &s.ident,
                        format!(
                            "step name `{}` is already used as the tag of state `{}`",
                            s.step_name(),
                            other.ident
                        ),
                    ),
                );
            }
        }

        if !self.states.iter().any(|s| s.start) {
            err(
                &mut errors,
                syn::Error::new_spanned(
                    &self.ident,
                    format!(
                        "workflow `{}` has no start state: mark the entry state with `#[start]`",
                        self.ident
                    ),
                ),
            );
        }

        for s in &self.states {
            for (i, t) in s.targets.iter().enumerate() {
                if !self.states.iter().any(|o| o.ident == *t) {
                    err(
                        &mut errors,
                        syn::Error::new_spanned(
                            t,
                            format!(
                                "unknown transition target `{t}`: `{}` is not a state of `{}`",
                                t, self.ident
                            ),
                        ),
                    );
                }
                if s.targets[..i].contains(t) {
                    err(
                        &mut errors,
                        syn::Error::new_spanned(t, format!("duplicate transition target `{t}`")),
                    );
                }
            }
            if let (Some(span), Some(_)) = (s.sleeps, s.awaits_span) {
                err(
                    &mut errors,
                    syn::Error::new(
                        span,
                        "a state cannot be both `#[sleeps]` and `#[awaits(..)]`: it is woken either by a timer or by an event",
                    ),
                );
            }
            let has_incoming = self.states.iter().any(|o| o.targets.contains(&s.ident));
            if !has_incoming {
                if let Some(span) = s.sleeps {
                    err(
                        &mut errors,
                        syn::Error::new(
                            span,
                            format!(
                                "`#[sleeps]` on `{}`, but no state transitions to it, so it is never entered with a timer",
                                s.ident
                            ),
                        ),
                    );
                }
                if let Some(span) = s.awaits_span {
                    err(
                        &mut errors,
                        syn::Error::new(
                            span,
                            format!(
                                "`#[awaits(..)]` on `{}`, but no state transitions to it, so it is never entered awaiting an event",
                                s.ident
                            ),
                        ),
                    );
                }
            }
            if let (Some(span), None) = (s.wakes_on_span, s.sleeps) {
                err(
                    &mut errors,
                    syn::Error::new(
                        span,
                        format!(
                            "`#[wakes_on(..)]` on `{}` needs `#[sleeps]`: the hint only makes a state that is entered with a timer (`Next::poll`, `sleep`, `until`) run sooner",
                            s.ident
                        ),
                    ),
                );
            }
            if let Some(w) = &s.wakes_on {
                for (i, e) in w.events.iter().enumerate() {
                    if w.events[..i].contains(e) {
                        err(
                            &mut errors,
                            syn::Error::new_spanned(e, format!("duplicate event `{e}`")),
                        );
                    }
                }
            }
            for a in &s.awaits {
                for (i, e) in a.events.iter().enumerate() {
                    if a.events[..i].contains(e) {
                        err(
                            &mut errors,
                            syn::Error::new_spanned(e, format!("duplicate event `{e}`")),
                        );
                    }
                }
            }
        }

        let mut reached: Vec<&Ident> = self
            .states
            .iter()
            .filter(|s| s.start)
            .map(|s| &s.ident)
            .collect();
        let mut i = 0;
        while i < reached.len() {
            let cur = reached[i];
            i += 1;
            if let Some(s) = self.states.iter().find(|s| s.ident == *cur) {
                for t in &s.targets {
                    if !reached.contains(&t) && self.states.iter().any(|o| o.ident == *t) {
                        reached.push(t);
                    }
                }
            }
        }
        if self.states.iter().any(|s| s.start) {
            for s in &self.states {
                if !reached.iter().any(|r| **r == s.ident) {
                    err(
                        &mut errors,
                        syn::Error::new_spanned(
                            &s.ident,
                            format!(
                                "state `{}` is unreachable: it is not `#[start]` and no transition path from a start state leads to it",
                                s.ident
                            ),
                        ),
                    );
                }
            }
        }

        errors.map_or(Ok(()), Err)
    }
}
