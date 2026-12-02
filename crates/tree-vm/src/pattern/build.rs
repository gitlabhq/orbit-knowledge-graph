use super::{FLAGS, KindFilter, Pat, Slots, Test, Text, Tpl, TplText};
use crate::base::error::Error;
use crate::syntax;
use crate::tree::symbols::Symbols;

type R<T> = Result<T, Error>;
pub type Data<'s> = &'s dyn Fn(&str) -> Option<Vec<String>>;

pub fn pattern(spec: &syntax::Pattern, slots: &mut Slots, symbols: &Symbols, data: Data) -> R<Pat> {
    match spec {
        syntax::Pattern::NodeSpec { .. } | syntax::Pattern::Cap { .. } => Patterns {
            slots,
            symbols,
            data,
        }
        .element(spec, 0),
        _ => Err(Error::new("a pattern starts with a node or a capture")),
    }
}

pub type Shapes = std::collections::BTreeMap<String, syntax::Shape>;

pub fn template<T>(
    spec: &syntax::Template,
    slots: &Slots,
    symbols: &Symbols,
    shapes: &Shapes,
    text: &mut dyn FnMut(&syntax::Expr) -> R<T>,
) -> R<Tpl<T>> {
    Templates {
        slots,
        symbols,
        shapes,
        args: Vec::new(),
        text,
        texts: 0,
    }
    .element(spec, 0)
}

fn data_values(data: Data, name: &str) -> R<Vec<String>> {
    data(name).ok_or_else(|| Error::new(format!("unknown data %{name}")))
}

fn test(spec: &syntax::Test, symbols: &Symbols, data: Option<Data>) -> R<Test> {
    let (mut kinds, mut named) = (Vec::new(), false);
    for kind in &spec.kinds {
        match kind {
            syntax::Kind::Data(name) => {
                let data = data.ok_or_else(|| Error::new("data is not available here"))?;
                kinds.extend(
                    data_values(data, name)?
                        .iter()
                        .map(|k| symbols.kinds.intern(k)),
                );
            }
            syntax::Kind::Quoted(kind) => kinds.push(symbols.kinds.intern(kind)),
            syntax::Kind::Name(kind) if kind == "_*_named" => named = true,
            syntax::Kind::Name(kind) => kinds.push(symbols.kinds.intern(kind)),
        }
    }
    let kinds = match kinds.is_empty() && !spec.negate {
        true => KindFilter::any(),
        false => KindFilter {
            kinds,
            negate: spec.negate,
        },
    };
    Ok(Test { kinds, named })
}

struct Patterns<'s> {
    slots: &'s mut Slots,
    symbols: &'s Symbols,
    data: Data<'s>,
}

impl Patterns<'_> {
    fn element(&mut self, spec: &syntax::Pattern, field: u16) -> R<Pat> {
        Ok(match spec {
            syntax::Pattern::NodeSpec {
                kind,
                optional,
                items,
            } => self.node(kind, *optional, items, field)?,
            syntax::Pattern::Not(inner) => Pat::Not(Box::new(self.element(inner, field)?)),
            syntax::Pattern::Desc { stop, inner } => {
                let stop = match stop {
                    Some(stop) => test(stop, self.symbols, Some(self.data))?.kinds,
                    None => KindFilter {
                        kinds: Vec::new(),
                        negate: false,
                    },
                };
                Pat::Desc(Box::new(self.element(inner, 0)?), stop)
            }
            syntax::Pattern::Var { name, test: t } => {
                let slot = self.slots.slot(name);
                let test = self.test(slot, t.as_ref())?;
                Pat::Var { slot, field, test }
            }
            syntax::Pattern::Cap {
                name,
                optional,
                test: t,
                guard,
            } => {
                let slot = self.slots.slot(name);
                let (test, guard) = match guard {
                    Some(g) => (Test::any(), Some(Box::new(self.element(g, 0)?))),
                    None => (self.test(slot, t.as_ref())?, None),
                };
                Pat::Cap {
                    slot,
                    field,
                    test,
                    guard,
                    optional: *optional,
                }
            }
        })
    }

    fn test(&mut self, slot: u16, spec: Option<&syntax::Test>) -> R<Test> {
        let Some(spec) = spec else {
            return Ok(Test::any());
        };
        let test = test(spec, self.symbols, Some(self.data))?;
        self.slots.filters[slot as usize] = test.kinds.clone();
        Ok(test)
    }

    fn node(
        &mut self,
        kind: &syntax::Kind,
        optional: bool,
        items: &[syntax::Item],
        field: u16,
    ) -> R<Pat> {
        let symbols = self.symbols;
        let mut param = None;
        let kind = match kind {
            syntax::Kind::Quoted(kind) => KindFilter::one(symbols.kinds.intern(kind)),
            syntax::Kind::Data(name) => KindFilter {
                kinds: data_values(self.data, name)?
                    .iter()
                    .map(|k| symbols.kinds.intern(k))
                    .collect(),
                negate: false,
            },
            syntax::Kind::Name(name) if name == "_" => KindFilter::any(),
            syntax::Kind::Name(name)
                if name
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b == b'_' || b.is_ascii_digit())
                    && self.slots.get(name).is_some() =>
            {
                param = self.slots.get(name);
                KindFilter::any()
            }
            syntax::Kind::Name(kind) => KindFilter::one(symbols.kinds.intern(kind)),
        };
        let (mut text, mut kids, mut tags) = (Text::Any, Vec::new(), Vec::new());
        let (mut flags, mut unflags) = (0u8, 0u8);
        for item in items {
            match item {
                syntax::Item::Flag { name, absent } => {
                    match (FLAGS.iter().position(|f| f == name), absent) {
                        (Some(bit), false) => flags |= 1 << bit,
                        (Some(bit), true) => unflags |= 1 << bit,
                        (None, _) => tags.push((symbols.syms.intern(name), !absent)),
                    }
                }
                syntax::Item::Text(syntax::Text::Literal(lit)) => {
                    text = Text::Syms([symbols.syms.intern(lit)].into());
                }
                syntax::Item::Text(syntax::Text::Prefix(prefix)) => {
                    text = Text::Prefix(prefix.as_str().into());
                }
                syntax::Item::Text(syntax::Text::Regex(re)) => {
                    text = Text::Regex(regex::Regex::new(re)?)
                }
                syntax::Item::Text(syntax::Text::Data(name)) => {
                    let syms = data_values(self.data, name)?;
                    text = Text::Syms(syms.iter().map(|s| symbols.syms.intern(s)).collect());
                }
                syntax::Item::Kid {
                    field,
                    optional,
                    pattern,
                } => {
                    let field = field.as_ref().map_or(0, |f| symbols.fields.intern(f));
                    let mut kid = self.element(pattern, field)?;
                    if *optional {
                        match &mut kid {
                            Pat::NodeSpec { optional, .. } | Pat::Cap { optional, .. } => {
                                *optional = true
                            }
                            _ => {
                                return Err(Error::new("only a node or a capture can be optional"));
                            }
                        }
                    }
                    kids.push(kid);
                }
            }
        }
        Ok(Pat::NodeSpec {
            kind,
            param,
            field,
            text,
            tags: tags.into(),
            flags,
            unflags,
            kids: kids.into(),
            optional,
        })
    }
}

struct Templates<'s, T> {
    slots: &'s Slots,
    symbols: &'s Symbols,
    shapes: &'s Shapes,
    args: Vec<(&'s str, &'s syntax::ShapeArg)>,
    text: &'s mut dyn FnMut(&syntax::Expr) -> R<T>,
    texts: usize,
}

impl<'s, T> Templates<'s, T> {
    fn arg<'n>(&self, name: &'n str) -> (&'n str, bool)
    where
        's: 'n,
    {
        match self.args.iter().find(|(param, _)| *param == name) {
            Some((_, arg)) => (&arg.name, arg.variadic),
            None => (name, false),
        }
    }

    fn slot(&self, name: &str, at: syntax::At) -> R<u16> {
        self.slots
            .get(self.arg(name).0)
            .ok_or_else(|| at.error(format_args!("unknown capture ${name}")))
    }

    fn element(&mut self, spec: &'s syntax::Template, field: u16) -> R<Tpl<T>> {
        let symbols = self.symbols;
        Ok(match spec {
            syntax::Template::NodeSpec {
                kind,
                at,
                optional,
                items,
            } => self.node(kind, *at, *optional, items, field)?,
            syntax::Template::Var {
                name,
                at,
                test: t,
                rekind,
            } => self.var(name, *at, t.as_ref(), rekind.as_ref())?,
            syntax::Template::Cap { name, at, rekind } if self.arg(name).1 => {
                self.var(name, *at, None, rekind.as_ref())?
            }
            syntax::Template::Cap { name, at, rekind } => {
                let slot = self.slot(name, *at)?;
                if rekind.as_ref().is_some_and(|r| r.leaf) {
                    return Err(at.error("`=>` needs a variadic"));
                }
                Tpl::Cap {
                    slot,
                    field,
                    rekind: rekind.as_ref().map(|r| symbols.kinds.intern(&r.kind)),
                }
            }
            syntax::Template::Spread { name, at, kids } => Tpl::Spread {
                slot: self.slot(name, *at)?,
                kids: kids
                    .iter()
                    .map(|k| self.element(k, 0))
                    .collect::<R<Vec<_>>>()?
                    .into(),
            },
            syntax::Template::Shape { name, at, args } => {
                let shape = self
                    .shapes
                    .get(name)
                    .ok_or_else(|| at.error(format_args!("unknown shape %{name}")))?;
                if args.len() != shape.params.len() {
                    let takes = shape.params.len();
                    return Err(at.error(format_args!("%{name} takes {takes} arguments")));
                }
                let bound = shape.params.iter().map(String::as_str).zip(args).collect();
                let outer = std::mem::replace(&mut self.args, bound);
                let body = self.element(&shape.body, field);
                self.args = outer;
                body.map_err(|e| at.error(format_args!("%{name} {:?}: {}", shape.src, e.0)))?
            }
        })
    }

    fn var(
        &self,
        name: &str,
        at: syntax::At,
        t: Option<&syntax::Test>,
        rekind: Option<&syntax::Rekind>,
    ) -> R<Tpl<T>> {
        let symbols = self.symbols;
        Ok(Tpl::Var {
            slot: self.slot(name, at)?,
            test: match t {
                Some(t) => test(t, symbols, None).map_err(|e| at.error(e.0))?,
                None => Test::any(),
            },
            rekind: rekind.map(|r| symbols.kinds.intern(&r.kind)),
            leaf: rekind.is_some_and(|r| r.leaf),
        })
    }

    fn node(
        &mut self,
        kind: &str,
        at: syntax::At,
        optional: bool,
        items: &'s [syntax::TemplateItem],
        field: u16,
    ) -> R<Tpl<T>> {
        let symbols = self.symbols;
        let kind = symbols.kinds.intern(kind);
        let (mut text, mut kids) = (TplText::None, Vec::new());
        for item in items {
            match item {
                syntax::TemplateItem::Literal(_) | syntax::TemplateItem::Text { .. }
                    if !matches!(text, TplText::None) =>
                {
                    return Err(at.error("a node has one text"));
                }
                syntax::TemplateItem::Literal(lit) => text = TplText::Lit(symbols.syms.intern(lit)),
                syntax::TemplateItem::Text { name, at, expr } => {
                    let slot = self.slot(name, *at)?;
                    let expr = match self.args.is_empty() {
                        true => (self.text)(expr)?,
                        false => {
                            let renamed = self.renamed(expr);
                            (self.text)(&renamed)?
                        }
                    };
                    text = TplText::Expr {
                        slot,
                        index: self.texts,
                        expr,
                    };
                    self.texts += 1;
                }
                syntax::TemplateItem::Kid { field, template } => {
                    let field = field.as_ref().map_or(0, |f| symbols.fields.intern(f));
                    kids.push(self.element(template, field)?);
                }
            }
        }
        let labelled = match text {
            TplText::Expr { slot, .. } => kids
                .iter()
                .any(|kid| matches!(kid, Tpl::Cap { slot: s, .. } if *s == slot)),
            _ => false,
        };
        Ok(Tpl::NodeSpec {
            kind,
            field,
            text,
            kids: kids.into(),
            optional,
            labelled,
        })
    }

    fn renamed(&self, e: &syntax::Expr) -> syntax::Expr {
        let each = |e: &syntax::Expr| self.renamed(e);
        match e {
            syntax::Expr::Capture(name, at) => {
                syntax::Expr::Capture(self.arg(name).0.to_owned(), *at)
            }
            syntax::Expr::Call(call) => syntax::Expr::Call(syntax::Call {
                piped: call.piped.as_deref().map(|p| Box::new(each(p))),
                args: call
                    .args
                    .iter()
                    .map(|a| match a {
                        syntax::Arg::Expr(e) => syntax::Arg::Expr(each(e)),
                        syntax::Arg::Lambda(x, e) => syntax::Arg::Lambda(x.clone(), each(e)),
                        syntax::Arg::Named(n, e) => syntax::Arg::Named(n.clone(), each(e)),
                        index => index.clone(),
                    })
                    .collect(),
                ..call.clone()
            }),
            syntax::Expr::Or(a, b) => syntax::Expr::Or(Box::new(each(a)), Box::new(each(b))),
            other => other.clone(),
        }
    }
}
