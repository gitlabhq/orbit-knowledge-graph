use super::{FLAGS, KindFilter, Pat, Slots, Test, Text, Tpl, TplText};
use crate::Error;
use crate::intern::Symbols;
use crate::spec;

type R<T> = Result<T, Error>;
pub type Data<'s> = &'s dyn Fn(&str) -> Option<Vec<String>>;

fn error(what: impl Into<String>) -> Error {
    Error(what.into())
}

/// A pattern over `symbols`, adding its captures to `slots`; `data` gives each
/// `%name` its values.
pub fn pattern(spec: &spec::Pattern, slots: &mut Slots, symbols: &Symbols, data: Data) -> R<Pat> {
    match spec {
        spec::Pattern::Node { .. } | spec::Pattern::Cap { .. } => Patterns {
            slots,
            symbols,
            data,
        }
        .element(spec, 0),
        _ => Err(error("a pattern starts with a node or a capture")),
    }
}

pub type Shapes = std::collections::BTreeMap<String, spec::Shape>;

/// A template over the captures of `slots`, each `%name(args)` the body of
/// that shape; `text` compiles each text expression.
pub fn template<T>(
    spec: &spec::Template,
    slots: &Slots,
    symbols: &Symbols,
    shapes: &Shapes,
    text: &mut dyn FnMut(&spec::Expr) -> R<T>,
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
    data(name).ok_or_else(|| error(format!("unknown data %{name}")))
}

fn test(spec: &spec::Test, symbols: &Symbols, data: Option<Data>) -> R<Test> {
    let (mut kinds, mut named) = (Vec::new(), false);
    for kind in &spec.kinds {
        match kind {
            spec::Kind::Data(name) => {
                let data = data.ok_or_else(|| error("data is not available here"))?;
                kinds.extend(
                    data_values(data, name)?
                        .iter()
                        .map(|k| symbols.intern_kind(k)),
                );
            }
            spec::Kind::Quoted(kind) => kinds.push(symbols.intern_kind(kind)),
            spec::Kind::Name(kind) if kind == "_*_named" => named = true,
            spec::Kind::Name(kind) => kinds.push(symbols.intern_kind(kind)),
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
    fn element(&mut self, spec: &spec::Pattern, field: u16) -> R<Pat> {
        Ok(match spec {
            spec::Pattern::Node {
                kind,
                optional,
                items,
            } => self.node(kind, *optional, items, field)?,
            spec::Pattern::Not(inner) => Pat::Not(Box::new(self.element(inner, field)?)),
            spec::Pattern::Desc { stop, inner } => {
                let stop = match stop {
                    Some(stop) => test(stop, self.symbols, Some(self.data))?.kinds,
                    None => KindFilter {
                        kinds: Vec::new(),
                        negate: false,
                    },
                };
                Pat::Desc(Box::new(self.element(inner, 0)?), stop)
            }
            spec::Pattern::Var { name, test: t } => {
                let slot = self.slots.slot(name);
                let test = self.test(slot, t.as_ref())?;
                Pat::Var { slot, field, test }
            }
            spec::Pattern::Cap {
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

    fn test(&mut self, slot: u16, spec: Option<&spec::Test>) -> R<Test> {
        let Some(spec) = spec else {
            return Ok(Test::any());
        };
        let test = test(spec, self.symbols, Some(self.data))?;
        self.slots.set_filter(slot, test.kinds.clone());
        Ok(test)
    }

    fn node(
        &mut self,
        kind: &spec::Kind,
        optional: bool,
        items: &[spec::Item],
        field: u16,
    ) -> R<Pat> {
        let symbols = self.symbols;
        let mut param = None;
        let kind = match kind {
            spec::Kind::Quoted(kind) => KindFilter::one(symbols.intern_kind(kind)),
            spec::Kind::Data(name) => KindFilter {
                kinds: data_values(self.data, name)?
                    .iter()
                    .map(|k| symbols.intern_kind(k))
                    .collect(),
                negate: false,
            },
            spec::Kind::Name(name) if name == "_" => KindFilter::any(),
            spec::Kind::Name(name) if is_param(name) && self.slots.get(name).is_some() => {
                param = self.slots.get(name);
                KindFilter::any()
            }
            spec::Kind::Name(kind) => KindFilter::one(symbols.intern_kind(kind)),
        };
        let (mut text, mut kids, mut tags) = (Text::Any, Vec::new(), Vec::new());
        let (mut flags, mut unflags) = (0u8, 0u8);
        for item in items {
            match item {
                spec::Item::Flag { name, absent } => {
                    match (FLAGS.iter().position(|f| f == name), absent) {
                        (Some(bit), false) => flags |= 1 << bit,
                        (Some(bit), true) => unflags |= 1 << bit,
                        (None, _) => tags.push((symbols.syms.intern(name), !absent)),
                    }
                }
                spec::Item::Text(spec::Text::Literal(lit)) => {
                    text = Text::Syms([symbols.syms.intern(lit)].into());
                }
                spec::Item::Text(spec::Text::Prefix(prefix)) => {
                    text = Text::Prefix(prefix.as_str().into());
                }
                spec::Item::Text(spec::Text::Regex(re)) => {
                    text = Text::Regex(regex::Regex::new(re)?)
                }
                spec::Item::Text(spec::Text::Data(name)) => {
                    let syms = data_values(self.data, name)?;
                    text = Text::Syms(syms.iter().map(|s| symbols.syms.intern(s)).collect());
                }
                spec::Item::Kid {
                    field,
                    optional,
                    pattern,
                } => {
                    let field = field.as_ref().map_or(0, |f| symbols.intern_field(f));
                    let mut kid = self.element(pattern, field)?;
                    if *optional {
                        match &mut kid {
                            Pat::Node { optional, .. } | Pat::Cap { optional, .. } => {
                                *optional = true
                            }
                            _ => return Err(error("only a node or a capture can be optional")),
                        }
                    }
                    kids.push(kid);
                }
            }
        }
        Ok(Pat::Node {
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
    /// Inside a shape's body: each parameter's argument.
    args: Vec<(&'s str, &'s spec::ShapeArg)>,
    text: &'s mut dyn FnMut(&spec::Expr) -> R<T>,
    texts: usize,
}

impl<'s, T> Templates<'s, T> {
    /// The capture a name in the template stands for, and whether it is variadic.
    fn arg<'n>(&self, name: &'n str) -> (&'n str, bool)
    where
        's: 'n,
    {
        match self.args.iter().find(|(param, _)| *param == name) {
            Some((_, arg)) => (&arg.name, arg.variadic),
            None => (name, false),
        }
    }

    fn slot(&self, name: &str, at: spec::At) -> R<u16> {
        self.slots
            .get(self.arg(name).0)
            .ok_or_else(|| at.error(format_args!("unknown capture ${name}")))
    }

    fn element(&mut self, spec: &'s spec::Template, field: u16) -> R<Tpl<T>> {
        let symbols = self.symbols;
        Ok(match spec {
            spec::Template::Node {
                kind,
                at,
                optional,
                items,
            } => self.node(kind, *at, *optional, items, field)?,
            spec::Template::Var {
                name,
                at,
                test: t,
                rekind,
            } => self.var(name, *at, t.as_ref(), rekind.as_ref())?,
            spec::Template::Cap { name, at, rekind } if self.arg(name).1 => {
                self.var(name, *at, None, rekind.as_ref())?
            }
            spec::Template::Cap { name, at, rekind } => {
                let slot = self.slot(name, *at)?;
                if rekind.as_ref().is_some_and(|r| r.leaf) {
                    return Err(at.error("`=>` needs a variadic"));
                }
                Tpl::Cap {
                    slot,
                    field,
                    rekind: rekind.as_ref().map(|r| symbols.intern_kind(&r.kind)),
                }
            }
            spec::Template::Spread { name, at, kids } => Tpl::Spread {
                slot: self.slot(name, *at)?,
                kids: kids
                    .iter()
                    .map(|k| self.element(k, 0))
                    .collect::<R<Vec<_>>>()?
                    .into(),
            },
            spec::Template::Shape { name, at, args } => {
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
        at: spec::At,
        t: Option<&spec::Test>,
        rekind: Option<&spec::Rekind>,
    ) -> R<Tpl<T>> {
        let symbols = self.symbols;
        Ok(Tpl::Var {
            slot: self.slot(name, at)?,
            test: match t {
                Some(t) => test(t, symbols, None).map_err(|e| at.error(e.0))?,
                None => Test::any(),
            },
            rekind: rekind.map(|r| symbols.intern_kind(&r.kind)),
            leaf: rekind.is_some_and(|r| r.leaf),
        })
    }

    fn node(
        &mut self,
        kind: &str,
        at: spec::At,
        optional: bool,
        items: &'s [spec::TemplateItem],
        field: u16,
    ) -> R<Tpl<T>> {
        let symbols = self.symbols;
        let kind = symbols.intern_kind(kind);
        let (mut text, mut kids) = (TplText::None, Vec::new());
        for item in items {
            match item {
                spec::TemplateItem::Literal(_) | spec::TemplateItem::Text { .. }
                    if !matches!(text, TplText::None) =>
                {
                    return Err(at.error("a node has one text"));
                }
                spec::TemplateItem::Literal(lit) => text = TplText::Lit(symbols.syms.intern(lit)),
                spec::TemplateItem::Text { name, at, expr } => {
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
                spec::TemplateItem::Kid { field, template } => {
                    let field = field.as_ref().map_or(0, |f| symbols.intern_field(f));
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
        Ok(Tpl::Node {
            kind,
            field,
            text,
            kids: kids.into(),
            optional,
            labelled,
        })
    }

    /// A text expression of a shape's body, over its arguments' captures.
    fn renamed(&self, e: &spec::Expr) -> spec::Expr {
        let each = |e: &spec::Expr| self.renamed(e);
        match e {
            spec::Expr::Capture(name, at) => spec::Expr::Capture(self.arg(name).0.to_owned(), *at),
            spec::Expr::Call(call) => spec::Expr::Call(spec::Call {
                piped: call.piped.as_deref().map(|p| Box::new(each(p))),
                args: call
                    .args
                    .iter()
                    .map(|a| match a {
                        spec::Arg::Expr(e) => spec::Arg::Expr(each(e)),
                        spec::Arg::Lambda(x, e) => spec::Arg::Lambda(x.clone(), each(e)),
                        spec::Arg::Named(n, e) => spec::Arg::Named(n.clone(), each(e)),
                        index => index.clone(),
                    })
                    .collect(),
                ..call.clone()
            }),
            spec::Expr::Or(a, b) => spec::Expr::Or(Box::new(each(a)), Box::new(each(b))),
            other => other.clone(),
        }
    }
}

/// Whether a kind name is a definition parameter: written in capitals.
fn is_param(name: &str) -> bool {
    name.bytes()
        .all(|b| b.is_ascii_uppercase() || b == b'_' || b.is_ascii_digit())
}
