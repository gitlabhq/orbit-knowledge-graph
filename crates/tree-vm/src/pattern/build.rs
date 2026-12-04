use super::{FLAGS, KindFilter, Pat, Slots, Test, Text, Tpl, TplText};
use crate::base::error::Error;
use crate::syntax::parse::{Rule, child, fail, first, quoted, rule, text};
use crate::tree::Node;
use crate::tree::symbols::Symbols;

type R<T> = Result<T, Error>;
pub type Data<'s> = &'s dyn Fn(&str) -> Option<(u16, Vec<String>)>;
pub type Renames<'s> = [(&'s str, &'s str)];

pub fn pattern(spec: Node<'_>, slots: &mut Slots, symbols: &Symbols, data: Data) -> R<Pat> {
    match rule(spec) {
        Rule::p_node | Rule::p_cap => Patterns {
            slots,
            symbols,
            data,
        }
        .element(spec, 0),
        _ => Err(Error::new(
            "pattern_start",
            "a pattern starts with a node or a capture",
        )),
    }
}

pub type Shapes = std::collections::BTreeMap<String, Shape>;

#[derive(Debug, Clone)]
pub struct Shape {
    pub params: Vec<String>,
    pub body: Option<crate::syntax::Parsed>,
}

pub fn template<'s, T>(
    spec: Node<'s>,
    slots: &'s Slots,
    symbols: &'s Symbols,
    shapes: &'s Shapes,
    text: &mut dyn FnMut(Node<'s>, &Renames<'s>) -> R<T>,
) -> R<Option<Tpl<T>>> {
    let mut out = Vec::new();
    Templates {
        slots,
        symbols,
        shapes,
        args: Vec::new(),
        text,
        texts: 0,
    }
    .element(spec, 0, &mut out)?;
    Ok(out.pop())
}

fn data_values(data: Data, name: &str) -> R<(u16, Vec<String>)> {
    data(name).ok_or_else(|| Error::new("unknown_data", format!("unknown data %{name}")))
}

fn test(n: Node<'_>, symbols: &Symbols, data: Option<Data>) -> R<Test> {
    let (mut kinds, mut ids, mut named, mut negate) = (Vec::new(), Vec::new(), false, false);
    for kind in n.children() {
        match rule(kind) {
            Rule::negated => negate = true,
            Rule::data => {
                let data = data
                    .ok_or_else(|| Error::new("data_unavailable", "data is not available here"))?;
                let (id, values) = data_values(data, text(first(kind)))?;
                values.iter().for_each(|k| drop(symbols.kinds.intern(k)));
                ids.push(id);
            }
            Rule::quoted => kinds.push(symbols.kinds.intern(quoted(kind))),
            _ if text(kind) == "_*_named" => named = true,
            _ => kinds.push(symbols.kinds.intern(text(kind))),
        }
    }
    let kinds = match kinds.is_empty() && ids.is_empty() && !negate {
        true => KindFilter::any(),
        false => KindFilter {
            kinds,
            data: ids,
            negate,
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
    fn element(&mut self, n: Node<'_>, field: u16) -> R<Pat> {
        Ok(match rule(n) {
            Rule::p_node => self.node(n, field)?,
            Rule::p_not => Pat::Not(Box::new(self.element(first(n), field)?)),
            Rule::p_desc => {
                let stop = match child(n, Rule::test) {
                    Some(stop) => test(stop, self.symbols, Some(self.data))?.kinds,
                    None => KindFilter {
                        kinds: Vec::new(),
                        data: Vec::new(),
                        negate: false,
                    },
                };
                let inner = n.children().last().expect("a descent holds an element");
                Pat::Desc(Box::new(self.element(inner, 0)?), stop)
            }
            Rule::p_var => {
                let slot = self.slots.slot(text(first(n)));
                let test = self.test(slot, child(n, Rule::test))?;
                Pat::Var { slot, field, test }
            }
            Rule::p_cap => {
                let slot = self.slots.slot(text(first(n)));
                let (test, guard) = match child(n, Rule::p_node) {
                    Some(g) => (Test::any(), Some(Box::new(self.element(g, 0)?))),
                    None => (self.test(slot, child(n, Rule::test))?, None),
                };
                Pat::Cap {
                    slot,
                    field,
                    test,
                    guard,
                    optional: child(n, Rule::optional).is_some(),
                }
            }
            other => unreachable!("{other:?} is not a pattern"),
        })
    }

    fn test(&mut self, slot: u16, spec: Option<Node<'_>>) -> R<Test> {
        let Some(spec) = spec else {
            return Ok(Test::any());
        };
        let test = test(spec, self.symbols, Some(self.data))?;
        self.slots.filters[slot as usize] = test.kinds.clone();
        Ok(test)
    }

    fn node(&mut self, n: Node<'_>, field: u16) -> R<Pat> {
        let symbols = self.symbols;
        let mut parts = n.children().peekable();
        let kind = parts.next().expect("a node has a kind");
        let optional = parts.next_if(|p| rule(*p) == Rule::optional).is_some();
        let mut param = None;
        let kind = match (rule(kind), text(kind)) {
            (Rule::quoted, _) => KindFilter::one(symbols.kinds.intern(quoted(kind))),
            (Rule::data, _) => {
                let (id, values) = data_values(self.data, text(first(kind)))?;
                values.iter().for_each(|k| drop(symbols.kinds.intern(k)));
                KindFilter {
                    kinds: Vec::new(),
                    data: vec![id],
                    negate: false,
                }
            }
            (_, "_") => KindFilter::any(),
            (_, name)
                if name
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b == b'_' || b.is_ascii_digit())
                    && self.slots.get(name).is_some() =>
            {
                param = self.slots.get(name);
                KindFilter::any()
            }
            (_, kind) => KindFilter::one(symbols.kinds.intern(kind)),
        };
        let (mut text_test, mut kids, mut tags) = (Text::Any, Vec::new(), Vec::new());
        let (mut flags, mut unflags) = (0u8, 0u8);
        for item in parts {
            match rule(item) {
                Rule::p_flag => {
                    let absent = child(item, Rule::negated).is_some();
                    let name = text(item.children().last().expect("a flag has a name"));
                    match (FLAGS.iter().position(|f| *f == name), absent) {
                        (Some(bit), false) => flags |= 1 << bit,
                        (Some(bit), true) => unflags |= 1 << bit,
                        (None, _) => tags.push((symbols.syms.intern(name), !absent)),
                    }
                }
                Rule::quoted => text_test = Text::Syms([symbols.syms.intern(quoted(item))].into()),
                Rule::text_prefix => text_test = Text::Prefix(quoted(item).into()),
                Rule::text_regex => text_test = Text::Regex(regex::Regex::new(quoted(item))?),
                Rule::data => {
                    let (id, values) = data_values(self.data, text(first(item)))?;
                    let any = values.iter().map(|s| symbols.syms.intern(s)).collect();
                    text_test = Text::Data(id, any);
                }
                Rule::p_field => {
                    let mut parts = item.children().peekable();
                    let field = symbols
                        .fields
                        .intern(text(parts.next().expect("a field name")));
                    let optional = parts.next_if(|p| rule(*p) == Rule::optional).is_some();
                    let kid = parts.next().expect("a field holds an element");
                    kids.push(self.kid(kid, field, optional)?);
                }
                _ => kids.push(self.kid(item, 0, false)?),
            }
        }
        Ok(Pat::NodeSpec {
            kind,
            param,
            field,
            text: text_test,
            tags: tags.into(),
            flags,
            unflags,
            kids: kids.into(),
            optional,
        })
    }

    fn kid(&mut self, n: Node<'_>, field: u16, optional: bool) -> R<Pat> {
        let mut kid = self.element(n, field)?;
        if optional {
            match &mut kid {
                Pat::NodeSpec { optional, .. } | Pat::Cap { optional, .. } => *optional = true,
                _ => {
                    return Err(Error::new(
                        "optional_not_node",
                        "only a node or a capture can be optional",
                    ));
                }
            }
        }
        Ok(kid)
    }
}

struct Templates<'s, 't, T> {
    slots: &'s Slots,
    symbols: &'s Symbols,
    shapes: &'s Shapes,
    args: Vec<(&'s str, &'s str, bool)>,
    text: &'t mut dyn FnMut(Node<'s>, &Renames<'s>) -> R<T>,
    texts: usize,
}

impl<'s, T> Templates<'s, '_, T> {
    fn arg(&self, name: &'s str) -> (&'s str, bool) {
        match self.args.iter().find(|(param, ..)| *param == name) {
            Some(&(_, arg, variadic)) => (arg, variadic),
            None => (name, false),
        }
    }

    fn slot(&self, n: Node<'s>) -> R<u16> {
        let name = text(first(n));
        self.slots.get(self.arg(name).0).ok_or_else(|| {
            fail(
                n,
                "unknown_capture",
                format_args!("unknown capture ${name}"),
            )
        })
    }

    fn element(&mut self, n: Node<'s>, field: u16, out: &mut Vec<Tpl<T>>) -> R<()> {
        if rule(n) == Rule::t_shape {
            return self.shape(n, field, out);
        }
        let symbols = self.symbols;
        let rekind = child(n, Rule::rekind);
        out.push(match rule(n) {
            Rule::t_node => self.node(n, field)?,
            Rule::t_var => self.var(n, child(n, Rule::test), rekind)?,
            Rule::t_cap if self.arg(text(first(n))).1 => self.var(n, None, rekind)?,
            Rule::t_cap => {
                let slot = self.slot(n)?;
                if rekind.is_some_and(|r| child(r, Rule::leaf).is_some()) {
                    return Err(fail(n, "arrow_needs_variadic", "`=>` needs a variadic"));
                }
                Tpl::Cap {
                    slot,
                    field,
                    rekind: rekind.map(|r| symbols.kinds.intern(text(rekinded(r)))),
                }
            }
            Rule::t_spread => {
                let mut kids = Vec::new();
                for k in n.children().skip(1) {
                    self.element(k, 0, &mut kids)?;
                }
                Tpl::Spread {
                    slot: self.slot(n)?,
                    kids: kids.into(),
                }
            }
            other => unreachable!("{other:?} is not a template"),
        });
        Ok(())
    }

    fn shape(&mut self, n: Node<'s>, field: u16, out: &mut Vec<Tpl<T>>) -> R<()> {
        let name = text(first(n));
        let shapes = self.shapes;
        let shape = shapes
            .get(name)
            .ok_or_else(|| fail(n, "unknown_shape", format_args!("unknown shape %{name}")))?;
        let args: Vec<Node<'s>> = n.children().skip(1).collect();
        if args.len() != shape.params.len() {
            let takes = shape.params.len();
            return Err(fail(
                n,
                "shape_arity",
                format_args!("%{name} takes {takes} arguments"),
            ));
        }
        let bound = shape
            .params
            .iter()
            .zip(args)
            .map(|(param, a)| {
                let variadic = child(a, Rule::variadic).is_some();
                let arg = text(a.children().last().expect("an argument names a capture"));
                (param.as_str(), arg, variadic)
            })
            .collect();
        let Some(body) = &shape.body else {
            return Ok(());
        };
        let outer = std::mem::replace(&mut self.args, bound);
        let built = self.element(body.top(), field, out);
        self.args = outer;
        built.map_err(|e| {
            fail(
                n,
                e.code,
                format_args!("%{name} {:?}: {}", body.src(), e.message),
            )
        })
    }

    fn var(&self, n: Node<'s>, t: Option<Node<'s>>, rekind: Option<Node<'s>>) -> R<Tpl<T>> {
        let symbols = self.symbols;
        Ok(Tpl::Var {
            slot: self.slot(n)?,
            test: match t {
                Some(t) => test(t, symbols, None).map_err(|e| fail(n, e.code, e.message))?,
                None => Test::any(),
            },
            rekind: rekind.map(|r| symbols.kinds.intern(text(rekinded(r)))),
            leaf: rekind.is_some_and(|r| child(r, Rule::leaf).is_some()),
        })
    }

    fn node(&mut self, n: Node<'s>, field: u16) -> R<Tpl<T>> {
        let symbols = self.symbols;
        let mut parts = n.children().peekable();
        let kind = parts.next().expect("a node has a kind");
        let kind = symbols.kinds.intern(match rule(kind) {
            Rule::quoted => quoted(kind),
            _ => text(kind),
        });
        let optional = parts.next_if(|p| rule(*p) == Rule::optional).is_some();
        let (mut text_of, mut kids) = (TplText::None, Vec::new());
        for item in parts {
            match rule(item) {
                Rule::quoted | Rule::t_text if !matches!(text_of, TplText::None) => {
                    return Err(fail(n, "node_text_twice", "a node has one text"));
                }
                Rule::quoted => text_of = TplText::Lit(symbols.syms.intern(quoted(item))),
                Rule::t_text => {
                    let slot = self.slot(item)?;
                    let renames: Vec<(&str, &str)> = self
                        .args
                        .iter()
                        .map(|&(param, arg, _)| (param, arg))
                        .collect();
                    text_of = TplText::Expr {
                        slot,
                        index: self.texts,
                        expr: (self.text)(item, &renames)?,
                    };
                    self.texts += 1;
                }
                Rule::t_field => {
                    let field = symbols.fields.intern(text(first(item)));
                    let kid = item.children().last().expect("a field holds an element");
                    self.element(kid, field, &mut kids)?;
                }
                _ => self.element(item, 0, &mut kids)?,
            }
        }
        let labelled = match text_of {
            TplText::Expr { slot, .. } => kids
                .iter()
                .any(|kid| matches!(kid, Tpl::Cap { slot: s, .. } if *s == slot)),
            _ => false,
        };
        Ok(Tpl::NodeSpec {
            kind,
            field,
            text: text_of,
            kids: kids.into(),
            optional,
            labelled,
        })
    }
}

fn rekinded(rekind: Node<'_>) -> Node<'_> {
    rekind.children().last().expect("a rekind names a kind")
}
