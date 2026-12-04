use crate::tree::EdgeKind;
use std::cell::RefCell;
use std::collections::HashMap;

use crate::base::error::Error;
use crate::base::id::Id;
use crate::pattern::Slots;
use crate::program::host::Arg;
use crate::program::host::Entry;
use crate::program::host::Registry;
use crate::syntax::Parsed;
use crate::syntax::parse::{Rule, fail, first, origin_at, parse, quoted, rule, text};
use crate::tree::Node;
use crate::tree::symbols::{Declared, Symbols};
use crate::tree::value::Val;

#[derive(Debug, Clone)]
pub enum Expr {
    Var(u16),
    Lit(Val),
    Empty,
    Data(u16),
    Union(Box<[Expr]>),
    Call {
        f: Id<Entry>,
        direct: bool,
        args: Box<[Expr]>,
    },
    Or(Box<Expr>, Box<Expr>),
    First(Box<Expr>, u16, Box<Expr>),
    Every(Box<Expr>, u16, Box<Expr>),
    Edges(EdgeKind, Option<u8>),
}

#[derive(Clone)]
pub struct IndexSpec {
    pub pattern: Parsed,
    pub key: Option<Parsed>,
    pub label: (String, Option<String>),
    pub owner: Option<u8>,
}

#[derive(Clone, Copy)]
pub struct Scope<'a> {
    pub slots: &'a RefCell<Slots>,
    pub modules: &'a [String],
    pub registry: &'a Registry,
    pub symbols: &'a Symbols,
    pub declared: &'a Declared,
    pub data: &'a HashMap<String, u16>,
    pub defs: &'a HashMap<String, (u16, usize)>,
    pub locals: &'a [HashMap<String, (u16, usize)>],
    pub owner: Option<u8>,
    pub indexes: &'a RefCell<Vec<IndexSpec>>,
    pub regexes: &'a RefCell<Vec<regex::Regex>>,
    pub tables: &'a HashMap<String, (u16, Vec<String>)>,
    pub effects: bool,
    pub shared: Option<(u16, usize)>,
    pub renames: &'a [(&'a str, &'a str)],
}

struct Call<'n> {
    at: Node<'n>,
    module: Option<&'n str>,
    name: &'n str,
    piped: Option<(Node<'n>, usize)>,
    args: Vec<Node<'n>>,
}

impl<'n> Call<'n> {
    fn of(n: Node<'n>, piped: Option<(Node<'n>, usize)>) -> Self {
        let path = first(n);
        let (module, name) = match rule(path) {
            Rule::module_path => {
                let mut parts = path.children().map(text);
                (
                    parts.next(),
                    parts.next().expect("a module path names a function"),
                )
            }
            _ => (None, text(path)),
        };
        Call {
            at: n,
            module,
            name,
            piped,
            args: n.children().skip(1).collect(),
        }
    }
}

pub fn bare(mut n: Node<'_>) -> Node<'_> {
    while matches!(rule(n), Rule::expr | Rule::e_pipe) && n.children().nth(1).is_none() {
        n = first(n);
    }
    n
}

pub fn word(n: Node<'_>) -> Option<&str> {
    let b = bare(n);
    match rule(b) {
        Rule::name => Some(text(b)),
        Rule::number if text(b).parse::<u32>().is_err() => Some(text(b)),
        _ => None,
    }
}

impl Expr {
    /// Visits the expression and every expression inside it, outer first.
    pub fn visit(&self, f: &mut dyn FnMut(&Expr)) {
        f(self);
        match self {
            Expr::Call { args, .. } => args.iter().for_each(|a| a.visit(f)),
            Expr::Union(parts) => parts.iter().for_each(|p| p.visit(f)),
            Expr::Or(a, b) | Expr::First(a, _, b) | Expr::Every(a, _, b) => {
                a.visit(f);
                b.visit(f);
            }
            _ => {}
        }
    }

    pub fn calls(&self, f: &mut dyn FnMut(Id<Entry>)) {
        self.visit(&mut |e| {
            if let Expr::Call { f: id, .. } = e {
                f(*id);
            }
        });
    }
}

impl Scope<'_> {
    pub fn expr(&self, n: Node<'_>) -> Result<Expr, Error> {
        Ok(match rule(n) {
            Rule::expr => {
                let mut pipes = n.children();
                let head = self.expr(pipes.next().expect("an expression has a term"))?;
                pipes.try_fold(head, |a, b| {
                    Ok::<_, Error>(Expr::Or(Box::new(a), Box::new(self.expr(b)?)))
                })?
            }
            Rule::e_pipe | Rule::t_text => self.pipe(n, n.children().count())?,
            Rule::capture => {
                let s = text(n);
                let name = s.find(|c: char| c != '@' && c != '$').unwrap_or(s.len());
                self.capture(&s[name..], n)?
            }
            Rule::data => {
                let name = text(first(n));
                self.data
                    .get(name)
                    .copied()
                    .map(Expr::Data)
                    .ok_or_else(|| fail(n, "unknown_data", format!("unknown data %{name}")))?
            }
            Rule::quoted => {
                let text = quoted(n);
                Expr::Lit(match self.declared.is_kind(self.symbols.kinds.get(text)) {
                    false => Val::Sym(self.symbols.syms.intern(text)),
                    true => Val::Kind(self.symbols.kinds.get(text)),
                })
            }
            Rule::literal => match text(n) {
                "true" => Expr::Lit(Val::Bool(true)),
                "false" => Expr::Lit(Val::Bool(false)),
                "opaque" => Expr::Lit(Val::Opaque),
                _ => Expr::Empty,
            },
            Rule::number if text(n).parse::<u32>().is_ok() => {
                Expr::Lit(Val::Sym(text(n).parse().expect("a u32")))
            }
            Rule::call => self.call(&Call::of(n, None))?,
            _ => match self.var(text(n)) {
                Some(slot) => Expr::Var(slot),
                None => self.call(&Call {
                    at: n,
                    module: None,
                    name: text(n),
                    piped: None,
                    args: Vec::new(),
                })?,
            },
        })
    }

    fn pipe(&self, n: Node<'_>, len: usize) -> Result<Expr, Error> {
        match len {
            1 if rule(n) == Rule::t_text => self.capture(text(first(n)), n),
            1 => self.expr(first(n)),
            _ => {
                let call = n.children().nth(len - 1).expect("a piped call");
                self.call(&Call::of(call, Some((n, len - 1))))
            }
        }
    }

    fn capture(&self, name: &str, at: Node<'_>) -> Result<Expr, Error> {
        let name = self
            .renames
            .iter()
            .find(|(param, _)| *param == name)
            .map_or(name, |&(_, arg)| arg);
        self.var(name)
            .map(Expr::Var)
            .ok_or_else(|| fail(at, "unknown_capture", format!("unknown capture ${name}")))
    }

    fn var(&self, name: &str) -> Option<u16> {
        self.slots.borrow().get(name)
    }

    fn piped(&self, call: &Call<'_>, args: &mut Vec<Expr>) -> Result<(), Error> {
        if let Some((n, len)) = call.piped {
            args.push(self.pipe(n, len)?);
        }
        Ok(())
    }

    fn plain(&self, call: &Call<'_>) -> Result<Vec<Expr>, Error> {
        let mut args = Vec::new();
        self.piped(call, &mut args)?;
        for &arg in &call.args {
            match rule(arg) {
                Rule::expr => args.push(self.expr(arg)?),
                _ => {
                    return Err(fail(
                        call.at,
                        "takes_expressions",
                        format!("{} takes expressions", call.name),
                    ));
                }
            }
        }
        Ok(args)
    }

    fn call(&self, call: &Call<'_>) -> Result<Expr, Error> {
        let at = call.at;
        let word = call.name;
        if call.module.is_none() {
            match word {
                "super" => {
                    let (def, arity) = self.shared.ok_or_else(|| {
                        fail(at, "super_outside_override", "super outside a redefinition")
                    })?;
                    let args = self.plain(call)?;
                    return match args.len() == arity {
                        true => Ok(Expr::Call {
                            f: self.registry.def_id(def),
                            direct: true,
                            args: args.into(),
                        }),
                        false => Err(fail(
                            at,
                            "super_arity",
                            format!("super takes {arity} arguments"),
                        )),
                    };
                }
                "first" | "every" => return self.each(call),
                "union" => return Ok(Expr::Union(self.plain(call)?.into())),
                _ => {}
            }
            let local = self.owner.map(|l| &self.locals[usize::from(l)]);
            let def = local
                .and_then(|l| l.get(word))
                .or_else(|| self.defs.get(word));
            if let Some(&(def, arity)) = def {
                let args = self.plain(call)?;
                if args.len() != arity {
                    return Err(fail(
                        at,
                        "function_arity",
                        format!("{word} takes {arity} arguments"),
                    ));
                }
                return Ok(Expr::Call {
                    f: self.registry.def_id(def),
                    direct: false,
                    args: args.into(),
                });
            }
        }
        let registry = self.registry;
        let module = match call.module {
            Some(module) => module,
            None => self
                .modules
                .iter()
                .find(|m| registry.lookup(m, word).is_some())
                .ok_or_else(|| {
                    fail(
                        at,
                        "unknown_function",
                        format!("no definition or function {word}"),
                    )
                })?,
        };
        let id = registry.lookup(module, word).ok_or_else(|| {
            fail(
                at,
                "unknown_function",
                format!("unknown function {module}.{word}"),
            )
        })?;
        if !self.modules.iter().any(|m| m == registry.module_of(id)) {
            return Err(fail(
                at,
                "module_not_allowed",
                format!("module {module} is not allowed in this phase"),
            ));
        }
        let f = registry.function(id);
        if !f.writes.is_empty() && !self.effects {
            return Err(fail(
                at,
                "function_has_effects",
                format!("{module}.{word} has effects"),
            ));
        }
        let mut args = self.typed_args(f.sig, call)?;
        let rest = f.sig.last() == Some(&Arg::Rest);
        let arity = f.sig.len() + f.sig.iter().filter(|&&a| a == Arg::Region).count();
        if f.sig.last() == Some(&Arg::Set) && args.len() > arity {
            let more = args.split_off(arity - 1);
            args.push(Expr::Union(more.into()));
        }
        if args.len() != arity && !(rest && args.len() >= arity - 1) {
            return Err(fail(
                at,
                "function_arity",
                format!("{module}.{word} takes {arity} arguments"),
            ));
        }
        Ok(Expr::Call {
            f: id,
            direct: false,
            args: args.into(),
        })
    }

    fn typed_args(&self, sig: &[Arg], call: &Call<'_>) -> Result<Vec<Expr>, Error> {
        let at = call.at;
        let mut args = Vec::new();
        self.piped(call, &mut args)?;
        let mut named: Option<(Vec<String>, Vec<Option<Expr>>)> = None;
        let mut regions = 0;
        let is_expr = |arg: Node<'_>| rule(arg) == Rule::expr;
        for (n, &arg) in call.args.iter().enumerate() {
            if let (Some((names, values)), Rule::named) = (&mut named, rule(arg)) {
                let name = text(first(arg));
                let slot = names.iter().position(|n| n == name).ok_or_else(|| {
                    fail(
                        at,
                        "unknown_shape_value",
                        format!("the shape has no value {name}"),
                    )
                })?;
                let value = arg.children().nth(1).expect("a named value");
                values[slot] = Some(self.expr(value)?);
                continue;
            }
            let declared = self.declared;
            match sig[(args.len() - regions).min(sig.len().saturating_sub(1))] {
                Arg::Edge => {
                    let name = word(arg)
                        .filter(|_| is_expr(arg))
                        .ok_or_else(|| fail(at, "expected_edge_kind", "expected an edge kind"))?;
                    let kind = declared.edge_kind(name).ok_or_else(|| {
                        fail(
                            at,
                            "unknown_edge_kind",
                            format!("edge kind {name} is not in pipeline.yaml edges"),
                        )
                    })?;
                    args.push(Expr::Lit(Val::Sym(u32::from(kind.0))));
                }
                Arg::Region => {
                    let wrapped = is_expr(arg).then(|| bare(arg)).filter(|b| {
                        rule(*b) == Rule::call
                            && rule(first(*b)) == Rule::name
                            && matches!(text(first(*b)), "owned" | "under")
                    });
                    let (of, region) = match wrapped {
                        Some(c) => {
                            let name = text(first(c));
                            let inner: Vec<Node<'_>> = c.children().skip(1).collect();
                            match inner.as_slice() {
                                [of] if is_expr(*of) => {
                                    (self.expr(*of)?, u32::from(name == "under"))
                                }
                                _ => return Err(fail(at, "bad_call_shape", format!("{name}(x)"))),
                            }
                        }
                        None => {
                            let name = word(arg).filter(|_| is_expr(arg)).unwrap_or_default();
                            match declared.tree_set(name) {
                                Some(set) => (Expr::Empty, crate::program::host::SETS + set.get()),
                                None => {
                                    return Err(fail(
                                        at,
                                        "bad_tree_scope",
                                        format!("{name} is not owned(x), under(x) or a tree set"),
                                    ));
                                }
                            }
                        }
                    };
                    args.push(of);
                    args.push(Expr::Lit(Val::Sym(region)));
                    regions += 1;
                }
                Arg::EdgeKey => {
                    let name = word(arg).filter(|_| is_expr(arg)).unwrap_or_default();
                    let key = match name {
                        "from" => Some(0),
                        _ => declared
                            .edge_attribute(name)
                            .filter(|&slot| declared.edge_attributes[slot].node)
                            .map(|slot| slot as u32 + 1),
                    };
                    let key = key.ok_or_else(|| {
                        fail(
                            at,
                            "unknown_edge_attribute",
                            format!("{name} is not from or a node edge attribute"),
                        )
                    })?;
                    args.push(Expr::Lit(Val::Sym(key)));
                }
                Arg::Shape => {
                    let name = word(arg).filter(|_| is_expr(arg)).unwrap_or_default();
                    let (id, names) = self.tables.get(name).cloned().ok_or_else(|| {
                        fail(at, "unknown_row_shape", format!("no row shape {name}"))
                    })?;
                    args.push(Expr::Lit(Val::Sym(u32::from(id))));
                    let values = vec![None; names.len()];
                    named = Some((names, values));
                }
                Arg::Regex => {
                    let lit = is_expr(arg)
                        .then(|| bare(arg))
                        .filter(|b| rule(*b) == Rule::quoted);
                    let src = lit
                        .map(quoted)
                        .ok_or_else(|| fail(at, "regex_literal", "a regex is a quoted literal"))?;
                    let re = regex::Regex::new(src)
                        .map_err(|e| fail(at, "bad_regex", format!("{src}: {e}")))?;
                    let mut regexes = self.regexes.borrow_mut();
                    regexes.push(re);
                    args.push(Expr::Lit(Val::Sym(regexes.len() as u32 - 1)));
                }
                Arg::Pattern => {
                    if rule(arg) != Rule::index {
                        return Err(fail(
                            at,
                            "index_pattern_literal",
                            "an index pattern is a quoted literal",
                        ));
                    }
                    let keyless = n + 1 == call.args.len();
                    args.push(Expr::Lit(Val::Sym(self.index(arg, keyless))));
                    if keyless {
                        args.push(Expr::Lit(Val::Sym(self.symbols.syms.intern(""))));
                    }
                }
                _ => match is_expr(arg) {
                    true => args.push(self.expr(arg)?),
                    false => {
                        return Err(fail(
                            at,
                            "takes_expressions",
                            format!("{} takes expressions here", call.name),
                        ));
                    }
                },
            }
        }
        if let Some((_, values)) = named {
            args.extend(values.into_iter().map(|v| v.unwrap_or(Expr::Empty)));
        }
        Ok(args)
    }

    fn each(&self, call: &Call<'_>) -> Result<Expr, Error> {
        let shape = || {
            fail(
                call.at,
                "bad_call_shape",
                format!("{}(list, x => body)", call.name),
            )
        };
        let (list, lambda) = match (call.piped, call.args.as_slice()) {
            (Some((n, len)), &[lambda]) => (self.pipe(n, len)?, lambda),
            (None, &[list, lambda]) if rule(list) == Rule::expr => (self.expr(list)?, lambda),
            _ => return Err(shape()),
        };
        if rule(lambda) != Rule::lambda {
            return Err(shape());
        }
        let slot = self.slots.borrow_mut().slot(text(first(lambda)));
        let body = self.expr(lambda.children().nth(1).expect("a lambda body"))?;
        Ok(match call.name {
            "every" => Expr::Every(Box::new(list), slot, Box::new(body)),
            _ => Expr::First(Box::new(list), slot, Box::new(body)),
        })
    }

    fn index(&self, n: Node<'_>, keyless: bool) -> u32 {
        let pattern = text(first(n));
        let key = n.children().nth(1).map(|k| text(k).trim());
        let label = match keyless {
            true => (pattern.to_owned(), Some("\"\"".to_owned())),
            false => (pattern.to_owned(), key.map(str::to_owned)),
        };
        let mut indexes = self.indexes.borrow_mut();
        let found = indexes
            .iter()
            .position(|i| i.label == label && i.owner == self.owner);
        let id = found.unwrap_or_else(|| {
            let parsed = |rule, what, src: &str, at: Node<'_>| {
                parse(rule, what, src, origin_at(at)).expect("parsed once")
            };
            let key_at = n.children().nth(1).unwrap_or(n);
            indexes.push(IndexSpec {
                pattern: parsed(Rule::line, "rule", pattern, first(n)),
                key: label
                    .1
                    .as_deref()
                    .map(|k| parsed(Rule::value, "expression", k, key_at)),
                label,
                owner: self.owner,
            });
            indexes.len() - 1
        });
        id as u32
    }
}
