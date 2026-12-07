use std::cell::RefCell;
use std::collections::HashMap;

use crate::base::error::Error;
use crate::base::id::Id;
use crate::pattern::Slots;
use crate::program::host::{Arg, Entry, Registry, Static, Step};
use crate::syntax::Parsed;
use crate::syntax::parse::{Rule, fail, first, origin_at, parse, quoted, rule, text};
use crate::tree::Node;
use crate::tree::symbols::{Declared, Symbols};
use crate::tree::value::{Val, Vals};

#[derive(Debug, Clone)]
pub enum Expr {
    Var(u16),
    Lit(Vals),
    Call {
        f: Id<Entry>,
        direct: bool,
        args: Box<[Expr]>,
        site: u32,
    },
    Or(Box<Expr>, Box<Expr>),
    Lambda(u32),
}

#[derive(Debug)]
pub struct Lambda {
    pub param: Option<u16>,
    pub reads: Box<[u16]>,
    pub body: Expr,
}

impl Expr {
    pub fn none() -> Expr {
        Expr::Lit(Vals::new())
    }
}

pub struct Tables {
    pub indexes: RefCell<Vec<IndexSpec>>,
    pub regexes: RefCell<Vec<regex::Regex>>,
    pub lambdas: RefCell<Vec<Lambda>>,
    pub sites: RefCell<Vec<Box<[Static]>>>,
}

impl Tables {
    pub fn new() -> Self {
        Tables {
            indexes: RefCell::default(),
            regexes: RefCell::default(),
            lambdas: RefCell::default(),
            sites: RefCell::new(vec![Box::default()]),
        }
    }

    pub(crate) fn site(&self, statics: Vec<Static>) -> u32 {
        let mut sites = self.sites.borrow_mut();
        let at = sites.iter().position(|s| **s == *statics);
        at.unwrap_or_else(|| {
            sites.push(statics.into());
            sites.len() - 1
        }) as u32
    }
}

#[derive(Clone)]
pub struct IndexSpec {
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
    pub tables: &'a Tables,
    pub effects: bool,
    pub shared: Option<(u16, usize)>,
    pub renames: &'a [(&'a str, &'a str)],
}

#[derive(Clone, Copy)]
enum Piped<'n> {
    Node(Node<'n>, usize),
    Var(u16),
}

struct Call<'n> {
    at: Node<'n>,
    module: Option<&'n str>,
    name: &'n str,
    piped: Option<Piped<'n>>,
    args: Vec<Node<'n>>,
}

#[derive(Clone, Copy)]
enum Input<'n> {
    Piped(Piped<'n>),
    Node(Node<'n>),
}

impl<'n> Call<'n> {
    fn of(n: Node<'n>, piped: Option<Piped<'n>>) -> Self {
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

    fn inputs(&self) -> Vec<Input<'n>> {
        (self.piped.map(Input::Piped).into_iter())
            .chain(self.args.iter().map(|&n| Input::Node(n)))
            .collect()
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
    pub fn visit(&self, lambdas: &[Lambda], f: &mut dyn FnMut(&Expr)) {
        f(self);
        match self {
            Expr::Call { args, .. } => args.iter().for_each(|a| a.visit(lambdas, f)),
            Expr::Or(a, b) => {
                a.visit(lambdas, f);
                b.visit(lambdas, f);
            }
            Expr::Lambda(id) => lambdas[*id as usize].body.visit(lambdas, f),
            Expr::Var(_) | Expr::Lit(_) => {}
        }
    }

    pub fn calls(&self, lambdas: &[Lambda], f: &mut dyn FnMut(Id<Entry>)) {
        self.visit(lambdas, &mut |e| {
            if let Expr::Call { f: id, .. } = e {
                f(*id);
            }
        });
    }

    fn reads(&self, lambdas: &[Lambda], out: &mut Vec<u16>) {
        match self {
            Expr::Var(slot) => out.push(*slot),
            Expr::Call { args, .. } => args.iter().for_each(|a| a.reads(lambdas, out)),
            Expr::Or(a, b) => {
                a.reads(lambdas, out);
                b.reads(lambdas, out);
            }
            Expr::Lambda(id) => out.extend(&lambdas[*id as usize].reads),
            Expr::Lit(_) => {}
        }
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
                if !self.data.contains_key(name) {
                    return Err(fail(n, "unknown_data", format!("unknown data %{name}")));
                }
                Expr::Var(self.slots.borrow_mut().slot(&format!("%{name}")))
            }
            Rule::quoted => {
                let text = quoted(n);
                Expr::Lit(match self.declared.is_kind(self.symbols.kinds.get(text)) {
                    false => Val::Sym(self.symbols.syms.intern(text)).one(),
                    true => Val::Kind(self.symbols.kinds.get(text)).one(),
                })
            }
            Rule::literal => match text(n) {
                "true" => Expr::Lit(Val::Sym(self.symbols.syms.intern("true")).one()),
                "opaque" => Expr::Lit(Val::Opaque.one()),
                _ => Expr::none(),
            },
            Rule::number if text(n).parse::<u32>().is_ok() => {
                Expr::Lit(Val::Int(text(n).parse().expect("a u32")).one())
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
                self.call(&Call::of(call, Some(Piped::Node(n, len - 1))))
            }
        }
    }

    fn piped(&self, p: Piped<'_>) -> Result<Expr, Error> {
        match p {
            Piped::Node(n, len) => self.pipe(n, len),
            Piped::Var(slot) => Ok(Expr::Var(slot)),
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

    fn plain(&self, call: &Call<'_>) -> Result<Vec<Expr>, Error> {
        (call.inputs().into_iter())
            .map(|input| match input {
                Input::Piped(p) => self.piped(p),
                Input::Node(arg) if rule(arg) == Rule::expr => self.expr(arg),
                Input::Node(_) => Err(fail(
                    call.at,
                    "takes_expressions",
                    format!("{} takes expressions", call.name),
                )),
            })
            .collect()
    }

    pub(crate) fn native(&self, f: Id<Entry>, args: Vec<Expr>, statics: Vec<Static>) -> Expr {
        Expr::Call {
            f,
            direct: false,
            args: args.into(),
            site: self.tables.site(statics),
        }
    }

    pub(crate) fn union(&self, mut parts: Vec<Expr>) -> Expr {
        match parts.len() {
            0 => Expr::none(),
            1 => parts.pop().expect("one part"),
            n => {
                let f = (self.registry.lookup("std", "union")).expect("the std module is mounted");
                self.native(f, parts, vec![Static::None; n])
            }
        }
    }

    fn call(&self, call: &Call<'_>) -> Result<Expr, Error> {
        let at = call.at;
        let word = call.name;
        if call.module.is_none() {
            if word == "super" {
                let (def, arity) = self.shared.ok_or_else(|| {
                    fail(at, "super_outside_override", "super outside a redefinition")
                })?;
                let args = self.plain(call)?;
                return match args.len() == arity {
                    true => Ok(Expr::Call {
                        f: self.registry.def_id(def),
                        direct: true,
                        args: args.into(),
                        site: 0,
                    }),
                    false => Err(fail(
                        at,
                        "super_arity",
                        format!("super takes {arity} arguments"),
                    )),
                };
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
                    site: 0,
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
        let (args, statics) = self.bind(f.sig, call)?;
        Ok(self.native(id, args, statics))
    }

    fn bind(&self, sig: &[Arg], call: &Call<'_>) -> Result<(Vec<Expr>, Vec<Static>), Error> {
        let at = call.at;
        let arity = || {
            fail(
                at,
                "function_arity",
                format!("{} takes {} arguments", call.name, sig.len()),
            )
        };
        let mut inputs: std::collections::VecDeque<Input<'_>> = call.inputs().into();
        let mut sig = sig.to_vec();
        let (mut args, mut statics) = (Vec::new(), Vec::new());
        let (mut optional, mut i, mut index) = (false, 0, None);
        while i < sig.len() {
            let kind = match sig[i] {
                Arg::Optional => {
                    optional = true;
                    i += 1;
                    continue;
                }
                Arg::Rest => {
                    let kind = sig[i - 1];
                    while let Some(input) = inputs.pop_front() {
                        let (arg, st) = self.arg(kind, input, call)?;
                        args.push(arg);
                        statics.push(st);
                    }
                    break;
                }
                kind => kind,
            };
            i += 1;
            let input = inputs.front().copied();
            if optional && input.is_none_or(|input| !self.fits(kind, input)) {
                args.push(Expr::none());
                statics.push(Static::None);
                continue;
            }
            let input = inputs.pop_front().ok_or_else(arity)?;
            if let Arg::Choice(table) = kind {
                let (pick, value) = self.choice(table, input, call)?;
                args.push(Expr::none());
                statics.push(Static::Choice(pick as u8));
                if let Some(value) = value {
                    inputs.push_front(Input::Node(value));
                }
                sig.splice(i..i, table[pick].1.iter().copied());
                continue;
            }
            if let (Arg::Step, Input::Node(n)) = (kind, input)
                && rule(n) == Rule::index
            {
                index = Some((statics.len(), n));
            }
            let (arg, st) = self.arg(kind, input, call)?;
            args.push(arg);
            statics.push(st);
        }
        if let Some((at, n)) = index {
            let keyless = !statics.iter().any(|s| matches!(s, Static::By(_)));
            statics[at] = Static::Step(Step::Index(self.index(n, keyless)));
        }
        if !inputs.is_empty() {
            if sig.last() != Some(&Arg::Set) {
                return Err(arity());
            }
            let mut more = vec![args.pop().ok_or_else(arity)?];
            for input in inputs {
                more.push(self.arg(Arg::Set, input, call)?.0);
            }
            args.push(self.union(more));
        }
        Ok((args, statics))
    }

    fn fits(&self, kind: Arg, input: Input<'_>) -> bool {
        let Input::Node(n) = input else {
            return matches!(
                kind,
                Arg::One | Arg::Set | Arg::Region | Arg::Members | Arg::Lazy
            );
        };
        match kind {
            Arg::Lambda => rule(n) == Rule::lambda,
            Arg::Number => rule(n) == Rule::expr && text(bare(n)).parse::<u32>().is_ok(),
            Arg::Pattern => rule(n) == Rule::index,
            Arg::Members => matches!(rule(n), Rule::index | Rule::expr),
            Arg::By => rule(n) == Rule::named,
            Arg::Regex => rule(n) == Rule::expr && rule(bare(n)) == Rule::quoted,
            Arg::Choice(table) => (word(n)
                .or_else(|| (rule(n) == Rule::named).then(|| text(first(n)))))
            .is_some_and(|w| table.iter().any(|(name, _)| *name == w)),
            _ => rule(n) == Rule::expr,
        }
    }

    fn choice<'n>(
        &self,
        table: &[(&str, &[Arg])],
        input: Input<'n>,
        call: &Call<'_>,
    ) -> Result<(usize, Option<Node<'n>>), Error> {
        let (name, value) = match input {
            Input::Node(n) if rule(n) == Rule::named => (Some(text(first(n))), n.children().nth(1)),
            Input::Node(n) => (word(n), None),
            Input::Piped(_) => (None, None),
        };
        let pick = name.and_then(|w| table.iter().position(|(t, _)| *t == w));
        let names: Vec<&str> = table.iter().map(|(t, _)| *t).collect();
        let pick = pick.ok_or_else(|| {
            fail(
                call.at,
                "bad_choice",
                format!("{} takes one of {}", call.name, names.join(", ")),
            )
        })?;
        Ok((pick, value))
    }

    fn arg(&self, kind: Arg, input: Input<'_>, call: &Call<'_>) -> Result<(Expr, Static), Error> {
        let at = call.at;
        let n = match input {
            Input::Piped(p) => {
                let e = self.piped(p)?;
                return match kind {
                    Arg::One | Arg::Set | Arg::Region => Ok((e, Static::None)),
                    Arg::Lazy | Arg::Members => Ok((self.lambda(None, e), Static::None)),
                    _ => Err(fail(
                        at,
                        "bad_pipe",
                        format!("{} cannot take a piped value here", call.name),
                    )),
                };
            }
            Input::Node(n) => n,
        };
        let is_expr = rule(n) == Rule::expr;
        let name = || word(n).filter(|_| is_expr);
        let none = Expr::none;
        Ok(match kind {
            Arg::One | Arg::Set | Arg::Rest | Arg::Optional | Arg::Choice(_) => {
                if !is_expr {
                    return Err(fail(
                        at,
                        "takes_expressions",
                        format!("{} takes expressions here", call.name),
                    ));
                }
                (self.expr(n)?, Static::None)
            }
            Arg::Region => match name()
                .filter(|w| self.var(w).is_none())
                .and_then(|w| self.declared.tree_set(w))
            {
                Some(set) => (none(), Static::Set(set)),
                None => (self.expr(n)?, Static::None),
            },
            Arg::Lazy if rule(n) == Rule::lambda => (self.lambda_node(n)?, Static::None),
            Arg::Lazy => (self.lambda(None, self.expr(n)?), Static::None),
            Arg::Lambda if rule(n) == Rule::lambda => (self.lambda_node(n)?, Static::None),
            Arg::Lambda => {
                let b = bare(n);
                let target = match rule(b) {
                    Rule::call => Call::of(b, None),
                    Rule::name if self.var(text(b)).is_none() => Call {
                        at: b,
                        module: None,
                        name: text(b),
                        piped: None,
                        args: Vec::new(),
                    },
                    _ => {
                        return Err(fail(
                            at,
                            "expected_function",
                            "expected x => body or a function",
                        ));
                    }
                };
                let param = self.slots.borrow_mut().slot("%arg");
                let body = self.call(&Call {
                    piped: Some(Piped::Var(param)),
                    ..target
                })?;
                (self.lambda(Some(param), body), Static::None)
            }
            Arg::Edge => {
                let w = name()
                    .ok_or_else(|| fail(at, "expected_edge_kind", "expected an edge kind"))?;
                let kind = self.declared.edge_kind(w).ok_or_else(|| {
                    fail(
                        at,
                        "unknown_edge_kind",
                        format!("edge kind {w} is not in pipeline.yaml edges"),
                    )
                })?;
                (none(), Static::Edge(kind))
            }
            Arg::Step if rule(n) == Rule::index => (none(), Static::None),
            Arg::Step => (none(), Static::Step(self.step(n, call)?)),
            Arg::Pattern | Arg::Members if rule(n) == Rule::index => {
                (none(), Static::Pattern(self.index(n, true)))
            }
            Arg::Members => (self.lambda(None, self.expr(n)?), Static::None),
            Arg::Pattern => {
                return Err(fail(
                    at,
                    "index_pattern_literal",
                    "an index pattern is a quoted literal",
                ));
            }
            Arg::Regex => {
                let src = (is_expr
                    .then(|| bare(n))
                    .filter(|b| rule(*b) == Rule::quoted))
                .map(quoted)
                .ok_or_else(|| fail(at, "regex_literal", "a regex is a quoted literal"))?;
                let re = regex::Regex::new(src)
                    .map_err(|e| fail(at, "bad_regex", format!("{src}: {e}")))?;
                let mut regexes = self.tables.regexes.borrow_mut();
                regexes.push(re);
                (none(), Static::Regex(regexes.len() as u32 - 1))
            }
            Arg::Number => {
                let d = (is_expr.then(|| text(bare(n)).parse::<u32>().ok()).flatten())
                    .ok_or_else(|| fail(at, "expected_number", "expected a number"))?;
                (none(), Static::Number(d))
            }
            Arg::Word => {
                let w = name().ok_or_else(|| fail(at, "expected_word", "expected a name"))?;
                (none(), Static::Word(self.symbols.syms.intern(w)))
            }
            Arg::By => {
                if rule(n) != Rule::named {
                    return Err(fail(
                        at,
                        "expected_named",
                        "expected key: value or attribute: value",
                    ));
                }
                let key = text(first(n));
                let slot = match key {
                    "key" => None,
                    _ => Some(self.declared.edge_attribute(key).ok_or_else(|| {
                        fail(
                            at,
                            "unknown_edge_attribute",
                            format!("{key} is not key or an edge attribute"),
                        )
                    })?),
                };
                let value = self.expr(n.children().nth(1).expect("a named value"))?;
                (value, Static::By(slot))
            }
        })
    }

    fn step(&self, n: Node<'_>, call: &Call<'_>) -> Result<Step, Error> {
        let at = call.at;
        if rule(n) == Rule::named {
            return match (
                text(first(n)),
                word(n.children().nth(1).expect("a named value")),
            ) {
                ("field", Some(f)) => Ok(Step::Field(self.symbols.fields.intern(f))),
                _ => Err(fail(
                    at,
                    "bad_step",
                    "a step is parent, child, scope, field: name or an edge",
                )),
            };
        }
        let spec = text(bare(n));
        let (name, attr) = spec
            .split_once('.')
            .map_or((spec, None), |(n, a)| (n, Some(a)));
        Ok(match (name, attr) {
            ("parent", None) => Step::Parent,
            ("child", None) => Step::Child,
            ("scope", None) => Step::Scope,
            _ => {
                let kind = self.declared.edge_kind(name).ok_or_else(|| {
                    fail(
                        at,
                        "unknown_edge_kind",
                        format!("{name} is not parent, child, scope or an edge in pipeline.yaml"),
                    )
                })?;
                let key = match attr {
                    None => None,
                    Some(a) => Some(
                        (self.declared.edge_attribute(a))
                            .filter(|&slot| self.declared.edge_attributes[slot].node)
                            .ok_or_else(|| {
                                fail(
                                    at,
                                    "unknown_edge_attribute",
                                    format!("{a} is not a node edge attribute"),
                                )
                            })? as u8,
                    ),
                };
                Step::Edge(kind, key)
            }
        })
    }

    fn lambda_node(&self, n: Node<'_>) -> Result<Expr, Error> {
        let param = self.slots.borrow_mut().slot(text(first(n)));
        let body = self.expr(n.children().nth(1).expect("a lambda body"))?;
        Ok(self.lambda(Some(param), body))
    }

    pub(crate) fn lambda(&self, param: Option<u16>, body: Expr) -> Expr {
        let mut lambdas = self.tables.lambdas.borrow_mut();
        let mut reads = Vec::new();
        body.reads(&lambdas, &mut reads);
        reads.sort_unstable();
        reads.dedup();
        reads.retain(|&s| Some(s) != param);
        lambdas.push(Lambda {
            param,
            reads: reads.into(),
            body,
        });
        Expr::Lambda(lambdas.len() as u32 - 1)
    }

    fn index(&self, n: Node<'_>, keyless: bool) -> u32 {
        let pattern = text(first(n)).trim();
        let key = n.children().nth(1).map(|k| text(k).trim());
        let label = match keyless {
            true => (pattern.to_owned(), Some("\"\"".to_owned())),
            false => (pattern.to_owned(), key.map(str::to_owned)),
        };
        let mut indexes = self.tables.indexes.borrow_mut();
        let found = indexes
            .iter()
            .position(|i| i.label == label && i.owner == self.owner);
        let id = found.unwrap_or_else(|| {
            let parsed = |rule, what, src: &str, at: Node<'_>| {
                parse(rule, what, src, origin_at(at)).expect("parsed once")
            };
            let key_at = n.children().nth(1).unwrap_or(n);
            indexes.push(IndexSpec {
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
