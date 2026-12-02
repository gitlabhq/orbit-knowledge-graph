use crate::tree::EdgeKind;
use std::cell::RefCell;
use std::collections::HashMap;

use crate::base::error::Error;
use crate::base::id::Id;
use crate::pattern::Slots;
use crate::program::host::Arg;
use crate::program::host::Entry;
use crate::program::host::Kind;
use crate::program::host::Registry;
use crate::syntax;
use crate::tree::symbols::{Declared, Symbols};
use crate::tree::value::Val;

#[derive(Clone)]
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
    pub pattern: syntax::Pattern,
    pub key: Option<syntax::Expr>,
    pub label: (String, Option<String>),
    pub owner: Option<u8>,
}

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
    pub tables: &'a HashMap<String, (u16, Vec<String>)>,
    pub effects: bool,
    pub shared: Option<(u16, usize)>,
}

impl Expr {
    pub fn calls(&self, f: &mut dyn FnMut(Id<Entry>)) {
        match self {
            Expr::Call { f: id, args, .. } => {
                f(*id);
                args.iter().for_each(|p| p.calls(f));
            }
            Expr::Union(parts) => parts.iter().for_each(|p| p.calls(f)),
            Expr::Or(a, b) | Expr::First(a, _, b) | Expr::Every(a, _, b) => {
                a.calls(f);
                b.calls(f);
            }
            _ => {}
        }
    }
}

impl Scope<'_> {
    pub fn expr(&self, e: &syntax::Expr) -> Result<Expr, Error> {
        Ok(match e {
            syntax::Expr::Capture(name, at) => self
                .var(name)
                .map(Expr::Var)
                .ok_or_else(|| at.error(format!("unknown capture ${name}")))?,
            syntax::Expr::Name(name, at) => match self.var(name) {
                Some(slot) => Expr::Var(slot),
                None => self.call(&syntax::Call {
                    at: *at,
                    module: None,
                    name: name.clone(),
                    piped: None,
                    args: Vec::new(),
                })?,
            },
            syntax::Expr::Data(name, at) => self
                .data
                .get(name)
                .copied()
                .map(Expr::Data)
                .ok_or_else(|| at.error(format!("unknown data %{name}")))?,
            syntax::Expr::Str(text) => {
                Expr::Lit(match self.declared.is_kind(self.symbols.kinds.get(text)) {
                    false => Val::Sym(self.symbols.syms.intern(text)),
                    true => Val::Kind(self.symbols.kinds.get(text)),
                })
            }
            syntax::Expr::Num(n) => Expr::Lit(Val::Sym(*n)),
            syntax::Expr::Bool(b) => Expr::Lit(Val::Bool(*b)),
            syntax::Expr::Opaque => Expr::Lit(Val::Opaque),
            syntax::Expr::None => Expr::Empty,
            syntax::Expr::Call(call) => self.call(call)?,
            syntax::Expr::Or(a, b) => Expr::Or(Box::new(self.expr(a)?), Box::new(self.expr(b)?)),
        })
    }

    fn var(&self, name: &str) -> Option<u16> {
        self.slots.borrow().get(name)
    }

    fn plain(&self, call: &syntax::Call) -> Result<Vec<Expr>, Error> {
        let at = call.at;
        let mut args = Vec::new();
        if let Some(piped) = &call.piped {
            args.push(self.expr(piped)?);
        }
        for arg in &call.args {
            match arg {
                syntax::Arg::Expr(e) => args.push(self.expr(e)?),
                _ => {
                    return Err(at.error(format!("{} takes expressions", call.name)));
                }
            }
        }
        Ok(args)
    }

    fn call(&self, call: &syntax::Call) -> Result<Expr, Error> {
        let at = call.at;
        let word = call.name.as_str();
        if call.module.is_none() {
            match word {
                "super" => {
                    let (def, arity) = self
                        .shared
                        .ok_or_else(|| at.error("super outside a redefinition"))?;
                    let args = self.plain(call)?;
                    return match args.len() == arity {
                        true => Ok(Expr::Call {
                            f: self.registry.def_id(def),
                            direct: true,
                            args: args.into(),
                        }),
                        false => Err(at.error(format!("super takes {arity} arguments"))),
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
                    return Err(at.error(format!("{word} takes {arity} arguments")));
                }
                return Ok(Expr::Call {
                    f: self.registry.def_id(def),
                    direct: false,
                    args: args.into(),
                });
            }
        }
        let registry = self.registry;
        let module = match &call.module {
            Some(module) => module.as_str(),
            None => self
                .modules
                .iter()
                .find(|m| registry.lookup(m, word).is_some())
                .ok_or_else(|| at.error(format!("no definition or function {word}")))?,
        };
        let id = registry
            .lookup(module, word)
            .ok_or_else(|| at.error(format!("unknown function {module}.{word}")))?;
        if !self.modules.iter().any(|m| m == registry.module_of(id)) {
            return Err(at.error(format!("module {module} is not allowed in this phase")));
        }
        let f = registry.function(id);
        if f.kind == Kind::Effect && !self.effects {
            return Err(at.error(format!("{module}.{word} has effects")));
        }
        let mut args = self.typed_args(f.sig, call)?;
        let rest = f.sig.last() == Some(&Arg::Rest);
        let arity = f.sig.len() + f.sig.iter().filter(|&&a| a == Arg::Region).count();
        if f.sig.last() == Some(&Arg::Set) && args.len() > arity {
            let more = args.split_off(arity - 1);
            args.push(Expr::Union(more.into()));
        }
        if args.len() != arity && !(rest && args.len() >= arity - 1) {
            return Err(at.error(format!("{module}.{word} takes {arity} arguments")));
        }
        Ok(Expr::Call {
            f: id,
            direct: false,
            args: args.into(),
        })
    }

    fn typed_args(&self, sig: &[Arg], call: &syntax::Call) -> Result<Vec<Expr>, Error> {
        let at = call.at;
        let mut args = Vec::new();
        if let Some(piped) = &call.piped {
            args.push(self.expr(piped)?);
        }
        let mut named: Option<(Vec<String>, Vec<Option<Expr>>)> = None;
        let mut regions = 0;
        fn word(arg: &syntax::Arg) -> Option<&str> {
            match arg {
                syntax::Arg::Expr(syntax::Expr::Name(name, _)) => Some(name.as_str()),
                _ => None,
            }
        }
        for (n, arg) in call.args.iter().enumerate() {
            if let (Some((names, values)), syntax::Arg::Named(name, value)) = (&mut named, arg) {
                let slot = names
                    .iter()
                    .position(|n| n == name)
                    .ok_or_else(|| at.error(format!("the shape has no value {name}")))?;
                values[slot] = Some(self.expr(value)?);
                continue;
            }
            let declared = self.declared;
            match sig[(args.len() - regions).min(sig.len().saturating_sub(1))] {
                Arg::Edge => {
                    let name = word(arg).ok_or_else(|| at.error("expected an edge kind"))?;
                    let kind = declared.edge_kind(name).ok_or_else(|| {
                        at.error(format!("edge kind {name} is not in pipeline.yaml edges"))
                    })?;
                    args.push(Expr::Lit(Val::Sym(u32::from(kind.0))));
                }
                Arg::Region => {
                    let (of, region) = match arg {
                        syntax::Arg::Expr(syntax::Expr::Call(syntax::Call {
                            module: None,
                            name,
                            piped: None,
                            args: inner,
                            ..
                        })) if name == "owned" || name == "under" => match inner.as_slice() {
                            [syntax::Arg::Expr(of)] => (self.expr(of)?, u32::from(name == "under")),
                            _ => return Err(at.error(format!("{name}(x)"))),
                        },
                        _ => {
                            let name = word(arg).unwrap_or_default();
                            match declared.tree_set(name) {
                                Some(set) => (Expr::Empty, crate::program::host::SETS + set.get()),
                                None => {
                                    return Err(at.error(format!(
                                        "{name} is not owned(x), under(x) or a tree set"
                                    )));
                                }
                            }
                        }
                    };
                    args.push(of);
                    args.push(Expr::Lit(Val::Sym(region)));
                    regions += 1;
                }
                Arg::EdgeKey => {
                    let name = word(arg).unwrap_or_default();
                    let key = match name {
                        "from" => Some(0),
                        _ => declared
                            .edge_attribute(name)
                            .filter(|&slot| declared.edge_attributes[slot].node)
                            .map(|slot| slot as u32 + 1),
                    };
                    let key = key.ok_or_else(|| {
                        at.error(format!("{name} is not from or a node edge attribute"))
                    })?;
                    args.push(Expr::Lit(Val::Sym(key)));
                }
                Arg::Shape => {
                    let name = word(arg).unwrap_or_default();
                    let (id, names) = self
                        .tables
                        .get(name)
                        .cloned()
                        .ok_or_else(|| at.error(format!("no row shape {name}")))?;
                    args.push(Expr::Lit(Val::Sym(u32::from(id))));
                    let values = vec![None; names.len()];
                    named = Some((names, values));
                }
                Arg::Pattern => {
                    let syntax::Arg::Index(index) = arg else {
                        return Err(at.error("an index pattern is a quoted literal"));
                    };
                    let keyless = n + 1 == call.args.len();
                    args.push(Expr::Lit(Val::Sym(self.index(index, keyless))));
                    if keyless {
                        args.push(Expr::Lit(Val::Sym(self.symbols.syms.intern(""))));
                    }
                }
                _ => match arg {
                    syntax::Arg::Expr(e) => args.push(self.expr(e)?),
                    _ => {
                        return Err(at.error(format!("{} takes expressions here", call.name)));
                    }
                },
            }
        }
        if let Some((_, values)) = named {
            args.extend(values.into_iter().map(|v| v.unwrap_or(Expr::Empty)));
        }
        Ok(args)
    }

    fn each(&self, call: &syntax::Call) -> Result<Expr, Error> {
        let at = call.at;
        let shape = || at.error(format!("{}(list, x => body)", call.name));
        let (list, lambda) = match (&call.piped, call.args.as_slice()) {
            (Some(list), [lambda]) => (self.expr(list)?, lambda),
            (None, [syntax::Arg::Expr(list), lambda]) => (self.expr(list)?, lambda),
            _ => return Err(shape()),
        };
        let syntax::Arg::Lambda(name, body) = lambda else {
            return Err(shape());
        };
        let slot = self.slots.borrow_mut().slot(name);
        let body = self.expr(body)?;
        Ok(match call.name.as_str() {
            "every" => Expr::Every(Box::new(list), slot, Box::new(body)),
            _ => Expr::First(Box::new(list), slot, Box::new(body)),
        })
    }

    fn index(&self, index: &syntax::Index, keyless: bool) -> u32 {
        let (key, label) = match keyless {
            true => (
                Some(syntax::Expr::Str(String::new())),
                (index.label.0.clone(), Some("\"\"".to_owned())),
            ),
            false => (index.key.clone(), index.label.clone()),
        };
        let mut indexes = self.indexes.borrow_mut();
        let found = indexes
            .iter()
            .position(|i| i.label == label && i.owner == self.owner);
        let id = found.unwrap_or_else(|| {
            indexes.push(IndexSpec {
                pattern: index.pattern.clone(),
                key,
                label,
                owner: self.owner,
            });
            indexes.len() - 1
        });
        id as u32
    }
}
