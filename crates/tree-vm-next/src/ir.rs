use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Val, Vals};

pub type TextMatcher = Arc<dyn Fn(&str) -> bool + Send + Sync>;

#[derive(Debug, Clone)]
pub enum Expr {
    Var(Sym),
    Lit(Vals),
    Term(Arc<Elem>),
    Call(Arc<Call>),
    Lambda(Sym, Arc<Expr>),
    Or(Vec<Expr>),
}

#[derive(Debug, Clone, Default)]
pub struct Call {
    pub id: u32,
    pub f: Sym,
    pub args: Vec<Expr>,
    pub named: Vec<(Sym, Expr)>,
    pub free: Vec<Sym>,
}

impl Call {
    pub fn named_sym(&self, sym: Sym) -> Option<&Expr> {
        self.named
            .iter()
            .find(|entry| entry.0 == sym)
            .map(|entry| &entry.1)
    }

    pub fn named(&self, name: &str) -> Option<&Expr> {
        self.named_sym(Sym::from_str(name))
    }
}

#[derive(Debug, Clone)]
pub enum Head {
    Any,
    Kind(Sym),
    Hole(Expr),
    Data(Sym),
    Not(Vec<Head>),
}

#[derive(Debug, Clone)]
pub enum Text {
    Lit(Sym),
    Pred(u32),
    Hole(Expr),
}

#[derive(Debug, Clone)]
pub enum Elem {
    Node(Vec<Head>, Vec<Item>),
    Alt(Vec<Elem>),
    Any,
    Capture(Sym, Option<(bool, Box<Elem>)>, Option<Sym>),
    Hole(Expr, Option<Sym>),
    Extend(Sym, Vec<Item>),
    Tag(Sym, Option<Text>),
    Text(Text),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quant {
    One,
    Opt,
    Star,
}

#[derive(Debug, Clone)]
pub struct Item {
    pub neg: bool,
    pub field: Option<Sym>,
    pub elem: Elem,
    pub quant: Quant,
}

pub type Env = SmallVec<[(Sym, Vals); 4]>;

#[inline]
pub fn env_get(env: &Env, name: Sym) -> Option<&Vals> {
    env.iter()
        .rev()
        .find(|entry| entry.0 == name)
        .map(|entry| &entry.1)
}

#[derive(Debug, Clone)]
pub enum Body {
    Expr(Expr),
    Cases(Vec<Case>),
}

#[derive(Debug, Clone)]
pub struct Case {
    pub term: Elem,
    pub depth: usize,
    pub body: Expr,
}

#[derive(Debug, Clone)]
pub struct Define {
    pub name_sym: Sym,
    pub params: Vec<Sym>,
    pub body: Body,
}

#[derive(Default, Clone)]
pub struct Scope {
    pub names: FxHashMap<Sym, u32>,
    pub data: FxHashMap<Sym, Vals>,
    pub sees: Vec<u32>,
}

#[derive(Clone)]
pub struct Pass {
    pub name: String,
    pub repeat: bool,
    pub mounted: bool,
    pub groups: Vec<Arc<Vec<Case>>>,
    pub by_kind: FxHashMap<Sym, Vec<(usize, usize)>>,
    pub any_kind: Vec<(usize, usize)>,
    pub kind_mask: u64,
}

#[derive(Clone)]
pub struct Phase {
    pub name: String,
    pub walks: Vec<Sym>,
    pub bottom_up: bool,
    pub exclusive: bool,
}

#[derive(Debug, Clone)]
pub struct StoredQuery {
    pub pattern: Arc<Elem>,
    pub by: Option<Expr>,
    pub depth: usize,
    pub stop: Option<Elem>,
    pub free: Vec<Sym>,
}

impl StoredQuery {
    pub fn as_spec(&self) -> QuerySpec<'_> {
        QuerySpec {
            site: 0,
            target: &[],
            pattern: &self.pattern,
            by: self.by.as_ref(),
            key: None,
            depth: self.depth,
            stop: self.stop.as_ref(),
            free: &self.free,
        }
    }
}

pub struct QuerySpec<'a> {
    pub site: u64,
    pub target: &'a [Val],
    pub pattern: &'a Arc<Elem>,
    pub by: Option<&'a Expr>,
    pub key: Option<&'a [Sym]>,
    pub depth: usize,
    pub stop: Option<&'a Elem>,
    pub free: &'a [Sym],
}

#[derive(Clone)]
pub struct PlanIr {
    pub long_strings: Vec<(Sym, Box<str>)>,
    pub bits: Arc<[Sym]>,
    pub defines: Vec<Define>,
    pub scopes: Vec<Scope>,
    pub edges: Vec<Sym>,
    pub attrs: Vec<Sym>,
    pub scope_kinds: Vec<Sym>,
    pub root: Sym,
    pub phases: Vec<Phase>,
    pub passes: Vec<Vec<Vec<Pass>>>,
    pub scope_names: Vec<String>,
    pub variants: FxHashMap<u32, Vec<Vec<Elem>>>,
    pub mount_kind: Sym,
    pub matchers: Vec<TextMatcher>,
    pub program_hash: [u8; 16],
}

impl PlanIr {
    pub fn program_hash_u64(&self) -> u64 {
        u64::from_le_bytes(self.program_hash[..8].try_into().expect("hash"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit = 0,
    Miss = 1,
    Cycle = 2,
}

pub fn root_guard(elem: &Elem, root: Sym) -> Option<(usize, Option<&Elem>)> {
    match elem {
        Elem::Capture(name, test, _) if *name == root => Some((
            0,
            test.as_ref()
                .filter(|(neg, _)| !*neg)
                .map(|(_, inner)| &**inner),
        )),
        Elem::Capture(_, Some((_, inner)), _) => root_guard(inner, root),
        Elem::Alt(alts) => alts.iter().find_map(|alt| root_guard(alt, root)),
        Elem::Node(_, items) => items
            .iter()
            .filter(|item| !item.neg)
            .find_map(|item| root_guard(&item.elem, root))
            .map(|(depth, guard)| (depth + 1, guard)),
        _ => None,
    }
}

pub fn root_path(elem: &Elem, root: Sym, data: &FxHashMap<Sym, Vals>) -> (usize, Option<Vec<Sym>>) {
    let (depth, guard) = root_guard(elem, root).unwrap_or((0, Some(elem)));
    (depth, guard.and_then(|inner| kinds(inner, data)))
}

fn kinds(elem: &Elem, data: &FxHashMap<Sym, Vals>) -> Option<Vec<Sym>> {
    match elem {
        Elem::Capture(_, Some((false, inner)), _) => kinds(inner, data),
        Elem::Alt(alts) => alts
            .iter()
            .map(|alt| kinds(alt, data))
            .collect::<Option<Vec<_>>>()
            .map(|lists| lists.concat()),
        Elem::Node(heads, _) => heads
            .iter()
            .map(|head| match head {
                Head::Kind(kind) => Some(vec![*kind]),
                Head::Data(name) => Some(
                    data.get(name)
                        .into_iter()
                        .flatten()
                        .filter_map(|val| match val {
                            Val::Str(kind) => Some(*kind),
                            _ => None,
                        })
                        .collect(),
                ),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .map(|lists| lists.concat()),
        _ => None,
    }
}
