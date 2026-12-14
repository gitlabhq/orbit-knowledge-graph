use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::base::symbols::SymbolTable;
use crate::base::val::{Val, Vals};

pub type TextMatcher = Arc<dyn Fn(&str) -> bool + Send + Sync>;

#[derive(Debug, Clone)]
pub enum Expr {
    Var(u32),
    Lit(Vals),
    Term(Arc<Elem>),
    Call(Arc<Call>),
    Lambda(u32, Arc<Expr>),
    Or(Vec<Expr>),
}

#[derive(Debug, Clone, Default)]
pub struct Call {
    pub id: u32,
    pub f: u32,
    pub args: Vec<Expr>,
    pub named: Vec<(u32, Expr)>,
    pub free: Vec<u32>,
}

impl Call {
    pub fn named_sym(&self, sym: u32) -> Option<&Expr> {
        self.named
            .iter()
            .find(|entry| entry.0 == sym)
            .map(|entry| &entry.1)
    }

    pub fn named(&self, name: &str, symbols: &SymbolTable) -> Option<&Expr> {
        let sym = symbols.lookup(name)?;
        self.named_sym(sym)
    }
}

#[derive(Debug, Clone)]
pub enum Head {
    Any,
    Kind(u32),
    Hole(Expr),
    Data(u32),
    Not(Vec<Head>),
}

#[derive(Debug, Clone)]
pub enum Text {
    Lit(u32),
    Pred(u32),
    Hole(Expr),
}

#[derive(Debug, Clone)]
pub enum Elem {
    Node(Vec<Head>, Vec<Item>),
    Alt(Vec<Elem>),
    Any,
    Capture(u32, Option<(bool, Box<Elem>)>, Option<u32>),
    Hole(Expr, Option<u32>),
    Extend(u32, Vec<Item>),
    Tag(u32, Option<Text>),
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
    pub field: Option<u32>,
    pub elem: Elem,
    pub quant: Quant,
}

pub type Env = SmallVec<[(u32, Vals); 4]>;

#[inline]
pub fn env_get(env: &Env, name: u32) -> Option<&Vals> {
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
    pub name_sym: u32,
    pub params: Vec<u32>,
    pub body: Body,
}

#[derive(Default, Clone)]
pub struct Scope {
    pub names: FxHashMap<u32, u32>,
    pub data: FxHashMap<u32, Vals>,
    pub sees: Vec<u32>,
}

#[derive(Clone)]
pub struct Pass {
    pub name: String,
    pub repeat: bool,
    pub mounted: bool,
    pub groups: Vec<Arc<Vec<Case>>>,
    pub by_kind: FxHashMap<u32, Vec<(usize, usize)>>,
    pub any_kind: Vec<(usize, usize)>,
    pub kind_mask: u64,
}

#[derive(Clone)]
pub struct Phase {
    pub name: String,
    pub walks: Vec<u32>,
    pub bottom_up: bool,
    pub exclusive: bool,
}

#[derive(Debug, Clone)]
pub struct StoredQuery {
    pub pattern: Arc<Elem>,
    pub by: Option<Expr>,
    pub depth: usize,
    pub stop: Option<Elem>,
    pub free: Vec<u32>,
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
    pub key: Option<&'a [u32]>,
    pub depth: usize,
    pub stop: Option<&'a Elem>,
    pub free: &'a [u32],
}

#[derive(Clone)]
pub struct PlanIr {
    pub symbols: SymbolTable,
    pub bits: Arc<[u32]>,
    pub defines: Vec<Define>,
    pub scopes: Vec<Scope>,
    pub edges: Vec<u32>,
    pub attrs: Vec<u32>,
    pub scope_kinds: Vec<u32>,
    pub root: u32,
    pub phases: Vec<Phase>,
    pub passes: Vec<Vec<Vec<Pass>>>,
    pub scope_names: Vec<String>,
    pub variants: FxHashMap<u32, Vec<Vec<Elem>>>,
    pub mount_kind: u32,
    pub matchers: Vec<TextMatcher>,
    pub program_hash: [u8; 16],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit = 0,
    Miss = 1,
    Cycle = 2,
}

pub fn root_guard(elem: &Elem, root: u32) -> Option<(usize, Option<&Elem>)> {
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

pub fn root_path(elem: &Elem, root: u32, data: &FxHashMap<u32, Vals>) -> (usize, Option<Vec<u32>>) {
    let (depth, guard) = root_guard(elem, root).unwrap_or((0, Some(elem)));
    (depth, guard.and_then(|inner| kinds(inner, data)))
}

fn kinds(elem: &Elem, data: &FxHashMap<u32, Vals>) -> Option<Vec<u32>> {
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
                            Val::Sym(kind) => Some(*kind),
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
