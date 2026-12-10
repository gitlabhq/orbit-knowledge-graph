use std::sync::Arc;

use regex::Regex;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::val::{Val, Vals, intern};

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
    pub f: u32,
    pub args: Vec<Expr>,
    pub named: Vec<(u32, Expr)>,
    pub free: Vec<u32>,
}

impl Call {
    pub fn named(&self, name: &str) -> Option<&Expr> {
        let n = intern(name);
        self.named.iter().find(|x| x.0 == n).map(|x| &x.1)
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
    Re(Regex),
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
    env.iter().rev().find(|e| e.0 == name).map(|e| &e.1)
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

pub struct Pass {
    pub name: String,
    pub repeat: bool,
    pub mounted: bool,
    pub groups: Vec<Arc<Vec<Case>>>,
    pub by_kind: FxHashMap<u32, Vec<(usize, usize)>>,
    pub any_kind: Vec<(usize, usize)>,
    pub kind_mask: u64,
}

pub struct Phase {
    pub name: String,
    pub walks: Vec<u32>,
    pub bottom_up: bool,
    pub exclusive: bool,
}

pub trait OutputSink: Send + Sync {
    fn write_bytes(&self, bytes: &[u8]);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit = 0,
    Miss = 1,
    Cycle = 2,
}

pub enum Event<'a> {
    PhaseEnd {
        phase: &'a str,
        mode: &'a str,
        items: usize,
        laps: usize,
        edges: usize,
        memos: usize,
        hits: u64,
        misses: u64,
        cycles: u64,
        ns: u64,
    },
    Lap {
        phase: &'a str,
        lap: usize,
        stale: usize,
        flips: usize,
        ns: u64,
    },
    EvalSummary {
        phase: &'a str,
        rows: &'a [(u32, u8, u64, u64)],
    },
    ItemCut {
        phase: &'a str,
        file: &'a str,
        reason: &'a str,
        ms: u64,
    },
}

pub trait EventSink: Send + Sync {
    fn on(&self, event: Event<'_>);
}

pub struct NoopSink;
impl EventSink for NoopSink {
    fn on(&self, _: Event<'_>) {}
}

pub fn root_guard(e: &Elem, root: u32) -> Option<(usize, Option<&Elem>)> {
    match e {
        Elem::Capture(n, t, _) if *n == root => {
            Some((0, t.as_ref().filter(|t| !t.0).map(|t| &*t.1)))
        }
        Elem::Capture(_, Some((_, t)), _) => root_guard(t, root),
        Elem::Alt(a) => a.iter().find_map(|x| root_guard(x, root)),
        Elem::Node(_, items) => items
            .iter()
            .filter(|i| !i.neg)
            .find_map(|i| root_guard(&i.elem, root))
            .map(|(d, g)| (d + 1, g)),
        _ => None,
    }
}

pub fn root_path(e: &Elem, root: u32, data: &FxHashMap<u32, Vals>) -> (usize, Option<Vec<u32>>) {
    let (depth, guard) = root_guard(e, root).unwrap_or((0, Some(e)));
    (depth, guard.and_then(|g| kinds(g, data)))
}

fn kinds(e: &Elem, data: &FxHashMap<u32, Vals>) -> Option<Vec<u32>> {
    match e {
        Elem::Capture(_, Some((false, t)), _) => kinds(t, data),
        Elem::Alt(a) => a
            .iter()
            .map(|x| kinds(x, data))
            .collect::<Option<Vec<_>>>()
            .map(|k| k.concat()),
        Elem::Node(heads, _) => heads
            .iter()
            .map(|h| match h {
                Head::Kind(k) => Some(vec![*k]),
                Head::Data(n) => Some(
                    data.get(n)
                        .into_iter()
                        .flatten()
                        .filter_map(|v| if let Val::Sym(k) = v { Some(*k) } else { None })
                        .collect(),
                ),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .map(|k| k.concat()),
        _ => None,
    }
}
