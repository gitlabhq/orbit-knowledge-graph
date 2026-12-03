mod checks;
pub(crate) mod compile;
pub(crate) mod counters;
pub(crate) mod expr;
pub(crate) mod host;
pub(crate) mod image;
pub(crate) mod load;
pub(crate) mod out;

use std::collections::BTreeMap;

use smallvec::SmallVec;

use crate::base::id::Id;
use crate::pattern::{self, Cap, Pat, Slots, Tpl};
use crate::program::expr::Expr;
use crate::program::host::{Entry, Registry};
use crate::tree::Node;
use crate::tree::symbols::{Symbols, TreeSet};
use crate::tree::value::{Val, Vals};

#[derive(Default, Clone, Debug)]
pub struct BudgetSpec {
    pub label: Option<String>,
    pub tree: Option<String>,
    pub scope: Option<String>,
}

#[derive(Clone, Debug)]
pub struct StubSpec {
    pub kind: String,
    pub tag: String,
    pub unread: String,
    pub killed: BTreeMap<String, String>,
    pub other: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cache {
    Off,
    On,
    Lru(u32),
}

impl Default for Cache {
    fn default() -> Self {
        Cache::Lru(4096)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum DataSpec {
    Bool(bool),
    Num(u32),
    Str(String),
    List(Vec<DataSpec>),
}

impl DataSpec {
    pub fn texts(&self) -> Vec<String> {
        match self {
            DataSpec::Bool(b) => vec![b.to_string()],
            DataSpec::Num(n) => vec![n.to_string()],
            DataSpec::Str(s) => vec![s.clone()],
            DataSpec::List(items) => items.iter().flat_map(DataSpec::texts).collect(),
        }
    }
}

pub(crate) type Key = (Id<Entry>, SmallVec<[Val; 4]>);

#[derive(Debug)]
pub(crate) struct Match {
    pub(crate) src: Box<str>,
    pub(crate) pat: Pat,
    pub(crate) depth: u8,
    pub(crate) kinds: Vec<u16>,
    pub(crate) slots: Slots,
    pub(crate) owner: Option<u8>,
    pub(crate) edge: Option<(crate::tree::EdgeKind, Option<u8>)>,
}

impl Match {
    pub(crate) fn capture(
        &self,
        symbols: &Symbols,
        c: Node<'_>,
        caps: &mut Vec<Cap>,
        bound: &[(u16, u16)],
    ) -> bool {
        let n = self.slots.len();
        if caps.len() < n {
            caps.resize(n, SmallVec::new());
        }
        caps[..n].iter_mut().for_each(|cap| cap.clear());
        match self.depth {
            0 => pattern::matches(c, symbols, None, &self.pat, caps, bound),
            depth => (0..depth)
                .try_fold(c, |node, _| node.parent())
                .is_some_and(|top| pattern::matches(top, symbols, Some(c), &self.pat, caps, bound)),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Template {
    pub(crate) case: u16,
    pub(crate) tpl: Tpl<Expr>,
    pub(crate) replace: bool,
    pub(crate) unique: Option<(Pat, u8, u16, usize)>,
    pub(crate) tags: Vec<u32>,
    pub(crate) tag_on: Option<u16>,
}

#[derive(Debug, Clone)]
pub struct RowShape {
    pub name: String,
    pub values: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Roles {
    pub kinds: Vec<u16>,
    pub tags: Vec<u32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeSets(pub u64);

impl TreeSets {
    pub fn has(self, set: Id<TreeSet>) -> bool {
        self.0 & (1 << set.get()) != 0
    }

    pub fn only(set: Id<TreeSet>) -> Self {
        Self(1 << set.get())
    }

    pub fn iter(self) -> impl Iterator<Item = Id<TreeSet>> {
        (0..64).map(Id::new).filter(move |&set| self.has(set))
    }
}

/// Program-wide tables the executor reads; the rules themselves live in the plan.
pub(crate) struct Pipeline {
    pub(crate) registry: Registry,
    pub(crate) data: Vec<Vec<Vals>>,
    pub(crate) enclosing: Vec<u16>,
    pub(crate) roles: Vec<Roles>,
    pub(crate) index_count: usize,
    pub(crate) rows: Vec<RowShape>,
    pub(crate) settings: Vec<BTreeMap<String, DataSpec>>,
    pub(crate) hooks: Vec<Vec<Id<Entry>>>,
    pub(crate) mount: u16,
    pub(crate) parse: Budgeted,
    pub(crate) stubs: Option<StubSpec>,
    pub(crate) labels: std::sync::Arc<Labels>,
    pub(crate) guards: Vec<Vec<Match>>,
    pub(crate) guard_set: Option<Id<TreeSet>>,
}

impl Pipeline {
    pub(crate) fn setting(&self, rules: usize, name: &str) -> Option<&DataSpec> {
        self.settings.get(rules)?.get(name)
    }
}

pub struct Labels {
    pub(crate) functions: Box<[Box<str>]>,
}

impl Labels {
    pub fn function(&self, id: Id<Entry>) -> &str {
        &self.functions[id.index()]
    }
}

#[derive(Debug)]
pub(crate) struct Budgeted {
    pub(crate) label: &'static str,
    pub(crate) key: Option<String>,
}

pub(crate) struct Scratch {
    pub(crate) caps: Vec<Cap>,
    pub(crate) vals: Vec<Vals>,
}

impl Scratch {
    pub(crate) fn new(slots: usize) -> Self {
        Self {
            caps: Vec::new(),
            vals: vec![Vals::new(); slots],
        }
    }

    pub(crate) fn reset(&mut self, slots: usize) {
        if self.vals.len() < slots {
            self.vals.resize(slots, Vals::new());
        }
        self.vals.iter_mut().for_each(|v| v.clear());
    }
}
