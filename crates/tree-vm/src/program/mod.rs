pub(crate) mod compile;
pub(crate) mod counters;
mod dump;
pub(crate) mod expr;
pub(crate) mod host;
pub(crate) mod image;
pub(crate) mod load;
pub(crate) mod out;

use std::collections::{BTreeMap, HashMap};

use smallvec::SmallVec;

use crate::base::id::Id;
use crate::pattern::{self, Cap, Pat, Slots, Tpl};
use crate::program::expr::{Expr, IndexSpec};
use crate::program::host::Entry;
use crate::tree::Node;
use crate::tree::symbols::Symbols;
use crate::tree::value::Val;
use crate::tree::value::Vals;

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

/// The cycle heads a call read, as ids from `Run::head`, shared copy-on-write. A hit inside
/// a large cycle replays its whole set, so merging hashes ids rather than keys.
#[derive(Clone, Default)]
pub struct Reads(std::rc::Rc<rustc_hash::FxHashSet<u32>>);

impl Reads {
    pub(crate) fn insert(&mut self, head: u32) {
        if !self.0.contains(&head) {
            std::rc::Rc::make_mut(&mut self.0).insert(head);
        }
    }

    pub(crate) fn merge(&mut self, other: &Reads) {
        if std::rc::Rc::ptr_eq(&self.0, &other.0) || other.0.is_empty() {
            return;
        }
        if self.0.is_empty() {
            *self = other.clone();
            return;
        }
        for &head in other.0.iter() {
            self.insert(head);
        }
    }

    pub(crate) fn remove(&mut self, head: u32) -> bool {
        self.0.contains(&head) && std::rc::Rc::make_mut(&mut self.0).remove(&head)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
}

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

pub(crate) type Case = (Option<Match>, Option<Expr>, Expr);

pub(crate) struct Cases {
    pub(crate) items: Vec<Case>,
    groups: Vec<u16>,
    pub(crate) width: usize,
    pub(crate) stops: Vec<bool>,
    pub(crate) by_kind: HashMap<u16, Vec<u16>>,
    pub(crate) any: Vec<u16>,
    pub(crate) binds_kinds: bool,
}

impl Cases {
    pub(crate) fn new(items: Vec<(u16, Case)>, stops: Vec<bool>) -> Self {
        let (groups, items): (Vec<u16>, Vec<Case>) = items.into_iter().unzip();
        let mut by_kind: HashMap<u16, Vec<u16>> = HashMap::new();
        for (at, (m, _, _)) in items.iter().enumerate() {
            for &kind in m.as_ref().map_or(&[0][..], |m| &m.kinds) {
                by_kind.entry(kind).or_default().push(at as u16);
            }
        }
        let any = by_kind.remove(&0).unwrap_or_default();
        for list in by_kind.values_mut() {
            list.extend(&any);
            list.sort_unstable();
            list.dedup();
        }
        let binds_kinds = items
            .iter()
            .any(|(m, _, _)| m.as_ref().is_some_and(|m| pattern::binds_kinds(&m.pat)));
        Self {
            binds_kinds,
            width: groups.iter().max().map_or(0, |&g| usize::from(g) + 1),
            stops,
            items,
            groups,
            by_kind,
            any,
        }
    }

    pub(crate) fn group(&self, at: u16) -> u16 {
        self.groups[usize::from(at)]
    }

    pub(crate) fn calls(&self, f: &mut dyn FnMut(Id<Entry>)) {
        for (_, guard, value) in &self.items {
            if let Some(g) = guard {
                g.calls(f);
            }
            value.calls(f);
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

pub(crate) struct Pass {
    pub(crate) cases: Cases,
    pub(crate) slots: usize,
    pub(crate) templates: Vec<Template>,
    pub(crate) post: bool,
    pub(crate) repeat: bool,
    pub(crate) tag_keys: Vec<u32>,
    pub(crate) parses: bool,
}

#[derive(Debug)]
pub struct Def {
    pub(crate) name: Box<str>,
    pub(crate) cases: Cases,
    pub(crate) slots: usize,
    pub(crate) cache: Cache,
}

impl Def {
    pub(crate) fn key(&self, args: &[Vals]) -> SmallVec<[Val; 4]> {
        let mut key = SmallVec::new();
        for vals in args {
            key.push(Val::Sym(vals.len() as u32));
            key.extend_from_slice(vals);
        }
        key
    }

    pub(crate) fn calls(&self, f: &mut dyn FnMut(Id<Entry>)) {
        self.cases.calls(f);
    }
}

#[derive(Debug)]
pub(crate) struct Indexer {
    pub(crate) at: Match,
    pub(crate) id: Id<IndexSpec>,
    pub(crate) key: Expr,
    #[cfg_attr(
        not(feature = "profile"),
        expect(dead_code, reason = "only the profiler names indexes")
    )]
    pub(crate) label: Box<str>,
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

pub struct Phase {
    pub name: String,
    pub label: &'static str,
    pub budget: BudgetSpec,
    pub walks: TreeSets,
    pub reads: TreeSets,
    pub(crate) input: Id<crate::tree::symbols::TreeSet>,
    pub until_stable: bool,
    pub(crate) declared_builds: bool,
    pub(crate) modules: Vec<u8>,
    pub(crate) deps: Vec<u64>,
    pub(crate) shadows: Vec<HashMap<Id<Entry>, Id<Entry>>>,
    pub(crate) passes: Vec<Pass>,
    pub(crate) by_lang: Vec<Vec<u16>>,
    pub(crate) mounted_by_lang: Vec<Vec<u16>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeSets(pub u64);

impl TreeSets {
    pub fn has(self, set: Id<crate::tree::symbols::TreeSet>) -> bool {
        self.0 & (1 << set.get()) != 0
    }

    pub fn only(set: Id<crate::tree::symbols::TreeSet>) -> Self {
        Self(1 << set.get())
    }

    pub fn iter(self) -> impl Iterator<Item = Id<crate::tree::symbols::TreeSet>> {
        (0..64).map(Id::new).filter(move |&set| self.has(set))
    }
}

impl Phase {
    pub fn shared(&self) -> bool {
        self.walks.0 & self.reads.0 != 0
    }

    pub fn per_tree(&self) -> bool {
        self.walks == TreeSets::only(self.input) && self.reads == TreeSets::default()
    }

    pub(crate) fn passes(&self, rules: usize) -> impl Iterator<Item = &Pass> {
        self.by_lang
            .get(rules)
            .into_iter()
            .flatten()
            .map(|&at| &self.passes[usize::from(at)])
    }

    pub(crate) fn mounted_passes(&self, rules: usize) -> impl Iterator<Item = &Pass> {
        self.mounted_by_lang
            .get(rules)
            .into_iter()
            .flatten()
            .map(|&at| &self.passes[usize::from(at)])
    }

    pub fn builds(&self) -> bool {
        self.declared_builds
            || self
                .passes
                .iter()
                .any(|p| p.parses || !p.templates.is_empty())
    }
}

#[derive(Debug)]
pub struct Group {
    pub name: String,
    pub phases: std::ops::Range<usize>,
    pub max_passes: usize,
}

pub struct Pipeline {
    pub(crate) registry: crate::program::host::Registry,
    pub phases: Vec<Phase>,
    pub groups: Vec<Group>,
    pub(crate) data: Vec<Vec<Vals>>,
    pub(crate) defs: Vec<Def>,
    pub(crate) enclosing: Vec<u16>,
    pub(crate) roles: Vec<Roles>,
    pub(crate) indexers: Vec<Indexer>,
    pub(crate) index_count: usize,
    pub rows: Vec<RowShape>,
    pub(crate) settings: Vec<BTreeMap<String, DataSpec>>,
    pub(crate) hooks: Vec<Vec<Id<Entry>>>,
    pub(crate) mount: u16,
    pub(crate) parse: Budgeted,
    pub(crate) stubs: Option<StubSpec>,
    pub(crate) labels: std::sync::Arc<Labels>,
    pub(crate) guards: Vec<Vec<Match>>,
    pub(crate) guard_set: Option<Id<crate::tree::symbols::TreeSet>>,
}

pub struct Labels {
    pub(crate) functions: Box<[Box<str>]>,
    #[cfg(feature = "profile")]
    pub(crate) indexes: Box<[Box<str>]>,
}

impl Labels {
    pub(crate) fn functions(
        registry: &crate::program::host::Registry,
        defs: &[Def],
    ) -> Box<[Box<str>]> {
        let modules = registry
            .table
            .iter()
            .map(|f| format!("{}.{}", registry.module(f.slot).name, f.name).into());
        modules.chain(defs.iter().map(|d| d.name.clone())).collect()
    }

    #[cfg(feature = "profile")]
    pub(crate) fn indexes(indexers: &[Indexer]) -> Box<[Box<str>]> {
        let len = indexers.iter().map(|i| i.id.index() + 1).max().unwrap_or(0);
        let mut indexes = vec![Box::<str>::default(); len];
        for i in indexers.iter().rev() {
            indexes[i.id.index()] = i.label.clone();
        }
        indexes.into()
    }

    pub fn function(&self, id: Id<Entry>) -> &str {
        &self.functions[id.index()]
    }

    #[cfg(feature = "profile")]
    pub fn index(&self, id: Id<IndexSpec>) -> &str {
        self.indexes.get(id.index()).map_or("", |s| s)
    }
}

#[derive(Debug)]
pub(crate) struct Budgeted {
    pub(crate) label: &'static str,
    pub(crate) key: Option<String>,
}

impl Pipeline {
    pub fn setting(&self, rules: usize, name: &str) -> Option<&DataSpec> {
        self.settings.get(rules)?.get(name)
    }

    pub fn group_at(&self, phase: usize) -> Option<&Group> {
        self.groups.iter().find(|g| g.phases.start == phase)
    }

    pub fn split(&self) -> (&[Phase], &[Phase]) {
        let grouped = self.groups.iter().map(|g| g.phases.start);
        let at = self
            .phases
            .iter()
            .position(|p| !p.per_tree())
            .into_iter()
            .chain(grouped)
            .min()
            .unwrap_or(self.phases.len());
        self.phases.split_at(at)
    }
}

pub(crate) struct Scratch {
    pub(crate) caps: Vec<Cap>,
    pub(crate) vals: Vec<Vals>,
}

impl Scratch {
    pub(crate) fn reset(&mut self, slots: usize) {
        if self.vals.len() < slots {
            self.vals.resize(slots, Vals::new());
        }
        self.vals.iter_mut().for_each(|v| v.clear());
    }

    pub(crate) fn new(slots: usize) -> Self {
        Self {
            caps: Vec::new(),
            vals: vec![Vals::new(); slots],
        }
    }
}
