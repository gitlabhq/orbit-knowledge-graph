//! A compiled pipeline: phases of passes, each pass ordered cases whose
//! values are expressions, and the definitions those expressions call.

use std::collections::{BTreeMap, HashMap};

use smallvec::SmallVec;

use super::expr::{Expr, IndexSpec};
use super::pattern::{self, Cap, Pat, Slots, Tpl};
use super::spec::DataSpec;
use super::{Cursor, Entry, Id, Run, Val, Vals};
use crate::intern::Symbols;

/// The budgets of a phase, by `Limits` field name: one per tree, and one for
/// the whole scope.
#[derive(serde::Deserialize, Default, Clone)]
#[serde(deny_unknown_fields)]
pub struct BudgetSpec {
    pub label: Option<String>,
    pub tree: Option<String>,
    pub scope: Option<String>,
}

/// A pattern anchored at some node kinds, for one scope or all.
pub(crate) struct Match {
    #[cfg_attr(
        not(feature = "profile"),
        expect(dead_code, reason = "only the profile feature reads it")
    )]
    pub(super) src: Box<str>,
    pub(super) pat: Pat,
    pub(super) depth: u8,
    pub(super) kinds: Vec<u16>,
    pub(super) slots: Slots,
    pub(super) owner: Option<u8>,
    pub(super) edge: Option<(crate::tree::EdgeKind, Option<u8>)>,
}

impl Match {
    /// Whether the pattern matches at `c`, filling `caps` with its captures.
    pub(super) fn capture(
        &self,
        symbols: &Symbols,
        c: Cursor<'_>,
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

/// A case: its match (none for `_`, which takes any value), guard and value.
pub(super) type Case = (Option<Match>, Option<Expr>, Expr);

/// Ordered cases, each anchored at some node kinds or at any. `by_kind`
/// lists, per kind, the cases a node of that kind tries in order: the kind's
/// own merged with `any`, the cases for every kind. At a node, each group's
/// first case that holds fires, and a stopping case ends the node.
pub(crate) struct Cases {
    pub(super) items: Vec<Case>,
    groups: Vec<u16>,
    pub(super) width: usize,
    pub(super) stops: Vec<bool>,
    pub(super) by_kind: HashMap<u16, Vec<u16>>,
    pub(super) any: Vec<u16>,
    /// Whether a case's pattern takes a kind from a parameter.
    pub(super) binds_kinds: bool,
}

impl Cases {
    /// Cases in their groups, in order; `stops` marks the stopping ones.
    pub(super) fn new(items: Vec<(u16, Case)>, stops: Vec<bool>) -> Self {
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

    pub(super) fn group(&self, at: u16) -> u16 {
        self.groups[usize::from(at)]
    }

    /// Whether a node of `kind` has any case to try.
    pub(super) fn tries(&self, kind: u16) -> bool {
        !self.by_kind.get(&kind).unwrap_or(&self.any).is_empty()
    }

    pub(super) fn calls(&self, f: &mut dyn FnMut(Id<Entry>)) {
        for (_, guard, value) in &self.items {
            if let Some(g) = guard {
                g.calls(f);
            }
            value.calls(f);
        }
    }
}

/// A tree a case builds once it fires, with its case's captures: in place
/// of the node, or appended under it. The `build` op that writes it gives the
/// tag values, then the template's texts. Tags go on the built node, or on
/// the first node of `tag_on`'s kind under it.
pub(super) struct Template {
    pub(super) case: u16,
    pub(super) tpl: Tpl<Expr>,
    pub(super) replace: bool,
    pub(super) unique: Option<(Pat, u8, u16, usize)>,
    pub(super) tags: Vec<u32>,
    pub(super) tag_on: Option<u16>,
}

/// One walk over a tree: the cases fired at each node, in source order or
/// children first. A repeating pass reruns until it replaces nothing.
pub(super) struct Pass {
    pub(super) cases: Cases,
    pub(super) slots: usize,
    pub(super) templates: Vec<Template>,
    pub(super) post: bool,
    pub(super) repeat: bool,
    /// Every tag key the pass can set.
    pub(super) tag_keys: Vec<u32>,
    /// Whether a rule of the pass parses text into a mounted tree.
    pub(super) parses: bool,
}

/// A named set of cases, tried in order on each value of its first argument,
/// the first case whose pattern and guard match giving the value; a plain
/// expression is one case that always matches.
pub struct Def {
    #[cfg_attr(
        not(feature = "profile"),
        expect(dead_code, reason = "only the profile feature reads it")
    )]
    pub(super) name: Box<str>,
    pub(super) cases: Cases,
    pub(super) slots: usize,
    pub(super) cache: super::spec::Cache,
}

impl Def {
    pub(super) fn key(&self, args: &[Vals]) -> SmallVec<[Val; 4]> {
        let mut key = SmallVec::new();
        for vals in args {
            key.push(Val::Sym(vals.len() as u32));
            key.extend_from_slice(vals);
        }
        key
    }

    pub(super) fn calls(&self, f: &mut dyn FnMut(Id<Entry>)) {
        self.cases.calls(f);
    }
}

/// A declared index compiled for one scope, or for all.
pub(super) struct Indexer {
    pub(super) at: Match,
    pub(super) id: Id<IndexSpec>,
    pub(super) key: Expr,
    /// The declared pattern and key, as written.
    #[cfg_attr(
        not(feature = "profile"),
        expect(dead_code, reason = "only the profiler names indexes")
    )]
    pub(super) label: Box<str>,
}

/// A row shape: its name and the names of the values a row carries, in
/// order. What a row means is the sink's business.
#[derive(Clone)]
pub struct RowShape {
    pub name: String,
    pub values: Vec<String>,
}

/// A module's roles, resolved to ids.
#[derive(Clone, Default)]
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
    pub(super) input: Id<crate::intern::TreeSet>,
    /// Reruns over the trees until its edges stop changing.
    pub until_stable: bool,
    pub(super) modules: Vec<u8>,
    pub(super) data: Vec<Vec<Vals>>,
    /// Every definition, compiled once for the pipeline and shared.
    pub(super) defs: std::sync::Arc<[Def]>,
    /// Per function: the module states it can read through its calls and shadows.
    pub(super) deps: Vec<u64>,
    /// Per scope, then for trees of no scope: the function each call runs
    /// in place of the one it names.
    pub(super) shadows: Vec<HashMap<Id<Entry>, Id<Entry>>>,
    pub(super) enclosing: Vec<u16>,
    pub(super) roles: Vec<Roles>,
    pub(super) indexers: std::sync::Arc<[Indexer]>,
    pub(super) passes: Vec<Pass>,
    /// Per scope: its passes, in order.
    pub(super) by_lang: Vec<Vec<u16>>,
    /// Per scope: the passes it runs over the trees mounted in its trees,
    /// before each tree's own.
    pub(super) mounted_by_lang: Vec<Vec<u16>>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeSets(pub u64);

impl TreeSets {
    pub fn has(self, set: Id<crate::intern::TreeSet>) -> bool {
        self.0 & (1 << set.get()) != 0
    }

    pub fn only(set: Id<crate::intern::TreeSet>) -> Self {
        Self(1 << set.get())
    }

    pub fn iter(self) -> impl Iterator<Item = Id<crate::intern::TreeSet>> {
        (0..64).map(Id::new).filter(move |&set| self.has(set))
    }

    fn meets(self, other: TreeSets) -> bool {
        self.0 & other.0 != 0
    }
}

impl Phase {
    #[cfg_attr(
        not(feature = "profile"),
        expect(dead_code, reason = "only the profiler names indexes")
    )]
    pub(super) fn index_label(&self, id: Id<IndexSpec>) -> &str {
        self.indexers
            .iter()
            .find(|i| i.id == id)
            .map_or("", |i| &i.label)
    }

    pub fn shared(&self) -> bool {
        self.walks.meets(self.reads)
    }

    pub fn per_tree(&self) -> bool {
        self.walks == TreeSets::only(self.input) && self.reads == TreeSets::default()
    }

    pub(super) fn passes(&self, rules: usize) -> impl Iterator<Item = &Pass> {
        self.by_lang
            .get(rules)
            .into_iter()
            .flatten()
            .map(|&at| &self.passes[usize::from(at)])
    }

    pub(super) fn mounted_passes(&self, rules: usize) -> impl Iterator<Item = &Pass> {
        self.mounted_by_lang
            .get(rules)
            .into_iter()
            .flatten()
            .map(|&at| &self.passes[usize::from(at)])
    }

    /// Whether the phase builds or mounts trees, so it runs before they freeze.
    pub fn builds(&self) -> bool {
        self.passes
            .iter()
            .any(|p| p.parses || !p.templates.is_empty())
    }
}

pub struct Group {
    pub name: String,
    pub phases: std::ops::Range<usize>,
}

pub struct Pipeline {
    pub(crate) registry: crate::host::Registry,
    pub phases: Vec<Phase>,
    pub groups: Vec<Group>,
    /// The number of declared indexes, the same for every phase.
    pub(super) index_count: usize,
    pub rows: Vec<RowShape>,
    pub(super) settings: Vec<BTreeMap<String, DataSpec>>,
    /// Per module: the definitions its `DEFS` name.
    pub(super) hooks: Vec<Vec<Id<Entry>>>,
    /// The kind of the leaf a mounted tree hangs from, bound to core's `mount` role.
    pub(crate) mount: u16,
}

impl Pipeline {
    /// A scope's setting as written: its own value, or the shared default.
    pub fn setting(&self, rules: usize, name: &str) -> Option<&DataSpec> {
        self.settings.get(rules)?.get(name)
    }

    /// Where `phases` stop building trees: the trees freeze before that phase.
    pub fn frozen(phases: &[Phase]) -> usize {
        phases
            .iter()
            .position(|p| !p.builds())
            .unwrap_or(phases.len())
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

/// A case's captures, and the slot values the rules read them as.
pub(super) struct Scratch {
    caps: Vec<Cap>,
    pub(super) vals: Vec<Vals>,
}

impl Scratch {
    /// Ready for `slots` captures, every one empty, keeping its buffers.
    pub(super) fn reset(&mut self, slots: usize) {
        if self.vals.len() < slots {
            self.vals.resize(slots, Vals::new());
        }
        self.vals.iter_mut().for_each(|v| v.clear());
    }

    pub(super) fn new(slots: usize) -> Self {
        Self {
            caps: Vec::new(),
            vals: vec![Vals::new(); slots],
        }
    }

    /// Whether `at` matches at `c`; slot 0 holds `c`, and each capture slot
    /// the captured nodes its kind test admits.
    pub(super) fn matches(
        &mut self,
        run: &Run<'_>,
        at: &Match,
        c: Cursor<'_>,
        bound: &[(u16, u16)],
    ) -> bool {
        if at.owner.is_some_and(|l| usize::from(l) != run.input.rules)
            || !at.capture(run.symbols(), c, &mut self.caps, bound)
        {
            return false;
        }
        let n = at.slots.len();
        if self.vals.len() < n {
            self.vals.resize(n, Vals::new());
        }
        self.vals[0] = SmallVec::from_elem(Val::Node(c.into()), 1);
        for slot in 1..n {
            let filter = at.slots.filter(slot as u16);
            self.vals[slot] = self.caps[slot]
                .iter()
                .copied()
                .filter(|l| filter.admits(c.jump(l.ti, l.node).kind()))
                .map(Val::Node)
                .collect();
        }
        true
    }
}
