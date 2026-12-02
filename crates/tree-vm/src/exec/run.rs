use std::any::Any;
use std::cell::{Cell, OnceCell};
use std::collections::VecDeque;
use std::sync::OnceLock;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::observe::{Event, Observed};
use crate::plan::{At, Body, Plan, Resource};
use crate::program::counters::Counts;
use crate::program::expr::IndexSpec;
use crate::program::host::{Arg, Entry};
use crate::program::image::Image;
use crate::program::out::{Out, WHOLE};
use crate::program::{Key, Phase, Scratch};
use crate::sentinel::Meter;
use crate::tree::graph::{End, Graph};
use crate::tree::symbols::TreeSet;
use crate::tree::value::{Loc, Val, Vals};
use crate::tree::{EdgeKind, GroupIds, IndexCache, Node, Piece, Tree, Trees};
use crate::vm::cx::Hooks;

struct Lazy<K, V>(Box<[OnceLock<FxHashMap<K, V>>]>);

impl<K, V> Lazy<K, V> {
    fn new(slots: usize) -> Self {
        Self((0..slots).map(|_| OnceLock::new()).collect())
    }

    fn get(&self, at: usize, build: impl FnOnce() -> FxHashMap<K, V>) -> &FxHashMap<K, V> {
        self.0[at].get_or_init(build)
    }
}

pub(crate) struct Indexes {
    building: IndexCache,
    rules: Vec<usize>,
    budget: Meter,
    set_index: Lazy<u32, Vec<Loc>>,
    tails: Lazy<u32, Vec<u32>>,
}

impl Indexes {
    pub(crate) fn new(image: &Image, rules: Vec<usize>, budget: &Meter) -> Self {
        let slots = image.pipeline.index_count * image.declared.tree_sets.len();
        Self {
            building: IndexCache::default(),
            rules,
            budget: budget.clone(),
            set_index: Lazy::new(slots),
            tails: Lazy::new(slots),
        }
    }
}

pub(crate) struct Memo {
    pub(crate) vals: Vals,
    pub(crate) deps: u64,
    pub(crate) stamp: u64,
    pub(crate) within: Option<(u64, Vec<Key>)>,
    pub(crate) hit: Cell<bool>,
}

impl Memo {
    pub(crate) fn fresh(&self, epochs: &[u64], round: u64) -> bool {
        stamp(epochs, self.deps) == self.stamp
            && self.within.as_ref().is_none_or(|(r, _)| *r == round)
    }
}

#[derive(Default)]
pub(crate) struct Table {
    pub(crate) entries: FxHashMap<Key, Memo>,
    pub(crate) open: FxHashMap<Key, Vals>,
    pub(crate) swept: usize,
    clocks: FxHashMap<Id<Entry>, VecDeque<Key>>,
}

impl Table {
    pub(crate) fn remove(&mut self, key: &Key) {
        self.entries.remove(key);
        self.swept = self.swept.min(self.entries.len());
    }

    pub(crate) fn bound(&mut self, key: Key, bound: u32) {
        let clock = self.clocks.entry(key.0).or_default();
        clock.push_back(key);
        while clock.len() > bound as usize {
            let Some(key) = clock.pop_front() else { break };
            match self.entries.get(&key) {
                Some(memo) if memo.hit.get() => {
                    memo.hit.set(false);
                    clock.push_back(key);
                }
                Some(_) => {
                    self.entries.remove(&key);
                }
                None => {}
            }
        }
        self.swept = self.swept.min(self.entries.len());
    }
}

pub(crate) struct Resources {
    pub(crate) epochs: Box<[u64]>,
    pub(crate) states: Box<[Box<dyn Any>]>,
    pub(crate) started: u64,
    pub(crate) memo: Table,
    pub(crate) cycle_reads: FxHashSet<Key>,
    pub(crate) reinvoking: FxHashSet<Key>,
    pub(crate) round: u64,
    pub(crate) written: u64,
    pub(crate) used: u64,
    pub(crate) scopes: FxHashMap<Loc, Option<Loc>>,
    pub(crate) groups: OnceCell<GroupIds>,
    pub(crate) indexes_dirty: bool,
    pub(crate) counts: Vec<Counts>,
    pub(crate) fires: u64,
}

impl Resources {
    pub(crate) fn new(hooks: &[Hooks]) -> Self {
        Self {
            epochs: vec![0; hooks.len()].into(),
            states: hooks.iter().map(|m| (m.state)()).collect(),
            started: 0,
            memo: Table::default(),
            cycle_reads: FxHashSet::default(),
            reinvoking: FxHashSet::default(),
            round: 0,
            written: 0,
            used: 0,
            scopes: FxHashMap::default(),
            groups: OnceCell::new(),
            indexes_dirty: false,
            counts: Vec::new(),
            fires: 0,
        }
    }

    pub(crate) fn dirty(
        &mut self,
        plan: &Plan,
        hooks: &[Hooks],
        o: &Observed,
        at: At,
        structural: bool,
    ) {
        for &d in plan.derived_from(at) {
            let Body::Resource(r) = plan.node(d).body else {
                continue;
            };
            match r {
                Resource::State(_) if !structural => continue,
                Resource::State(slot) => {
                    let slot = usize::from(slot);
                    self.states[slot] = (hooks[slot].state)();
                    self.started &= !(1 << slot);
                    self.epochs[slot] += 1;
                }
                Resource::Index { .. } => {
                    self.indexes_dirty = true;
                    self.scopes.clear();
                    self.groups = OnceCell::new();
                }
                Resource::Memo(_) => {
                    self.memo = Table::default();
                    self.cycle_reads.clear();
                    self.round = 0;
                }
                Resource::Tree | Resource::Out(_) => {}
            }
            #[cfg(feature = "profile")]
            o.on(Event::Dirty {
                resource: d,
                cause: at,
            });
            #[cfg(not(feature = "profile"))]
            let _ = o;
            self.dirty(plan, hooks, o, d, structural);
        }
    }
}

pub(crate) struct Reading<'t> {
    pub(crate) trees: Trees<'t>,
    pub(crate) ti: Id<Tree>,
    pub(crate) rules: usize,
    pub(crate) graph: Option<&'t Graph>,
    pub(crate) indexes: Option<&'t Indexes>,
    pub(crate) meter: &'t Meter,
}

pub struct Run<'t> {
    pub(crate) input: Reading<'t>,
    pub(crate) phase: &'t Phase,
    pub(crate) image: &'t Image,
    pub(crate) plan: &'t Plan,
    pub(crate) hooks: &'t [Hooks],
    pub(crate) observer: &'t Observed,
    pub(crate) graph_reads: Vec<End>,
    pub(crate) out: Out,
    pub(crate) res: Resources,
    pub(crate) scratch: Vec<Scratch>,
}

pub(crate) struct Ctx<'t> {
    pub(crate) phase: &'t Phase,
    pub(crate) image: &'t Image,
    pub(crate) plan: &'t Plan,
    pub(crate) hooks: &'t [Hooks],
    pub(crate) observer: &'t Observed,
}

impl Clone for Ctx<'_> {
    fn clone(&self) -> Self {
        *self
    }
}

impl Copy for Ctx<'_> {}

impl<'t> Run<'t> {
    pub(crate) fn new(input: Reading<'t>, cx: Ctx<'t>, res: Resources) -> Self {
        Self {
            input,
            phase: cx.phase,
            image: cx.image,
            plan: cx.plan,
            hooks: cx.hooks,
            observer: cx.observer,
            graph_reads: Vec::new(),
            out: Out::default(),
            res,
            scratch: Vec::new(),
        }
    }

    fn ctx(&self) -> Ctx<'t> {
        Ctx {
            phase: self.phase,
            image: self.image,
            plan: self.plan,
            hooks: self.hooks,
            observer: self.observer,
        }
    }

    pub(crate) fn group_ids(&self) -> GroupIds {
        self.res
            .groups
            .get_or_init(|| {
                let ti = self.input.ti;
                let root = self
                    .cursor(Loc {
                        ti,
                        node: Id::new(0),
                    })
                    .host_root();
                GroupIds::new(ti, root)
            })
            .clone()
    }

    pub(crate) fn on(&self, e: Event<'_>) {
        self.observer.on(e);
    }

    pub(crate) fn count(&mut self, id: Id<Entry>, f: fn(&mut Counts)) {
        crate::program::counters::count(&mut self.res.counts, id, f);
    }

    pub(crate) fn registry(&self) -> &'t crate::program::host::Registry {
        &self.image.pipeline.registry
    }

    pub(crate) fn shadow(&self, id: Id<Entry>) -> Id<Entry> {
        self.phase.shadows[self.input.rules]
            .get(&id)
            .copied()
            .unwrap_or(id)
    }

    pub(crate) fn symbols(&self) -> &'t crate::tree::symbols::Symbols {
        &self.image.symbols
    }

    pub(crate) fn text_of(&self, val: Val) -> Option<u32> {
        match val {
            Val::Sym(sym) => Some(sym),
            Val::Node(loc) | Val::Type(loc) => Some(self.sym_at(loc)).filter(|&s| s != 0),
            _ => None,
        }
    }

    fn sym_at(&self, loc: Loc) -> u32 {
        self.input
            .trees
            .get(loc.ti)
            .sym_of(loc.node, self.symbols())
    }

    pub(crate) fn cursor(&self, at: Loc) -> Node<'t> {
        Node::new(self.input.trees, at.ti, at.node).metered(self.input.meter)
    }

    pub(crate) fn key(&self, id: Id<Entry>, f: &Entry, args: &[Vals]) -> Key {
        let mut key = SmallVec::new();
        for (at, arg) in args.iter().enumerate() {
            if matches!(f.arg(at), Arg::Set | Arg::Rest) {
                key.push(Val::Sym(arg.len() as u32));
            }
            key.extend_from_slice(arg);
        }
        (id, key)
    }

    pub(crate) fn sweep(&mut self) {
        let res = &mut self.res;
        let table = &mut res.memo;
        if table.entries.len() < 1024 || table.entries.len() < 2 * table.swept {
            return;
        }
        let (epochs, round) = (&res.epochs, res.round);
        table.entries.retain(|_, memo| memo.fresh(epochs, round));
        table.swept = table.entries.len();
    }

    pub(crate) fn start(&mut self, slot: u8) {
        if self.res.started & (1 << slot) != 0 {
            return;
        }
        self.res.started |= 1 << slot;
        let hooks = self.hooks;
        (hooks[usize::from(slot)].start)(self, slot, Id::new(0));
    }

    pub(crate) fn finish(&mut self) {
        let hooks = self.hooks;
        for slot in (0..hooks.len() as u8).rev() {
            if self.res.started & (1 << slot) != 0 {
                (hooks[usize::from(slot)].finish)(self, slot);
            }
        }
    }

    pub(crate) fn edge_targets(
        &mut self,
        kind: EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t> {
        self.graph_reads.push((kind, from.ti, from.node));
        let (all, keyed): (&[Loc], &[(Loc, Loc)]) = match (self.input.graph, key) {
            (None, _) => (&[], &[]),
            (Some(g), None) => (g.targets(kind, from), &[]),
            (Some(g), Some(slot)) => (&[], g.by_attribute(usize::from(slot), kind, from)),
        };
        all.iter().copied().chain(keyed.iter().map(|&(_, to)| to))
    }

    pub(crate) fn piece(&self, ti: Id<Tree>, id: Id<IndexSpec>) -> Option<(Id<Tree>, &'t Piece)> {
        let ix = self.input.indexes?;
        let trees = self.input.trees;
        let ti = Id::new(ti.get() - trees.get(ti).mount.map_or(0, |m| m.pos));
        let cache = trees.indexes(ti).unwrap_or(&ix.building);
        let piece = cache.piece(self.image.pipeline.index_count, id.index(), || {
            let meter = ix.budget.clone();
            let input = Reading {
                trees,
                ti,
                rules: ix.rules[ti.index()],
                graph: None,
                indexes: None,
                meter: &meter,
            };
            let mut run = Run::new(input, self.ctx(), Resources::new(self.hooks));
            let root = run.cursor(Loc {
                ti,
                node: Id::new(0),
            });
            crate::exec::ops::piece(&mut run, root, id)
        });
        Some((ti, piece))
    }

    pub(crate) fn set_index(
        &self,
        set: Id<TreeSet>,
        id: Id<IndexSpec>,
    ) -> Option<&'t FxHashMap<u32, Vec<Loc>>> {
        let ix = self.input.indexes?;
        let at = set.index() * self.image.pipeline.index_count + id.index();
        Some(ix.set_index.get(at, || {
            let trees = self.input.trees;
            let mut map: FxHashMap<u32, Vec<Loc>> = FxHashMap::default();
            for ti in trees.range(set).map(Id::new) {
                if trees.get(ti).mount.is_some() {
                    continue;
                }
                let Some((_, piece)) = self.piece(ti, id) else {
                    continue;
                };
                for (&(anchor, key), nodes) in piece {
                    if anchor == (WHOLE, Id::new(WHOLE)) {
                        map.entry(key)
                            .or_default()
                            .extend(nodes.iter().map(|&(pos, node)| Loc {
                                ti: Id::new(ti.get() + pos),
                                node,
                            }));
                    }
                }
            }
            map
        }))
    }

    pub(crate) fn tails(
        &self,
        set: Id<TreeSet>,
        id: Id<IndexSpec>,
    ) -> Option<&'t FxHashMap<u32, Vec<u32>>> {
        let ix = self.input.indexes?;
        let at = set.index() * self.image.pipeline.index_count + id.index();
        Some(ix.tails.get(at, || {
            let syms = &self.image.symbols.syms;
            let mut keys: Vec<u32> = self
                .set_index(set, id)
                .into_iter()
                .flat_map(|m| m.keys().copied())
                .collect();
            keys.sort_unstable();
            let mut map: FxHashMap<u32, Vec<u32>> = FxHashMap::default();
            for key in keys {
                let text = syms.name(key).to_string();
                for (at, _) in text.match_indices('/') {
                    let lead = syms.intern(&text[..at]);
                    map.entry(syms.intern(&text[at + 1..]))
                        .or_default()
                        .push(lead);
                }
            }
            map
        }))
    }

    pub(crate) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        let kinds = &self.image.pipeline.enclosing;
        let mut path = Vec::new();
        let mut c = self.cursor(at);
        let found = loop {
            if let Some(&known) = self.res.scopes.get(&Loc::from(c)) {
                break known;
            }
            path.push(Loc::from(c));
            match c.parent() {
                None => break None,
                Some(p) if kinds.contains(&p.kind()) || p.parent().is_none() => {
                    break Some(Loc::from(p));
                }
                Some(p) => c = p,
            }
        };
        for node in path {
            self.res.scopes.insert(node, found);
        }
        found
    }
}

pub(crate) fn stamp(epochs: &[u64], mut deps: u64) -> u64 {
    let mut sum = 0;
    while deps != 0 {
        sum += epochs[deps.trailing_zeros() as usize];
        deps &= deps - 1;
    }
    sum
}
