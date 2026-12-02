use std::{any::Any, cell::Cell, collections::VecDeque};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use super::observe::{Event, Site};
use super::*;
use crate::Id;
use crate::sentinel::{Killed, Meter, Sentinel};
use crate::state::Writes;
use crate::tree::{Building, Edge, Node, Tree};

pub const WHOLE: u32 = u32::MAX;

pub struct Indexed<'t> {
    building: crate::tree::IndexCache,
    pub(super) phase: &'t Phase,
    pub(super) trees: Trees<'t>,
    pub(super) engine: &'t Engine,
    pub(super) budget: &'t Sentinel,
    pub(super) set_index: Box<[std::sync::OnceLock<FxHashMap<u32, Vec<Loc>>>]>,
    tails: Box<[std::sync::OnceLock<FxHashMap<u32, Vec<u32>>>]>,
}

impl<'t> Indexed<'t> {
    pub(super) fn new(
        phase: &'t Phase,
        trees: Trees<'t>,
        engine: &'t Engine,
        budget: &'t Sentinel,
    ) -> Self {
        Self {
            building: Default::default(),
            phase,
            trees,
            engine,
            budget,
            set_index: (0..engine.pipeline.index_count * engine.symbols.tree_sets().len())
                .map(|_| std::sync::OnceLock::new())
                .collect(),
            tails: (0..engine.pipeline.index_count * engine.symbols.tree_sets().len())
                .map(|_| std::sync::OnceLock::new())
                .collect(),
        }
    }

    pub(super) fn piece(
        &self,
        ti: Id<Tree>,
        id: crate::Id<crate::expr::IndexSpec>,
    ) -> (Id<Tree>, &crate::tree::Piece) {
        let (trees, engine, phase, budget) = (self.trees, self.engine, self.phase, self.budget);
        let ti = Id::new(ti.get() - trees.get(ti).mount.map_or(0, |m| m.pos));
        let piece = trees.indexes(ti).unwrap_or(&self.building).piece(
            engine.pipeline.index_count,
            id.index(),
            || {
                let meter = Meter::new(budget, budget);
                let input = Reading {
                    trees,
                    ti,
                    rules: engine.rules_of(trees, ti),
                    graph: None,
                    indexed: None,
                    meter: &meter,
                };
                let mut run = Run::new(input, phase, engine);
                let root = run.cursor(Loc {
                    ti,
                    node: Id::new(0),
                });
                walk::piece(phase, &mut run, root, id)
            },
        );
        (ti, piece)
    }

    pub(super) fn set_index(
        &self,
        set: Id<crate::intern::TreeSet>,
        id: crate::Id<crate::expr::IndexSpec>,
    ) -> &FxHashMap<u32, Vec<Loc>> {
        self.set_index[set.index() * self.engine.pipeline.index_count + id.index()].get_or_init(
            || {
                let mut map: FxHashMap<u32, Vec<Loc>> = FxHashMap::default();
                for ti in self.trees.range(set).map(Id::new) {
                    if self.trees.get(ti).mount.is_some() {
                        continue;
                    }
                    for (&(anchor, key), nodes) in self.piece(ti, id).1 {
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
            },
        )
    }

    pub(super) fn tails(
        &self,
        set: Id<crate::intern::TreeSet>,
        id: crate::Id<crate::expr::IndexSpec>,
    ) -> &FxHashMap<u32, Vec<u32>> {
        self.tails[set.index() * self.engine.pipeline.index_count + id.index()].get_or_init(|| {
            let syms = &self.engine.symbols.syms;
            let mut keys: Vec<u32> = self.set_index(set, id).keys().copied().collect();
            keys.sort_unstable();
            let mut map: FxHashMap<u32, Vec<u32>> = FxHashMap::default();
            for key in keys {
                let text = syms.resolve(key).to_string();
                for (at, _) in text.match_indices('/') {
                    let lead = syms.intern(&text[..at]);
                    map.entry(syms.intern(&text[at + 1..]))
                        .or_default()
                        .push(lead);
                }
            }
            map
        })
    }
}

pub(super) const SLOTS: usize = 64;

pub(crate) type Key = (Id<Entry>, SmallVec<[Val; 4]>);

pub(super) const MAX_FIXPOINT_ROUNDS: u32 = 64;

pub(crate) enum Memo {
    Done {
        vals: Vals,
        deps: u64,
        stamp: u64,
        within: Option<(u64, Vec<Key>)>,
        #[cfg_attr(
            not(feature = "profile"),
            expect(dead_code, reason = "only the profile feature reads events")
        )]
        capped: bool,
        hit: Cell<bool>,
    },
}

impl Memo {
    pub(super) fn fresh(&self, epochs: &[u64], round: u64) -> bool {
        match self {
            Memo::Done {
                deps,
                stamp: at,
                within,
                ..
            } => stamp(epochs, *deps) == *at && within.as_ref().is_none_or(|(r, _)| *r == round),
        }
    }
}

#[derive(Default)]
pub(crate) struct Table {
    pub(super) entries: FxHashMap<Key, Memo>,
    pub(super) open: FxHashMap<Key, Vals>,
    pub(super) swept: usize,
    clocks: FxHashMap<Id<Entry>, VecDeque<Key>>,
}

impl Table {
    pub(super) fn remove(&mut self, key: &Key) {
        self.entries.remove(key);
        self.swept = self.swept.min(self.entries.len());
    }

    pub(super) fn bound(&mut self, key: Key, bound: u32) {
        let clock = self.clocks.entry(key.0).or_default();
        clock.push_back(key);
        while clock.len() > bound as usize {
            let Some(key) = clock.pop_front() else { break };
            match self.entries.get(&key) {
                Some(Memo::Done { hit, .. }) if hit.get() => {
                    hit.set(false);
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

pub(super) struct Reading<'t> {
    pub(super) trees: Trees<'t>,
    pub(super) ti: Id<Tree>,
    pub(super) rules: usize,
    pub(super) graph: Option<&'t Graph>,
    pub(super) indexed: Option<&'t Indexed<'t>>,
    pub(super) meter: &'t Meter<'t>,
}

#[derive(Clone)]
pub struct Row {
    pub shape: Id<crate::RowShape>,
    pub at: Loc,
    pub values: Box<[Option<Val>]>,
}

#[derive(Default)]
pub struct Out {
    pub edges: Vec<Edge>,
    pub rows: Vec<Row>,
    pub counters: crate::Counters,
    pub(super) writes: Writes<Building>,
}

impl Out {
    pub fn extend(&mut self, from: Out) {
        self.edges.extend(from.edges);
        self.rows.extend(from.rows);
        self.counters.add(&from.counters);
    }
}

pub struct Run<'t> {
    pub(super) input: Reading<'t>,
    pub(super) phase: &'t Phase,
    pub(super) engine: &'t Engine,
    pub(super) graph_reads: std::cell::RefCell<Vec<super::graph::End>>,
    pub(super) out: Out,
    pub(super) states: Box<[Box<dyn Any>]>,
    pub(super) epochs: Box<[u64]>,
    pub(super) written: u64,
    pub(super) used: u64,
    pub(super) memo: Table,
    pub(super) cycle_reads: FxHashSet<Key>,
    pub(super) reinvoking: FxHashSet<Key>,
    pub(super) round: u64,
    pub(super) scratch: Vec<program::Scratch>,
    pub(super) scopes: FxHashMap<Loc, Option<Loc>>,
    pub(super) group_order: std::cell::OnceCell<GroupIds>,
    counts: std::cell::RefCell<Vec<crate::Counts>>,
    fires: std::cell::Cell<u64>,
}

#[derive(Clone)]
pub struct GroupIds {
    ti: Id<Tree>,
    order: Option<std::rc::Rc<Order>>,
}

struct Order {
    locs: Vec<Loc>,
    ids: FxHashMap<Loc, u32>,
}

impl GroupIds {
    pub fn id(&self, c: crate::tree::Cursor<'_>) -> u32 {
        match &self.order {
            Some(order) => order.ids[&Loc::from(c)],
            None => c.index().get(),
        }
    }

    pub fn loc(&self, id: u32) -> Loc {
        match &self.order {
            Some(order) => order.locs[id as usize],
            None => Loc {
                ti: self.ti,
                node: Id::new(id),
            },
        }
    }
}

impl<'t> Run<'t> {
    pub(super) fn new(input: Reading<'t>, phase: &'t Phase, engine: &'t Engine) -> Self {
        let registry = &engine.pipeline.registry;
        engine.on(Event::RunStart);
        Self {
            input,
            phase,
            engine,
            graph_reads: Default::default(),
            out: Out::default(),
            states: registry.modules.iter().map(|m| (m.state)()).collect(),
            epochs: vec![0; registry.modules.len()].into(),
            written: 0,
            used: 0,
            memo: Table::default(),
            cycle_reads: FxHashSet::default(),
            reinvoking: FxHashSet::default(),
            round: 0,
            scratch: Vec::new(),
            scopes: FxHashMap::default(),
            group_order: std::cell::OnceCell::new(),
            counts: Default::default(),
            fires: Default::default(),
        }
    }

    pub(super) fn group_ids(&self) -> GroupIds {
        self.group_order
            .get_or_init(|| {
                let ti = self.input.ti;
                let root = self
                    .cursor(Loc {
                        ti,
                        node: Id::new(0),
                    })
                    .host_root();
                let tree = root.tree();
                let order = (!tree.mounts.is_empty() || tree.keeps_ids()).then(|| {
                    let locs: Vec<Loc> = root.subtree().map(Loc::from).collect();
                    let ids = locs
                        .iter()
                        .enumerate()
                        .map(|(i, &l)| (l, i as u32))
                        .collect();
                    std::rc::Rc::new(Order { locs, ids })
                });
                GroupIds { ti, order }
            })
            .clone()
    }

    pub(super) fn on(&self, e: Event<'_>) {
        let count = |id: Id<crate::Entry>, f: fn(&mut crate::Counts)| {
            crate::counters::count(&mut self.counts.borrow_mut(), id, f);
        };
        match &e {
            Event::Open(id) => count(*id, |c| c.calls += 1),
            Event::Hit { key, .. } => count(key.0, |c| c.hits += 1),
            Event::Miss { key, .. } => count(key.0, |c| c.misses += 1),
            Event::Rerun { key, .. } => count(key.0, |c| c.cycles += 1),
            Event::RuleClose { fired: true, .. } => self.fires.set(self.fires.get() + 1),
            _ => {}
        }
        self.engine.on(e);
    }

    pub(super) fn site(&self) -> Site<'t> {
        Site {
            engine: self.engine,
            phase: self.phase,
        }
    }

    pub(super) fn registry(&self) -> &'t crate::host::Registry {
        &self.engine.pipeline.registry
    }

    pub(super) fn shadow(&self, id: Id<Entry>) -> Id<Entry> {
        self.phase.shadows[self.input.rules]
            .get(&id)
            .copied()
            .unwrap_or(id)
    }

    pub(super) fn symbols(&self) -> &'t crate::intern::Symbols {
        &self.engine.symbols
    }

    pub(crate) fn text_of(&self, val: Val) -> Option<u32> {
        match val {
            Val::Sym(sym) => Some(sym),
            Val::Node(loc) | Val::Type(loc) => Some(self.sym_at(loc)).filter(|&s| s != 0),
            _ => None,
        }
    }

    pub(crate) fn sym_at(&self, loc: Loc) -> u32 {
        self.input
            .trees
            .get(loc.ti)
            .sym_of(loc.node, self.symbols())
    }

    pub(super) fn step(&self) -> bool {
        self.input.meter.check()
    }

    pub(super) fn tick(&self) -> bool {
        self.input.meter.tick()
    }

    pub(super) fn killed(&self) -> bool {
        self.input.meter.killed()
    }

    pub(super) fn cursor(&self, at: Loc) -> Cursor<'t> {
        Cursor::new(self.input.trees, at.ti, at.node).metered(self.input.meter)
    }

    pub(super) fn stamp(&self, deps: u64) -> u64 {
        stamp(&self.epochs, deps)
    }

    pub(super) fn key(&self, id: Id<Entry>, f: &Entry, args: &[Vals]) -> Key {
        let mut key = SmallVec::new();
        for (at, arg) in args.iter().enumerate() {
            if matches!(f.arg(at), Arg::Set | Arg::Rest) {
                key.push(Val::Sym(arg.len() as u32));
            }
            key.extend_from_slice(arg);
        }
        (id, key)
    }

    pub(super) fn sweep(&mut self) {
        let table = &mut self.memo;
        if table.entries.len() < 1024 || table.entries.len() < 2 * table.swept {
            return;
        }
        let (epochs, round) = (&self.epochs, self.round);
        table.entries.retain(|_, memo| memo.fresh(epochs, round));
        table.swept = table.entries.len();
    }

    pub(super) fn call(&mut self, id: Id<Entry>, args: &[Vals]) -> Vals {
        vm::call(self, id, args)
    }

    pub(super) fn start_modules(&mut self) {
        let (phase, registry) = (self.phase, self.registry());
        for &slot in &phase.modules {
            (registry.module(slot).start)(self, slot, Id::new(0));
        }
    }

    pub(super) fn end(&mut self) -> Result<Out, Killed> {
        if let Some(killed) = self.input.meter.take() {
            return Err(killed);
        }
        let (phase, registry) = (self.phase, self.registry());
        for &slot in phase.modules.iter().rev() {
            (registry.module(slot).finish)(self, slot);
        }
        if let Some(killed) = self.input.meter.take() {
            return Err(killed);
        }
        let mut seen = FxHashSet::default();
        self.out.edges.retain(|e| seen.insert(*e));
        let tree = self.input.trees.get(self.input.ti).label.clone();
        for (id, counts) in self.counts.take().into_iter().enumerate() {
            if counts != crate::Counts::default() {
                let name = fn_name(self.engine, self.phase, Id::new(id as u32));
                self.out
                    .counters
                    .entries
                    .insert((tree.clone(), self.phase.name.clone(), name), counts);
            }
        }
        if self.fires.get() > 0 {
            let label = self.input.trees.get(self.input.ti).label.clone();
            self.out.counters.fires.insert(label, self.fires.take());
        }
        Ok(std::mem::take(&mut self.out))
    }

    pub(super) fn edge_targets(
        &self,
        kind: crate::tree::EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t> {
        self.graph_reads
            .borrow_mut()
            .push((kind, from.ti, from.node));
        let (all, keyed): (&[Loc], &[(Loc, Loc)]) = match (self.input.graph, key) {
            (None, _) => (&[], &[]),
            (Some(g), None) => (g.targets(kind, from), &[]),
            (Some(g), Some(slot)) => (&[], g.by_attribute(usize::from(slot), kind, from)),
        };
        all.iter().copied().chain(keyed.iter().map(|&(_, to)| to))
    }

    pub(super) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        let kinds = &self.phase.enclosing;
        let mut path = Vec::new();
        let mut c = self.cursor(at);
        let found = loop {
            if let Some(&known) = self.scopes.get(&Loc::from(c)) {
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
            self.scopes.insert(node, found);
        }
        found
    }
}

pub(super) fn fn_name(engine: &Engine, phase: &Phase, id: Id<Entry>) -> String {
    let registry = &engine.pipeline.registry;
    match registry.def_of(id) {
        Some(def) => phase.defs[def].name.to_string(),
        None => {
            let f = registry.function(id);
            format!("{}.{}", registry.module(f.slot).name, f.name)
        }
    }
}

pub(super) fn stamp(epochs: &[u64], mut deps: u64) -> u64 {
    let mut sum = 0;
    while deps != 0 {
        sum += epochs[deps.trailing_zeros() as usize];
        deps &= deps - 1;
    }
    sum
}

pub struct Tag {
    pub at: Id<Node>,
    pub key: u32,
    pub on: u16,
    pub val: u32,
}

pub enum Edit {
    Tag(Tag),
    Build {
        template: u16,
        at: Id<Node>,
        syms: Vec<Option<u32>>,
    },
    Parse {
        at: Id<Node>,
        frontend: u32,
    },
}

impl Drop for Run<'_> {
    fn drop(&mut self) {
        let label = &self.input.trees.get(self.input.ti).label;
        self.on(Event::RunEnd {
            site: self.site(),
            label,
        });
    }
}
