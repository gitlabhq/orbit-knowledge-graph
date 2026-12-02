use std::{any::Any, cell::Cell, collections::VecDeque};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::observe::{Active, Event, Observer, Site};
use crate::program::host::Arg;
use crate::program::host::Entry;
use crate::program::image::Image;
use crate::program::out::Out;
use crate::program::out::WHOLE;
use crate::program::{self, Key, Phase};
use crate::sentinel::{Killed, Sentinel, TreeMeter};
use crate::tree::GroupIds;
use crate::tree::Node;
use crate::tree::Tree;
use crate::tree::Trees;
use crate::tree::graph::Graph;
use crate::tree::value::Loc;
use crate::tree::value::Val;
use crate::tree::value::Vals;
use crate::vm::cx::Hooks;
use crate::vm::{self};

pub struct Indexed<'t> {
    building: crate::tree::IndexCache,
    pub(crate) phase: &'t Phase,
    pub(crate) trees: Trees<'t>,
    pub(crate) image: &'t Image,
    pub(crate) hooks: &'t [Hooks],
    pub(crate) observer: &'t Active,
    pub(crate) rules_of: &'t (dyn Fn(Trees<'_>, Id<Tree>) -> usize + Sync),
    pub(crate) budget: &'t Sentinel,
    pub(crate) set_index: Box<[std::sync::OnceLock<FxHashMap<u32, Vec<Loc>>>]>,
    tails: Box<[std::sync::OnceLock<FxHashMap<u32, Vec<u32>>>]>,
}

impl<'t> Indexed<'t> {
    pub(crate) fn new(
        phase: &'t Phase,
        trees: Trees<'t>,
        image: &'t Image,
        hooks: &'t [Hooks],
        observer: &'t Active,
        rules_of: &'t (dyn Fn(Trees<'_>, Id<Tree>) -> usize + Sync),
        budget: &'t Sentinel,
    ) -> Self {
        Self {
            building: Default::default(),
            phase,
            trees,
            image,
            hooks,
            observer,
            rules_of,
            budget,
            set_index: (0..image.pipeline.index_count * image.symbols.tree_sets().len())
                .map(|_| std::sync::OnceLock::new())
                .collect(),
            tails: (0..image.pipeline.index_count * image.symbols.tree_sets().len())
                .map(|_| std::sync::OnceLock::new())
                .collect(),
        }
    }

    pub(crate) fn piece(
        &self,
        ti: Id<Tree>,
        id: crate::base::id::Id<crate::program::expr::IndexSpec>,
    ) -> (Id<Tree>, &crate::tree::Piece) {
        let (trees, image, phase, budget) = (self.trees, self.image, self.phase, self.budget);
        let ti = Id::new(ti.get() - trees.get(ti).mount.map_or(0, |m| m.pos));
        let piece = trees.indexes(ti).unwrap_or(&self.building).piece(
            image.pipeline.index_count,
            id.index(),
            || {
                let meter = TreeMeter::new(budget, budget);
                let input = Reading {
                    trees,
                    ti,
                    rules: (self.rules_of)(trees, ti),
                    graph: None,
                    indexed: None,
                    meter: &meter,
                };
                let mut run = Run::new(input, phase, image, self.hooks, self.observer);
                let root = run.cursor(Loc {
                    ti,
                    node: Id::new(0),
                });
                vm::piece(phase, &mut run, root, id)
            },
        );
        (ti, piece)
    }

    pub(crate) fn set_index(
        &self,
        set: Id<crate::tree::symbols::TreeSet>,
        id: crate::base::id::Id<crate::program::expr::IndexSpec>,
    ) -> &FxHashMap<u32, Vec<Loc>> {
        self.set_index[set.index() * self.image.pipeline.index_count + id.index()].get_or_init(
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

    pub(crate) fn tails(
        &self,
        set: Id<crate::tree::symbols::TreeSet>,
        id: crate::base::id::Id<crate::program::expr::IndexSpec>,
    ) -> &FxHashMap<u32, Vec<u32>> {
        self.tails[set.index() * self.image.pipeline.index_count + id.index()].get_or_init(|| {
            let syms = &self.image.symbols.syms;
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

pub(crate) enum Memo {
    Done {
        vals: Vals,
        deps: u64,
        stamp: u64,
        within: Option<(u64, Vec<Key>)>,
        capped: bool,
        hit: Cell<bool>,
    },
}

impl Memo {
    pub(crate) fn fresh(&self, epochs: &[u64], round: u64) -> bool {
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

pub(crate) struct Reading<'t> {
    pub(crate) trees: Trees<'t>,
    pub(crate) ti: Id<Tree>,
    pub(crate) rules: usize,
    pub(crate) graph: Option<&'t Graph>,
    pub(crate) indexed: Option<&'t Indexed<'t>>,
    pub(crate) meter: &'t TreeMeter<'t>,
}

pub struct Run<'t> {
    pub(crate) input: Reading<'t>,
    pub(crate) phase: &'t Phase,
    pub(crate) image: &'t Image,
    pub(crate) hooks: &'t [Hooks],
    pub(crate) observer: &'t Active,
    pub(crate) graph_reads: std::cell::RefCell<Vec<crate::tree::graph::End>>,
    pub(crate) out: Out,
    pub(crate) states: Box<[Box<dyn Any>]>,
    pub(crate) epochs: Box<[u64]>,
    pub(crate) written: u64,
    pub(crate) used: u64,
    pub(crate) memo: Table,
    pub(crate) cycle_reads: FxHashSet<Key>,
    pub(crate) reinvoking: FxHashSet<Key>,
    pub(crate) round: u64,
    pub(crate) scratch: Vec<program::Scratch>,
    pub(crate) scopes: FxHashMap<Loc, Option<Loc>>,
    pub(crate) group_order: std::cell::OnceCell<GroupIds>,
    counts: std::cell::RefCell<Vec<crate::program::counters::Counts>>,
    fires: std::cell::Cell<u64>,
}

impl<'t> Run<'t> {
    pub(crate) fn new(
        input: Reading<'t>,
        phase: &'t Phase,
        image: &'t Image,
        hooks: &'t [Hooks],
        observer: &'t Active,
    ) -> Self {
        Observer::on(observer, Event::RunStart);
        Self {
            input,
            phase,
            image,
            hooks,
            observer,
            graph_reads: Default::default(),
            out: Out::default(),
            states: hooks.iter().map(|m| (m.state)()).collect(),
            epochs: vec![0; hooks.len()].into(),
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

    pub(crate) fn group_ids(&self) -> GroupIds {
        self.group_order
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
        let count = |id: Id<crate::program::host::Entry>,
                     f: fn(&mut crate::program::counters::Counts)| {
            crate::program::counters::count(&mut self.counts.borrow_mut(), id, f);
        };
        match &e {
            Event::Open(id) => count(*id, |c| c.calls += 1),
            Event::Hit { key, .. } => count(key.0, |c| c.hits += 1),
            Event::Miss { key, .. } => count(key.0, |c| c.misses += 1),
            Event::Rerun { key, .. } => count(key.0, |c| c.cycles += 1),
            Event::RuleClose { fired: true, .. } => self.fires.set(self.fires.get() + 1),
            _ => {}
        }
        Observer::on(self.observer, e);
    }

    pub(crate) fn site(&self) -> Site<'t> {
        Site {
            image: self.image,
            phase: self.phase,
        }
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

    pub(crate) fn sym_at(&self, loc: Loc) -> u32 {
        self.input
            .trees
            .get(loc.ti)
            .sym_of(loc.node, self.symbols())
    }

    pub(crate) fn step(&self) -> bool {
        self.input.meter.check()
    }

    pub(crate) fn tick(&self) -> bool {
        self.input.meter.tick()
    }

    pub(crate) fn killed(&self) -> bool {
        self.input.meter.killed()
    }

    pub(crate) fn cursor(&self, at: Loc) -> Node<'t> {
        Node::new(self.input.trees, at.ti, at.node).metered(self.input.meter)
    }

    pub(crate) fn stamp(&self, deps: u64) -> u64 {
        stamp(&self.epochs, deps)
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
        let table = &mut self.memo;
        if table.entries.len() < 1024 || table.entries.len() < 2 * table.swept {
            return;
        }
        let (epochs, round) = (&self.epochs, self.round);
        table.entries.retain(|_, memo| memo.fresh(epochs, round));
        table.swept = table.entries.len();
    }

    pub(crate) fn call(&mut self, id: Id<Entry>, args: &[Vals]) -> Vals {
        vm::call(self, id, args)
    }

    pub(crate) fn start_modules(&mut self) {
        let (phase, hooks) = (self.phase, self.hooks);
        for &slot in &phase.modules {
            (hooks[usize::from(slot)].start)(self, slot, Id::new(0));
        }
    }

    pub(crate) fn end(&mut self) -> Result<Out, Killed> {
        if let Some(killed) = self.input.meter.take() {
            return Err(killed);
        }
        let (phase, hooks) = (self.phase, self.hooks);
        for &slot in phase.modules.iter().rev() {
            (hooks[usize::from(slot)].finish)(self, slot);
        }
        if let Some(killed) = self.input.meter.take() {
            return Err(killed);
        }
        let mut seen = FxHashSet::default();
        self.out.edges.retain(|e| seen.insert(*e));
        let tree = self.input.trees.get(self.input.ti).label.clone();
        for (id, counts) in self.counts.take().into_iter().enumerate() {
            if counts != crate::program::counters::Counts::default() {
                let name = self.image.fn_name(self.phase, Id::new(id as u32));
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

    pub(crate) fn edge_targets(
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

    pub(crate) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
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

pub(crate) fn stamp(epochs: &[u64], mut deps: u64) -> u64 {
    let mut sum = 0;
    while deps != 0 {
        sum += epochs[deps.trailing_zeros() as usize];
        deps &= deps - 1;
    }
    sum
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
