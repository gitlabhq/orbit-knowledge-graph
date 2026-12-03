use std::{any::Any, cell::Cell, collections::VecDeque, sync::OnceLock};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::observe::{Event, Observed};
use crate::program::expr::IndexSpec;
use crate::program::host::Arg;
use crate::program::host::Entry;
use crate::program::image::Image;
use crate::program::out::Out;
use crate::program::out::WHOLE;
use crate::program::{self, Key, Phase};
use crate::sentinel::{Meter, Stop};
use crate::tree::graph::Graph;
use crate::tree::symbols::TreeSet;
use crate::tree::value::Loc;
use crate::tree::value::Val;
use crate::tree::value::Vals;
use crate::tree::{EdgeKind, GroupIds, IndexCache, Node, Piece, Tree, Trees};
use crate::vm;
use crate::vm::cx::Hooks;

pub(crate) struct Lazy<K, V>(Box<[OnceLock<FxHashMap<K, V>>]>);

impl<K, V> Lazy<K, V> {
    fn new(slots: usize) -> Self {
        Self((0..slots).map(|_| OnceLock::new()).collect())
    }

    fn get(&self, at: usize, build: impl FnOnce() -> FxHashMap<K, V>) -> &FxHashMap<K, V>
    where
        V: Bytes,
    {
        self.0[at].get_or_init(|| {
            let map = build();
            #[cfg(feature = "profile")]
            crate::observe::SET_MAP_BYTES
                .fetch_add(map_bytes(&map), std::sync::atomic::Ordering::Relaxed);
            map
        })
    }
}

impl<K, V: Bytes> Lazy<K, V> {
    #[cfg_attr(
        not(feature = "profile"),
        expect(dead_code, reason = "only the profile feature reads it")
    )]
    fn bytes(&self) -> i64 {
        self.0.iter().filter_map(OnceLock::get).map(map_bytes).sum()
    }
}

pub(crate) trait Bytes {
    fn heap_bytes(&self) -> usize;
}

impl<T> Bytes for Vec<T> {
    fn heap_bytes(&self) -> usize {
        self.capacity() * size_of::<T>()
    }
}

#[cfg_attr(
    not(feature = "profile"),
    expect(dead_code, reason = "only the profile feature reads it")
)]
fn map_bytes<K, V: Bytes>(map: &FxHashMap<K, V>) -> i64 {
    let slots = map.capacity() * size_of::<(K, V)>();
    (slots + map.values().map(Bytes::heap_bytes).sum::<usize>()) as i64
}

#[derive(Clone, Copy)]
pub(crate) struct Rules<'t> {
    pub(crate) before: &'t [usize],
    pub(crate) mine: &'t [usize],
    pub(crate) after: &'t [usize],
}

impl Rules<'_> {
    fn of(self, ti: Id<Tree>) -> usize {
        let at = ti.index();
        let (before, mine) = (self.before.len(), self.mine.len());
        match at {
            _ if at < before => self.before[at],
            _ if at < before + mine => self.mine[at - before],
            _ => self.after[at - before - mine],
        }
    }
}

pub struct Indexed<'t> {
    building: IndexCache,
    rules: Rules<'t>,
    budget: &'t Meter,
    sets: &'t SetMaps,
}

impl<'t> Indexed<'t> {
    pub(crate) fn new(rules: Rules<'t>, budget: &'t Meter, sets: &'t SetMaps) -> Self {
        Self {
            building: IndexCache::default(),
            rules,
            budget,
            sets,
        }
    }
}

/// Whole-set index maps; valid while no tree in any set changes.
pub(crate) struct SetMaps {
    set_index: Lazy<u32, Vec<Loc>>,
    tails: Lazy<u32, Vec<u32>>,
}

impl SetMaps {
    pub(crate) fn new(image: &Image) -> Self {
        let slots = image.pipeline.index_count * image.declared.tree_sets.len();
        Self {
            set_index: Lazy::new(slots),
            tails: Lazy::new(slots),
        }
    }
}

#[cfg(feature = "profile")]
impl Drop for SetMaps {
    fn drop(&mut self) {
        let live = self.set_index.bytes() + self.tails.bytes();
        crate::observe::SET_MAP_BYTES.fetch_sub(live, std::sync::atomic::Ordering::Relaxed);
    }
}

pub(crate) struct Memo {
    pub(crate) vals: Vals,
    pub(crate) deps: u64,
    pub(crate) stamp: u64,
    pub(crate) within: Option<(u64, crate::program::Reads)>,
    #[cfg_attr(
        not(feature = "profile"),
        expect(dead_code, reason = "only the profile feature reads it")
    )]
    pub(crate) capped: bool,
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

pub(crate) struct Reading<'t> {
    pub(crate) trees: Trees<'t>,
    pub(crate) ti: Id<Tree>,
    pub(crate) rules: usize,
    pub(crate) graph: Option<&'t Graph>,
    pub(crate) indexed: Option<&'t Indexed<'t>>,
    pub(crate) meter: &'t Meter,
}

pub struct Run<'t> {
    pub(crate) input: Reading<'t>,
    pub(crate) phase: &'t Phase,
    pub(crate) image: &'t Image,
    pub(crate) hooks: &'t [Hooks],
    pub(crate) observer: &'t Observed,
    pub(crate) graph_reads: Vec<crate::tree::graph::End>,
    pub(crate) out: Out,
    pub(crate) states: Box<[Box<dyn Any>]>,
    pub(crate) epochs: Box<[u64]>,
    pub(crate) written: u64,
    pub(crate) used: u64,
    pub(crate) memo: Table,
    pub(crate) cycle_reads: crate::program::Reads,
    pub(crate) heads: FxHashMap<Key, u32>,
    pub(crate) reinvoking: FxHashSet<Key>,
    pub(crate) round: u64,
    pub(crate) scratch: Vec<program::Scratch>,
    pub(crate) scopes: FxHashMap<Loc, Option<Loc>>,
    pub(crate) group_order: std::cell::OnceCell<GroupIds>,
    counts: std::cell::RefCell<Vec<crate::program::counters::Counts>>,
    fires: Cell<u64>,
}

impl<'t> Run<'t> {
    pub(crate) fn new(
        input: Reading<'t>,
        phase: &'t Phase,
        image: &'t Image,
        hooks: &'t [Hooks],
        observer: &'t Observed,
    ) -> Self {
        observer.on(Event::Run {
            labels: &image.pipeline.labels,
            phase: &phase.name,
            tree: &input.trees.get(input.ti).label,
            begin: true,
        });
        Self {
            input,
            phase,
            image,
            hooks,
            observer,
            graph_reads: Vec::new(),
            out: Out::default(),
            states: hooks.iter().map(|m| (m.state)()).collect(),
            epochs: vec![0; hooks.len()].into(),
            written: 0,
            used: 0,
            memo: Table::default(),
            cycle_reads: crate::program::Reads::default(),
            heads: FxHashMap::default(),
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
        self.observer.on(e);
    }

    pub(crate) fn count(&self, id: Id<Entry>, f: fn(&mut crate::program::counters::Counts)) {
        crate::program::counters::count(&mut self.counts.borrow_mut(), id, f);
    }

    pub(crate) fn fired(&self) {
        self.fires.set(self.fires.get() + 1);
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

    pub(crate) fn head(&mut self, key: &Key) -> u32 {
        if let Some(&head) = self.heads.get(key) {
            return head;
        }
        let head = self.heads.len() as u32;
        self.heads.insert(key.clone(), head);
        head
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
            let o = self.observer;
            o.span("module start", || {
                (hooks[usize::from(slot)].start)(self, slot, Id::new(0))
            });
        }
    }

    pub(crate) fn end(&mut self) -> Result<Out, Stop> {
        if let Some(killed) = self.input.meter.take() {
            return Err(killed);
        }
        let (phase, hooks) = (self.phase, self.hooks);
        for &slot in phase.modules.iter().rev() {
            let o = self.observer;
            o.span("module finish", || {
                (hooks[usize::from(slot)].finish)(self, slot)
            });
        }
        if let Some(killed) = self.input.meter.take() {
            return Err(killed);
        }
        let mut seen = FxHashSet::default();
        self.out.edges.retain(|e| seen.insert(*e));
        let tree = self.input.trees.get(self.input.ti).label.clone();
        for (id, counts) in self.counts.take().into_iter().enumerate() {
            if counts != crate::program::counters::Counts::default() {
                let name = self.image.pipeline.labels.function(Id::new(id as u32));
                self.out.counters.entries.insert(
                    (tree.clone(), self.phase.name.clone(), name.to_string()),
                    counts,
                );
            }
        }
        if self.fires.get() > 0 {
            let label = self.input.trees.get(self.input.ti).label.clone();
            self.out.counters.fires.insert(label, self.fires.take());
        }
        Ok(std::mem::take(&mut self.out))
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
        let ix = self.input.indexed?;
        let trees = self.input.trees;
        let ti = Id::new(ti.get() - trees.get(ti).mount.map_or(0, |m| m.pos));
        #[cfg(feature = "profile")]
        let name = self.image.pipeline.labels.index(id);
        #[cfg(not(feature = "profile"))]
        let name = "";
        let piece = trees.indexes(ti).unwrap_or(&ix.building).piece(
            self.image.pipeline.index_count,
            id.index(),
            || {
                self.observer.span(format_args!("index {name}"), || {
                    let meter = ix.budget.clone();
                    let input = Reading {
                        trees,
                        ti,
                        rules: ix.rules.of(ti),
                        graph: None,
                        indexed: None,
                        meter: &meter,
                    };
                    let mut run =
                        Run::new(input, self.phase, self.image, self.hooks, self.observer);
                    let root = run.cursor(Loc {
                        ti,
                        node: Id::new(0),
                    });
                    vm::piece(&mut run, root, id)
                })
            },
        );
        Some((ti, piece))
    }

    pub(crate) fn set_index(
        &self,
        set: Id<TreeSet>,
        id: Id<IndexSpec>,
    ) -> Option<&'t FxHashMap<u32, Vec<Loc>>> {
        let ix = self.input.indexed?;
        let at = set.index() * self.image.pipeline.index_count + id.index();
        Some(ix.sets.set_index.get(at, || {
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
        let ix = self.input.indexed?;
        let at = set.index() * self.image.pipeline.index_count + id.index();
        Some(ix.sets.tails.get(at, || {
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
        self.on(Event::Run {
            labels: &self.image.pipeline.labels,
            phase: &self.phase.name,
            tree: &self.input.trees.get(self.input.ti).label,
            begin: false,
        });
    }
}
