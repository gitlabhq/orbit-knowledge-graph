mod intake;
mod parse;
mod read;
mod sets;
mod walk;

use std::collections::BTreeMap;
use std::sync::Arc;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::output::Chunks;
use crate::exec::res::{Edges, Of, Trees as Slots};
use crate::exec::store::{
    EDGES, ENDS, Effects, Key, PARSED, Pos, Read, Reads, Record, SET, SLOT, Store, TAG, Value,
};
use crate::exec::{Content, Engine, Failure, Input, Source};
use crate::observe::Event;
use crate::plan::{At, Item, Node, OpId};
use crate::program::TreeSets;
use crate::sentinel::{Meter, Stop};
use crate::tree::graph::Graph;
use crate::tree::symbols::TreeSet;
use crate::tree::{Slot, Tree, Trees};
use crate::vm::{Staged, View, index_entries};

/// What one item computed.
pub(crate) enum Output {
    Text(Option<String>),
    Tree(Result<(Tree, Option<Stop>), Stop>),
    Sets(Vec<(Id<TreeSet>, Vec<Tree>)>),
    Walk {
        done: Result<(), Stop>,
        out: Staged,
        slot: Option<Slot>,
        wrote: bool,
    },
}

/// What items' outputs write as they arrive. Edges, rows and stops are final here; texts, slots and
/// failures change what items read, so they move into the context when their node closes, keyed so
/// arrival order does not matter. A slot its node writes is held here between its items.
#[derive(Default)]
pub(crate) struct State {
    edges: Edges,
    chunks: Chunks,
    stops: BTreeMap<At, Stop>,
    texts: BTreeMap<String, Option<String>>,
    placed: BTreeMap<u32, Slot>,
    drops: Vec<u32>,
    sets: Option<Vec<(Id<TreeSet>, Vec<Tree>)>>,
    failures: BTreeMap<Item, (String, String, Option<Stop>)>,
    held: BTreeMap<u32, Slot>,
    delta: Vec<Read>,
}

/// What a run's items read. It changes only between items, when a node opens or closes.
pub(crate) struct Context<'a> {
    pub(crate) engine: &'a Engine,
    limits: &'a Meter,
    inputs: &'a [Input<'a>],
    /// Per input, the whole sets whose trees read its content.
    members: Vec<TreeSets>,
    at: FxHashMap<&'a str, u32>,
    /// The whole sets this run builds.
    built: TreeSets,
    source: &'a dyn Source,
    /// Per route, the guards its whole sets matched.
    active: Vec<Vec<u32>>,
    texts: FxHashMap<String, String>,
    trees: Slots,
    seen: crate::exec::res::Inputs,
    failed: FxHashSet<String>,
    pub(crate) store: Store<'a>,
    scopes: FxHashMap<At, Meter>,
    failures: Vec<Failure>,
}

/// Whether a node's read is of what its items write at their own partition.
fn written_own(node: &Node, read: Read) -> bool {
    (node.writes.iter()).any(|w| w.at == Pos::Own && w.meets(read))
}

/// A slot's writes as reads they change: its trees and its set's.
pub(crate) fn wrote(s: u32, set: Id<TreeSet>) -> [Read; 2] {
    [Read::part(TAG, s), Read::set(set.get())]
}

impl<'a> Context<'a> {
    fn node(&self, at: At) -> &'a Node {
        &self.engine.image.plan.nodes[at as usize]
    }

    fn input(&self, name: &str) -> Option<&Input<'a>> {
        self.at.get(name).map(|&k| &self.inputs[k as usize])
    }

    fn with_text<'s>(&'s self, input: &Input<'s>) -> Input<'s> {
        match (input.content, self.texts.get(input.name)) {
            (Content::Unread, Some(text)) => Input {
                content: Content::Text(text),
                ..*input
            },
            _ => *input,
        }
    }

    /// The fresh inputs this run parses: those a route claimed and intake did not skip, less those
    /// that failed since.
    fn parsed(&self) -> Vec<u32> {
        (0..self.inputs.len() as u32)
            .filter(|&i| {
                let input = &self.inputs[i as usize];
                self.seen.fresh(input.name)
                    && input.grammar.is_some()
                    && !matches!(input.content, Content::Skipped(_))
                    && !self.failed.contains(input.name)
            })
            .collect()
    }

    /// A node's items: inputs for reads and parses, one for sets, slots for walks.
    fn partitions(&mut self, at: At) -> Vec<u32> {
        let node = self.node(at);
        let parsed = node.reads.contains(&Read::own(PARSED));
        let own: Vec<Read> = (node.reads.iter())
            .filter(|r| r.at == Pos::Own)
            .copied()
            .collect();
        match node.op {
            OpId::Read => read::partitions(self, parsed),
            OpId::Parse => self.parsed(),
            OpId::Sets => vec![0],
            OpId::Walk(_) => (self.trees.live())
                .filter(|(_, slot)| match parsed {
                    true => slot.set == self.trees.input && self.seen.fresh(&slot.trees[0].name),
                    false => own.contains(&Read::own(SET + slot.set.get() as u16)),
                })
                .map(|(s, _)| s)
                .collect(),
        }
    }

    /// Whether a slot holds a kind the node needs.
    fn holds(&self, at: At, slot: &Slot) -> bool {
        (self.node(at).needs.as_ref())
            .is_none_or(|kinds| (slot.trees.iter()).any(|t| kinds.iter().any(|&k| !t.lacks(k))))
    }

    /// Whether a stop on a walk item fails its tree's input rather than ending the node.
    fn fails(&self, at: At, s: u32, stop: &Stop) -> bool {
        self.node(at).reads.contains(&Read::own(PARSED)) || stop.tree == Some(s)
    }

    fn fail(&mut self, name: &str, reason: String, stop: Option<Stop>) {
        if let Some(stop) = &stop {
            self.engine.on(Event::Killed(stop));
        }
        let bytes = self.input(name).map_or(0, |i| i.bytes);
        let failure = Failure {
            name: name.into(),
            reason,
            bytes,
            stop,
        };
        self.failed.insert(failure.name.clone());
        self.seen.fail(failure.clone());
        self.failures.push(failure);
    }

    /// Settles the trees a node reads, builds the graph and the indexes it reads, enters its scope,
    /// and returns its items, taking the slots it writes for them.
    pub(crate) fn open(
        &mut self,
        state: &mut State,
        at: At,
        only: Option<&std::collections::BTreeSet<u32>>,
    ) -> Result<Vec<u32>, Stop> {
        let node = self.node(at);
        let read: Vec<u32> = (node.reads.iter())
            .filter(|&&r| !written_own(node, r))
            .flat_map(|&r| self.trees.members(r))
            .collect();
        self.trees.ready(read, self.engine.vocab());
        let follows = node
            .reads
            .iter()
            .any(|r| (EDGES..EDGES + 64).contains(&r.res));
        if follows && self.store.get(&Key::Graph, |_| ()).is_none() {
            self.engine.on(Event::Built { res: ENDS, part: 0 });
            let attributes = &self.engine.image.runtime.declared.edge_attributes;
            let graph = Arc::new(Graph::new(attributes, state.edges.iter()));
            let reads = Reads::from_slice(&[Read::whole(ENDS)]);
            let row = Record::new(Value::Graph(graph), reads, Effects::default());
            self.store.put(Key::Graph, row);
        }
        self.build_indexes(at);
        self.store.seal();
        let limit = node.limit.as_ref();
        let scope = self.limits.enter(
            limit.map_or("", |l| l.label),
            limit.and_then(|l| l.scope),
            "",
            None,
        );
        scope.spend()?;
        self.scopes.insert(at, scope);
        let mut parts = self.partitions(at);
        parts.retain(|p| only.is_none_or(|o| o.contains(p)));
        if node.writes.iter().any(|w| w.at == Pos::Own) {
            for &s in &parts {
                let slot = self.trees.slots[s as usize].take().expect("a live slot");
                state.held.insert(s, slot);
            }
        }
        Ok(parts)
    }

    fn build_indexes(&mut self, at: At) {
        let node = self.node(at);
        let read = |b: Id<TreeSet>| {
            (node.reads.iter()).any(|&r| !written_own(node, r) && r.meets(Read::set(b.get())))
        };
        let mut wanted = Vec::new();
        for &(region, ix) in node.selects.iter() {
            if let Some(set) = region.checked_sub(crate::program::host::SETS) {
                let bound = (0..self.engine.binds.len()).map(|r| self.engine.bind(r, Id::new(set)));
                wanted.extend(bound.filter(|&b| read(b)).map(|b| (Of::Set(b.get()), ix)));
            }
        }
        wanted.sort_unstable();
        wanted.dedup();
        wanted.retain(|&(of, ix)| self.store.get(&Key::Index(of, ix), |_| ()).is_none());
        if wanted.is_empty() {
            return;
        }
        let program = (self.engine.image.plan.program(at)).expect("a select runs in a walk");
        let trees = Trees::Store {
            slots: &self.trees.slots,
            own: None,
            reads: None,
        };
        let view = View::new(self.engine, program, self.limits, trees, &self.store, at);
        let built: Vec<_> = (wanted.par_iter())
            .map(|&(of, ix)| index_entries(&view, of, ix))
            .collect();
        for ((of, ix), entries) in wanted.into_iter().zip(built) {
            let res = Read::set(of.id()).res;
            self.engine.on(Event::Built { res, part: of.id() });
            let reads = Reads::from_slice(&[Read::set(of.id())]);
            let row = Record::new(Value::Index(Arc::new(entries)), reads, Effects::default());
            self.store.put(Key::Index(of, ix), row);
        }
    }

    pub(crate) fn drop(&mut self, state: &mut State, delta: &[Read]) -> Vec<Item> {
        let gone: FxHashSet<u32> = (delta.iter())
            .filter(|r| r.res == SLOT)
            .filter_map(|r| match r.at {
                Pos::Is(s) => Some(s as u32),
                _ => None,
            })
            .collect();
        let mut met = state.edges.drop_slots(&gone);
        for k in self.store.drop(delta) {
            if let Key::Reader(item) = k {
                met.push(item);
            }
        }
        met
    }

    /// The slot an item's node writes, moved out of the state for the item.
    pub(crate) fn owned(&self, state: &mut State, at: At, part: u32) -> Option<Slot> {
        (self.node(at).writes.iter())
            .any(|w| w.at == Pos::Own)
            .then(|| state.held.remove(&part))
            .flatten()
    }

    /// Runs one item: it reads the context and owns the slot it writes.
    pub(crate) fn call(&self, at: At, part: u32, slot: Option<Slot>) -> Output {
        match self.node(at).op {
            OpId::Read => Output::Text(read::call(self, part)),
            OpId::Parse => Output::Tree(parse::call(self, at, part)),
            OpId::Sets => Output::Sets(sets::call(self)),
            OpId::Walk(_) => walk::call(self, at, part, slot),
        }
    }

    /// Writes one item's output into the state as it arrives; returns the reads its node may
    /// requeue it by.
    pub(crate) fn apply(
        &self,
        state: &mut State,
        at: At,
        part: u32,
        output: Output,
    ) -> Result<Reads, Stop> {
        match output {
            Output::Text(text) => read::apply(self, state, at, part, text),
            Output::Tree(built) => parse::apply(self, state, at, part, built)?,
            Output::Sets(built) => state.sets = Some(built),
            Output::Walk {
                done,
                out,
                slot,
                wrote,
            } => return walk::apply(self, state, at, part, done, out, slot, wrote),
        }
        Ok(Reads::new())
    }

    /// Puts back the held slots, makes a node's changes in partition order, and lets go of what no
    /// later node reads. Returns the writes as reads, and whether a stop ended it.
    pub(crate) fn close(&mut self, state: &mut State, at: At) -> (Vec<Item>, bool) {
        self.scopes.remove(&at);
        for (s, slot) in std::mem::take(&mut state.held) {
            self.trees.wrote(s, slot);
        }
        let mut delta = std::mem::take(&mut state.delta);
        for (name, text) in std::mem::take(&mut state.texts) {
            match text {
                Some(text) => _ = self.texts.insert(name, text),
                None => _ = self.texts.remove(&name),
            }
        }
        for (k, slot) in std::mem::take(&mut state.placed) {
            let set = slot.set;
            let s = self.trees.place(slot);
            self.seen.seen(self.inputs[k as usize].name);
            delta.extend(wrote(s, set));
        }
        for s in state.drops.drain(..) {
            if let Some(slot) = self.trees.drop(s) {
                delta.extend(wrote(s, slot.set));
                delta.push(Read::part(SLOT, s));
            }
        }
        if let Some(built) = state.sets.take() {
            let old: std::collections::BTreeSet<u32> = (self.node(at).writes.iter())
                .flat_map(|&w| self.trees.members(w))
                .collect();
            for s in old {
                let set = self.trees.drop(s).expect("a live slot").set;
                delta.extend(wrote(s, set));
                delta.push(Read::part(SLOT, s));
            }
            for (set, trees) in built {
                for t in trees {
                    let s = self.trees.place(Slot::new(set, vec![t]));
                    delta.extend(wrote(s, set));
                }
            }
        }
        for (_, (name, reason, stop)) in std::mem::take(&mut state.failures) {
            self.fail(&name, reason, stop);
        }
        let mut met = self.drop(state, &delta);
        let attributes = &self.engine.image.runtime.declared.edge_attributes;
        let ends: Vec<Read> = (state.edges.changed(attributes).into_iter())
            .map(Read::end)
            .collect();
        met.extend(self.drop(state, &ends));
        let node = self.node(at);
        let edges = |r: &&Read| (EDGES..EDGES + 64).contains(&r.res);
        let mut released: Vec<Read> = (node.last.iter())
            .filter_map(|r| Some(Read::set(r.tree_set()?)))
            .collect();
        if node.last.iter().filter(edges).count() == node.reads.iter().filter(edges).count() {
            released.push(Read::whole(ENDS));
        }
        self.store.drop(&released);
        let stopped = state
            .stops
            .remove(&at)
            .map(|stop| self.engine.on(Event::Killed(&stop)))
            .is_some();
        (met, stopped)
    }

    pub(crate) fn on(&self, e: Event<'_>) {
        self.engine.on(e);
    }
}
