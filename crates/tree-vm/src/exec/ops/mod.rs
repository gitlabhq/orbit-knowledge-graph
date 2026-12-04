mod parse;
mod read;
mod sets;
mod walk;

use std::collections::BTreeMap;
use std::sync::Arc;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::res::{Edges, Index, Of, Prints, Rows, Trees as Slots};
use crate::exec::store::{ENDS, Grain, Read, Reads, Store, TAG};
use crate::exec::work;
use crate::exec::{Content, Engine, Failure, Fingerprint, Input, Report, Session, Source, Whole};
use crate::observe::Event;
use crate::plan::{At, Limit, Node, OpId, Res};
use crate::program::TreeSets;
use crate::sentinel::{Meter, Stop};
use crate::tree::graph::{End, Graph};
use crate::tree::symbols::TreeSet;
use crate::tree::{Slot, Tree, TreeBuilder, Trees};
use crate::vm::{RunMemo, Staged, View, index_entries};

/// What one item computed.
pub(crate) enum Output {
    Text(Option<String>),
    Tree(Result<(Tree, Option<Stop>), Stop>),
    Sets(Vec<(Id<TreeSet>, Vec<Tree>)>),
    Walk { done: Result<(), Stop>, out: Staged },
}

/// What items' outputs write as they arrive. Edges, rows and stops are final here; texts, new and
/// dropped slots and failures change what items read, so they move into the context when their
/// node closes, keyed so arrival order does not matter.
#[derive(Default)]
pub(crate) struct State {
    edges: Edges,
    rows: Rows,
    stops: BTreeMap<At, Stop>,
    texts: BTreeMap<String, Option<String>>,
    placed: BTreeMap<u32, Slot>,
    drops: Vec<u32>,
    sets: Option<Vec<(Id<TreeSet>, Vec<Tree>)>>,
    failures: BTreeMap<(At, u32), (String, String, Option<Stop>)>,
}

/// What a run's items read. It changes only between items, when a node opens or closes.
pub(crate) struct Context<'a> {
    engine: &'a Engine,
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
    graph: Store<(), Arc<Graph>>,
    index: Index,
    memo: RunMemo,
    scopes: FxHashMap<At, Meter>,
    failures: Vec<Failure>,
}

impl Engine {
    /// Routes the inputs, then runs the plan over those that changed since the session, and
    /// returns the next session.
    pub fn run(
        &self,
        mut session: Session,
        given: &[Input<'_>],
        source: &dyn Source,
        limits: &Meter,
    ) -> Result<(Session, Report), Stop> {
        let (inputs, members, built) = self.intake(&session, given);
        let active = self.guards(&inputs, built, limits)?;
        let prints: Vec<(&str, Prints)> = (inputs.iter())
            .map(|i| {
                (
                    i.name,
                    Prints {
                        built: self.print(i, &active),
                        raw: i.print,
                    },
                )
            })
            .collect();
        let (changed, removed) = session.inputs.diff(&prints);
        let input = self.image.runtime.declared.input_set();
        let gone: FxHashSet<&str> = changed.iter().chain(&removed).map(String::as_str).collect();
        let left: FxHashSet<u32> = (session.trees.live())
            .filter(|(_, slot)| slot.set == input && gone.contains(slot.trees[0].name.as_str()))
            .map(|(s, _)| s)
            .collect();
        left.iter().for_each(|&s| _ = session.trees.drop(s));
        session
            .edges
            .drop_where(|(after, slot, _)| after || left.contains(&slot));
        session.trees.input = input;
        let Session {
            trees,
            edges,
            inputs: seen,
        } = session;
        let mut cx = Context {
            engine: self,
            limits,
            inputs: &inputs,
            members,
            at: (inputs.iter().enumerate())
                .map(|(k, i)| (i.name, k as u32))
                .collect(),
            built,
            source,
            active,
            texts: FxHashMap::default(),
            trees,
            seen,
            failed: FxHashSet::default(),
            graph: Store::default(),
            index: Index::default(),
            memo: RunMemo::default(),
            scopes: FxHashMap::default(),
            failures: Vec::new(),
        };
        let mut state = State {
            edges,
            ..State::default()
        };
        for (k, input) in inputs.iter().enumerate() {
            if !cx.seen.fresh(input.name) {
                continue;
            }
            match (input.grammar, input.content) {
                (_, Content::Skipped(reason)) => cx.fail(input.name, reason.into(), None),
                (None, Content::Unread) if cx.members[k] != TreeSets::default() => {}
                (None, _) => cx.fail(input.name, String::new(), None),
                _ => {}
            }
        }
        std::thread::scope(|t| {
            t.spawn(|| work::run(&self.image.plan, &mut cx, &mut state))
                .join()
        })
        .expect("the scheduler returns")?;
        cx.trees.ready(TreeSets(u64::MAX), self.vocab());
        let session = Session {
            trees: cx.trees,
            edges: state.edges,
            inputs: cx.seen,
        };
        let report = Report {
            changed,
            removed,
            rows: state.rows.take(),
            failures: cx.failures,
        };
        Ok((session, report))
    }

    /// Gives each input its route, caps the inputs routes parse at `max_inputs`, and picks the whole
    /// sets each joins until a set's changed members pass `max_set_input_bytes`. The wholes failures
    /// read always build, so every input has a whole to sit in.
    fn intake<'a>(
        &'a self,
        session: &Session,
        given: &[Input<'a>],
    ) -> (Vec<Input<'a>>, Vec<TreeSets>, TreeSets) {
        let config = &self.image.config;
        let mut room = match config.max_inputs {
            0 => usize::MAX,
            n => n,
        };
        let mut claimed = vec![false; self.routing.routes.len()];
        let inputs: Vec<Input<'a>> = (given.iter())
            .map(|i| {
                let route = (self.routing.route(i.name)).and_then(|r| self.route(r));
                let mut input = Input {
                    grammar: route.map(|r| self.routing.routes[r].name.as_str()),
                    ..*i
                };
                if let Some(r) = route {
                    claimed[r] = true;
                    if !matches!(input.content, Content::Skipped(_)) {
                        if room == 0 && session.stale(i.name, i.print) {
                            input.content = Content::Skipped("");
                        }
                        room = room.saturating_sub(1);
                    }
                }
                input
            })
            .collect();
        let failures = self.binds[self.failures].iter().map(|(_, to)| to);
        let built = (claimed.iter().zip(&self.reads))
            .filter(|(c, _)| **c)
            .flat_map(|(_, sets)| sets)
            .chain(failures)
            .fold(TreeSets::default(), |m, &s| {
                TreeSets(m.0 | TreeSets::only(s).0)
            });
        let mut members = vec![TreeSets::default(); inputs.len()];
        let cap = config.max_set_input_bytes;
        for whole in self.wholes.iter().filter(|w| built.has(w.set)) {
            let (mut bytes, mut capped) = (0u64, false);
            for (k, input) in inputs.iter().enumerate() {
                if matches!(input.content, Content::Skipped(_))
                    || !self.frontend.joins(&whole.name, input.name)
                {
                    continue;
                }
                if session.stale(input.name, input.print) && !capped {
                    bytes = bytes.saturating_add(input.bytes);
                    if cap > 0 && bytes > cap {
                        capped = true;
                        let cut = Stop::cut("set_bytes", input.name, bytes, cap);
                        self.on(Event::Killed(&cut));
                    }
                }
                if input.grammar.is_some() || !capped || !session.stale(input.name, input.print) {
                    members[k] = TreeSets(members[k].0 | TreeSets::only(whole.set).0);
                }
            }
        }
        (inputs, members, built)
    }

    fn print(&self, input: &Input<'_>, active: &[Vec<u32>]) -> Fingerprint {
        let variant = input
            .grammar
            .map(|g| self.variant(g, active))
            .unwrap_or_default();
        if variant.is_empty() {
            return input.print;
        }
        let mut bytes = input.print.0.to_vec();
        bytes.extend(variant.iter().flat_map(|g| g.to_le_bytes()));
        Fingerprint::of(&bytes)
    }

    /// Per route, the guards the tree of the guard set it reads matches, which pick its rule variant.
    fn guards(
        &self,
        inputs: &[Input<'_>],
        built: TreeSets,
        limits: &Meter,
    ) -> Result<Vec<Vec<u32>>, Stop> {
        let mut active = vec![Vec::new(); self.routing.routes.len()];
        let Some((set, guards)) = &self.image.runtime.guards else {
            return Ok(active);
        };
        let declared = &self.image.runtime.declared;
        let of = |w: &Whole| declared.tree_sets[w.set.index()].of == Some(*set);
        for whole in self.wholes.iter().filter(|w| of(w) && built.has(w.set)) {
            let (TreeBuilder(mut tree), _) = self.frontend.build(
                &whole.name,
                inputs,
                self.vocab(),
                &self.image.config,
                limits,
            )?;
            tree.settle();
            let (symbols, mut caps) = (&self.image.symbols, Vec::new());
            let data = &self.image.runtime.sets[self.rules_of(&tree)];
            let mut hits = |when: &[crate::program::Match]| {
                (tree.root().subtree()).any(|n| {
                    when.iter()
                        .any(|m| m.capture(symbols, data, n, &mut caps, &[]))
                })
            };
            let hit: Vec<u32> = (0..guards.len() as u32)
                .filter(|&g| hits(&guards[g as usize]))
                .collect();
            for (r, reads) in self.reads.iter().enumerate() {
                if reads.contains(&whole.set) {
                    active[r] = hit.clone();
                }
            }
        }
        Ok(active)
    }

    /// A stop's failure reason: its node's own when that meter ran out, else the pipeline's for its label.
    fn reason(&self, limit: Option<&Limit>, stop: &Stop) -> String {
        let reasons = &self.image.runtime.failures;
        (limit
            .filter(|l| l.label == stop.label)
            .and_then(|l| l.reason.clone()))
        .or_else(|| reasons.killed.get(&*stop.label).cloned())
        .unwrap_or_else(|| reasons.other.clone())
    }
}

/// A slot's writes as reads they change: its trees and its set's.
fn wrote(s: u32, set: Id<TreeSet>) -> [Read; 2] {
    [Read::part(TAG, s), Read::set(set.get() as u32)]
}

fn all_ends() -> Read {
    Read::new(ENDS, Grain::Whole, 0)
}

pub(crate) fn end(e: End) -> Read {
    use std::hash::BuildHasher;
    Read::new(ENDS, Grain::Ends, rustc_hash::FxBuildHasher.hash_one(e))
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
        match (node.op, node.fan_out) {
            (OpId::Read, fan_out) => read::partitions(self, fan_out),
            (OpId::Parse, _) => self.parsed(),
            (OpId::Sets, _) => vec![0],
            (OpId::Walk(_), Some(Res::Parsed)) => {
                let input = TreeSets::only(self.trees.input);
                let seen = &self.seen;
                (self.trees.of(input).into_iter())
                    .filter(|(_, slot)| seen.fresh(&slot.trees[0].name))
                    .map(|(s, _)| s)
                    .collect()
            }
            (OpId::Walk(_), Some(Res::Trees { sets, .. })) => {
                self.trees.of(sets).into_iter().map(|(s, _)| s).collect()
            }
            (OpId::Walk(_), _) => Vec::new(),
        }
    }

    /// Whether a slot holds a kind the node needs.
    fn holds(&self, at: At, slot: &Slot) -> bool {
        (self.node(at).needs.as_ref()).is_none_or(|(_, kinds)| {
            (slot.trees.iter()).any(|t| kinds.iter().any(|&k| !t.lacks(k)))
        })
    }

    /// Whether a stop on a walk item fails its tree's input rather than ending the node.
    fn fails(&self, at: At, s: u32, stop: &Stop) -> bool {
        self.node(at).fan_out == Some(Res::Parsed) || stop.tree == Some(s)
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

    /// The indexes a node selects that its open builds: a set's under each rule set's binding, and
    /// each read slot's.
    fn wanted(&mut self, at: At) -> Vec<(Of, u32)> {
        let node = self.node(at);
        if node.owns() {
            return Vec::new();
        }
        let read = crate::plan::sets(&node.reads);
        let mut out = Vec::new();
        for &(region, ix) in node.selects.iter() {
            match region.checked_sub(crate::program::host::SETS) {
                Some(set) => {
                    let bound =
                        (0..self.engine.binds.len()).map(|r| self.engine.bind(r, Id::new(set)));
                    out.extend(
                        bound
                            .filter(|&b| read.has(b))
                            .map(|b| (Of::Set(b.get()), ix)),
                    );
                }
                None => out.extend(
                    self.trees
                        .of(read)
                        .into_iter()
                        .map(|(s, _)| (Of::Slot(s), ix)),
                ),
            }
        }
        out.sort_unstable();
        out.dedup();
        out.retain(|k| self.index.get(k).is_none());
        out
    }

    /// Settles the trees a node reads, builds the graph and the indexes it reads, enters its scope,
    /// and returns its items, taking the slots it writes for them.
    pub(crate) fn open(
        &mut self,
        state: &State,
        at: At,
        only: Option<&std::collections::BTreeSet<u32>>,
    ) -> Result<Vec<u32>, Stop> {
        let node = self.node(at);
        self.trees.ready(node.foreign(), self.engine.vocab());
        let follows = node
            .reads
            .iter()
            .any(|r| matches!(r, Res::Edges(k) if *k != 0));
        if follows && self.graph.get(&()).is_none() {
            self.engine.on(Event::Built {
                res: Res::Edges(u64::MAX),
                part: 0,
            });
            let attributes = &self.engine.image.runtime.declared.edge_attributes;
            let graph = Arc::new(Graph::new(attributes, state.edges.iter()));
            self.graph.put(&Reads::from_slice(&[all_ends()]), (), graph);
        }
        self.build_indexes(at);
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
        if node.owns() {
            self.trees.reserve(&parts);
        }
        Ok(parts)
    }

    fn build_indexes(&mut self, at: At) {
        let wanted = self.wanted(at);
        if wanted.is_empty() {
            return;
        }
        let program = self
            .engine
            .image
            .plan
            .program(at)
            .expect("a select runs in a walk");
        let trees = Trees::Store {
            slots: &self.trees.slots,
            own: None,
            read: u64::MAX,
        };
        let view = View::new(self.engine, program, self.limits, trees, at);
        let built: Vec<_> = wanted
            .par_iter()
            .map(|&(of, ix)| index_entries(&view, of, ix))
            .collect();
        for (&(of, ix), entries) in wanted.iter().zip(built) {
            let (set, reads) = match of {
                Of::Set(set) => (Id::new(set), Reads::from_slice(&[Read::set(set)])),
                Of::Slot(s) => {
                    let set = self.trees.slots[s as usize]
                        .as_ref()
                        .expect("a live slot")
                        .set;
                    (set, Reads::from_slice(&wrote(s, set)))
                }
            };
            let res = Res::Trees {
                sets: TreeSets::only(set),
                shape: false,
            };
            self.engine.on(Event::Built { res, part: of.id() });
            self.index.put(&reads, (of, ix), Arc::new(entries));
        }
    }

    /// Runs one item; it only reads the context.
    pub(crate) fn call(&self, at: At, part: u32) -> Output {
        match self.node(at).op {
            OpId::Read => Output::Text(read::call(self, part)),
            OpId::Parse => Output::Tree(parse::call(self, at, part)),
            OpId::Sets => Output::Sets(sets::call(self)),
            OpId::Walk(_) => walk::call(self, at, part),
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
            Output::Walk { done, out } => return walk::apply(self, state, at, part, done, out),
        }
        Ok(Reads::new())
    }

    /// Makes a node's changes in partition order, puts back the slots its items took, and lets go
    /// of what no later node reads. Returns the writes as reads, and whether a stop ended it.
    pub(crate) fn close(&mut self, state: &mut State, at: At, last: &[Res]) -> (Vec<Read>, bool) {
        self.scopes.remove(&at);
        let mut delta = Vec::new();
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
            }
        }
        if let Some(built) = state.sets.take() {
            let old: Vec<u32> = (self
                .trees
                .of(crate::plan::sets(&self.node(at).writes))
                .into_iter())
            .map(|(s, _)| s)
            .collect();
            for s in old {
                let set = self.trees.drop(s).expect("a live slot").set;
                delta.extend(wrote(s, set));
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
        for (s, set) in self.trees.return_slots() {
            delta.extend(wrote(s, set));
        }
        let attributes = &self.engine.image.runtime.declared.edge_attributes;
        delta.extend(state.edges.changed(attributes).into_iter().map(end));
        self.index.drop(&delta);
        self.graph.drop(&delta);
        self.memo.merge(&delta);
        for &res in last {
            match res {
                Res::Edges(_) => _ = self.graph.drop(&[all_ends()]),
                Res::Trees { sets, .. } => {
                    let gone: Vec<Read> =
                        sets.iter().map(|set| Read::set(set.get() as u32)).collect();
                    self.index.drop(&gone);
                }
                _ => {}
            }
        }
        let stopped = state
            .stops
            .remove(&at)
            .map(|stop| self.engine.on(Event::Killed(&stop)))
            .is_some();
        (delta, stopped)
    }

    pub(crate) fn on(&self, e: Event<'_>) {
        self.engine.on(e);
    }
}
