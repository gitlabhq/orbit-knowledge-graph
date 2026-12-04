mod parse;
mod read;
mod sets;
mod walk;

use std::collections::BTreeMap;
use std::sync::Arc;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::res::{Edges, Index, Of, Prints, Rows, Trees as Store};
use crate::exec::store::{ENDS, Grain, Read, Reads, SET, TAG};
use crate::exec::work::{self, World};
use crate::exec::{Content, Engine, Failure, Fingerprint, Input, Report, Session, Source, Whole};
use crate::observe::Event;
use crate::plan::{At, Limit, Node, OpId, Res};
use crate::program::TreeSets;
use crate::sentinel::{Meter, Stop};
use crate::tree::graph::{End, Graph};
use crate::tree::symbols::TreeSet;
use crate::tree::{Slot, Tree, TreeBuilder, Trees};
use crate::vm::{Staged, View, index_entries};

/// What one partition of an op wrote, applied through the sink.
pub(crate) enum Writes {
    Text(Option<String>),
    Tree(Result<(Tree, Option<Stop>), Stop>),
    Sets(Vec<(Id<TreeSet>, Vec<Tree>)>),
    Walk {
        done: Result<(), Stop>,
        out: Staged,
        wrote: bool,
        slot: Option<Slot>,
    },
}

/// One op: the partitions it fans out over, its body per partition, and how its writes land.
pub(crate) trait Op: Sync {
    fn partitions(&self, run: &Shared<'_>, at: At) -> Vec<u32>;
    fn call(&self, run: &Shared<'_>, at: At, part: u32) -> Writes;
    fn set(
        &self,
        run: &Shared<'_>,
        sink: &mut Sink,
        at: At,
        part: u32,
        writes: Writes,
    ) -> Result<Reads, Stop>;
}

fn op(id: OpId) -> &'static dyn Op {
    match id {
        OpId::Read => &read::Read,
        OpId::Parse => &parse::Parse,
        OpId::Sets => &sets::Sets,
        OpId::Walk(_) => &walk::Walk,
    }
}

/// What items read while they run: the client's inputs, the trees, and the values published at the
/// last barrier.
pub(crate) struct Shared<'a> {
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
    trees: Store,
    seen: crate::exec::res::Inputs,
    failed: FxHashSet<String>,
    graph: crate::exec::store::Store<(), Arc<Graph>>,
    index: Index,
    wide: crate::vm::Wide,
    scopes: FxHashMap<At, Meter>,
}

/// What items' writes land in as they arrive; a node's barrier moves the rest into the store.
#[derive(Default)]
pub(crate) struct Sink {
    edges: Edges,
    rows: Rows,
    fails: BTreeMap<(At, u32), (String, String, Option<Stop>)>,
    texts: Vec<(String, Option<String>)>,
    placed: BTreeMap<u32, Slot>,
    /// Per lent slot, the opened writer items that have yet to apply.
    owed: FxHashMap<u32, u32>,
    wrote: FxHashSet<u32>,
    drops: Vec<u32>,
    sets: Option<Vec<(Id<TreeSet>, Vec<Tree>)>>,
    stops: BTreeMap<At, Stop>,
}

pub(crate) struct Run<'a> {
    shared: Shared<'a>,
    sink: Sink,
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
        let mut run = Run {
            shared: Shared {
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
                graph: Default::default(),
                index: Index::default(),
                wide: Default::default(),
                scopes: FxHashMap::default(),
            },
            sink: Sink {
                edges,
                ..Sink::default()
            },
            failures: Vec::new(),
        };
        for (k, input) in inputs.iter().enumerate() {
            if !run.shared.seen.fresh(input.name) {
                continue;
            }
            match (input.grammar, input.content) {
                (_, Content::Skipped(reason)) => run.fail(input.name, reason.into(), None),
                (None, Content::Unread) if run.shared.members[k] != TreeSets::default() => {}
                (None, _) => run.fail(input.name, String::new(), None),
                _ => {}
            }
        }
        std::thread::scope(|t| t.spawn(|| work::run(&self.image.plan, &mut run)).join())
            .expect("the coordinator returns")?;
        let Run {
            mut shared,
            sink,
            failures,
        } = run;
        shared.trees.ready(&[], TreeSets(u64::MAX), self.vocab());
        let session = Session {
            trees: shared.trees,
            edges: sink.edges,
            inputs: shared.seen,
        };
        let report = Report {
            changed,
            removed,
            rows: sink.rows.take(),
            failures,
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
    [
        Read::part(TAG, s),
        Read::new(SET + set.get() as u8, Grain::Whole, 0),
    ]
}

/// Every edge end.
fn edges() -> Read {
    Read::new(ENDS, Grain::Whole, 0)
}

pub(crate) fn end(e: End) -> Read {
    use std::hash::BuildHasher;
    Read::new(ENDS, Grain::Ends, rustc_hash::FxBuildHasher.hash_one(e))
}

impl<'a> Shared<'a> {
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

    fn sets(res: &[Res]) -> TreeSets {
        TreeSets(res.iter().fold(0, |m, r| match r {
            Res::Trees { sets, .. } => m | sets.0,
            _ => m,
        }))
    }

    /// The slots a node's fan-out names: this run's parsed trees, or every slot of its sets.
    fn slots(&self, fan_out: Option<Res>) -> Vec<u32> {
        let trees = &self.trees;
        match fan_out {
            Some(Res::Parsed) => (trees.of(TreeSets::only(trees.input)).into_iter())
                .filter(|&s| {
                    let lent = trees.lent.lock().expect("lent slots");
                    let slot = trees.slots[s as usize]
                        .as_ref()
                        .or_else(|| lent.get(&s))
                        .expect("a live slot");
                    self.seen.fresh(&slot.trees[0].name)
                })
                .collect(),
            Some(Res::Trees { sets, .. }) => trees.of(sets),
            _ => Vec::new(),
        }
    }

    fn holds(&self, at: At, slot: &Slot) -> bool {
        (self.node(at).needs.as_ref()).is_none_or(|(_, kinds)| {
            slot.trees
                .iter()
                .any(|t| kinds.iter().any(|&k| !t.lacks(k)))
        })
    }

    fn owns(&self, at: At) -> bool {
        let node = self.node(at);
        (node.fan_out).is_some_and(|f| node.writes.iter().any(|w| w.overlaps(f)))
    }

    /// A tree's stop fails its input; a scope's stop over settled sets ends the node.
    fn stopped(&self, sink: &mut Sink, at: At, s: u32, name: Option<String>, stop: Stop) {
        let fails = self.node(at).fan_out == Some(Res::Parsed) || stop.tree == Some(s);
        match (fails, name) {
            (true, Some(name)) => {
                let reason = self.engine.reason(self.engine.image.plan.limit(at), &stop);
                sink.fails.insert((at, s), (name, reason, Some(stop)));
                if !self.owns(at) {
                    sink.drops.push(s);
                }
            }
            _ => _ = sink.stops.entry(at).or_insert(stop),
        }
    }

    /// The indexes a node selects that its barrier builds: a set's under each rule set's binding, and
    /// each read slot's.
    fn wanted(&self, at: At) -> Vec<(Of, u32)> {
        let node = self.node(at);
        if self.owns(at) {
            return Vec::new();
        }
        let read = Self::sets(&node.reads);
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
                None => out.extend(self.trees.of(read).into_iter().map(|s| (Of::Slot(s), ix))),
            }
        }
        out.sort_unstable_by_key(|&(of, ix)| (matches!(of, Of::Slot(_)), of_id(of), ix));
        out.dedup();
        out.retain(|k| self.index.get(k).is_none());
        out
    }
}

fn of_id(of: Of) -> u32 {
    match of {
        Of::Slot(s) | Of::Set(s) => s,
    }
}

impl Run<'_> {
    /// Lets go of the graph and the indexes no later node reads.
    fn release(&mut self, last: &[Res]) {
        for &res in last {
            match res {
                Res::Edges(_) => self.shared.graph.drop(&[edges()]),
                Res::Trees { sets, .. } => {
                    let gone: Vec<Read> = sets
                        .iter()
                        .map(|set| Read::new(SET + set.get() as u8, Grain::Whole, 0))
                        .collect();
                    self.shared.index.drop(&gone);
                }
                _ => {}
            }
        }
    }

    fn fail(&mut self, name: &str, reason: String, stop: Option<Stop>) {
        let shared = &mut self.shared;
        if let Some(stop) = &stop {
            shared.engine.on(Event::Killed(stop));
        }
        let bytes = shared.input(name).map_or(0, |i| i.bytes);
        let failure = Failure {
            name: name.into(),
            reason,
            bytes,
            stop,
        };
        shared.failed.insert(failure.name.clone());
        shared.seen.fail(failure.clone());
        self.failures.push(failure);
    }
}

impl<'a> World for Run<'a> {
    type Shared = Shared<'a>;
    type Sink = Sink;
    type Writes = Writes;

    /// Opens the trees a node reshapes and settles the others it reads, publishes the graph and the
    /// indexes it reads, then names its partitions with the slots it owns.
    fn open(&mut self, at: At) -> Result<Vec<u32>, Stop> {
        let sh = &mut self.shared;
        let node = sh.node(at);
        let reshapes = (node.writes.iter()).any(|w| matches!(w, Res::Trees { shape: true, .. }));
        let open = match reshapes && node.fan_out.is_some() {
            true => sh.slots(node.fan_out),
            false => Vec::new(),
        };
        let vocab = sh.engine.vocab();
        let held = match sh.owns(at) {
            true => Shared::sets(&node.writes).0,
            false => 0,
        };
        sh.trees
            .ready(&open, TreeSets(Shared::sets(&node.reads).0 & !held), vocab);
        let follows = node
            .reads
            .iter()
            .any(|r| matches!(r, Res::Edges(k) if *k != 0));
        if follows && sh.graph.get(&()).is_none() {
            sh.engine.on(Event::Built {
                res: Res::Edges(u64::MAX),
                part: 0,
                why: None,
            });
            let attributes = &sh.engine.image.runtime.declared.edge_attributes;
            let graph = Arc::new(Graph::new(attributes, self.sink.edges.iter()));
            sh.graph.put(&Reads::from_slice(&[edges()]), (), graph);
        }
        let wanted = sh.wanted(at);
        if !wanted.is_empty() {
            let program = sh
                .engine
                .image
                .plan
                .program(at)
                .expect("a select runs in a walk");
            let view = View {
                engine: sh.engine,
                program,
                meter: sh.limits,
                trees: Trees::Store {
                    slots: &sh.trees.slots,
                    own: None,
                    read: u64::MAX,
                },
                graph: None,
                index: None,
                own: None,
                at,
                wide: None,
            };
            let built: Vec<_> = wanted
                .par_iter()
                .map(|&(of, ix)| index_entries(&view, of, ix))
                .collect();
            for (&(of, ix), entries) in wanted.iter().zip(built) {
                let set = match of {
                    Of::Set(set) => Id::new(set),
                    Of::Slot(s) => {
                        sh.trees.slots[s as usize]
                            .as_ref()
                            .expect("a live slot")
                            .set
                    }
                };
                let res = Res::Trees {
                    sets: TreeSets::only(set),
                    shape: false,
                };
                sh.engine.on(Event::Built {
                    res,
                    part: of_id(of),
                    why: None,
                });
                let reads: Reads = match of {
                    Of::Set(_) => Reads::from_slice(&wrote(0, set)[1..]),
                    Of::Slot(s) => Reads::from_slice(&wrote(s, set)),
                };
                sh.index.put(&reads, (of, ix), entries);
            }
        }
        let limit = node.limit.as_ref();
        let scope = sh.limits.enter(
            limit.map_or("", |l| l.label),
            limit.and_then(|l| l.scope),
            "",
            None,
        );
        scope.spend()?;
        sh.scopes.insert(at, scope);
        let parts = op(node.op).partitions(sh, at);
        if sh.owns(at) {
            sh.trees.lend(&parts);
            parts
                .iter()
                .for_each(|&p| *self.sink.owed.entry(p).or_default() += 1);
        }
        Ok(parts)
    }

    fn split(&mut self) -> (&Shared<'a>, &mut Sink) {
        (&self.shared, &mut self.sink)
    }

    fn call(shared: &Shared<'_>, at: At, part: u32) -> Writes {
        op(shared.node(at).op).call(shared, at, part)
    }

    /// Applies an item's writes and gives back the slot it wrote; a failed tree's slot goes.
    fn set(
        shared: &Shared<'_>,
        sink: &mut Sink,
        at: At,
        part: u32,
        writes: Writes,
    ) -> Result<Reads, Stop> {
        let mut writes = writes;
        let slot = match &mut writes {
            Writes::Walk { slot, wrote, .. } => {
                if *wrote {
                    sink.wrote.insert(part);
                }
                slot.take()
            }
            _ => None,
        };
        if let Some(owed) = sink.owed.get_mut(&part).filter(|_| shared.owns(at)) {
            *owed -= 1;
        }
        let reads = op(shared.node(at).op).set(shared, sink, at, part, writes)?;
        match slot {
            Some(_) if sink.fails.contains_key(&(at, part)) => {}
            Some(slot) => {
                _ = shared
                    .trees
                    .lent
                    .lock()
                    .expect("lent slots")
                    .insert(part, slot)
            }
            None => {}
        }
        Ok(reads)
    }

    /// Moves the node's writes into the store: texts, placed and returned slots, dropped and rebuilt
    /// sets, failures in partition order, and the edge ends that came or went.
    fn close(&mut self, at: At, last: &[Res]) -> (Vec<Read>, bool) {
        let (sh, sink) = (&mut self.shared, &mut self.sink);
        sh.scopes.remove(&at);
        let mut delta: Vec<Read> = Vec::new();
        for (name, text) in sink.texts.drain(..) {
            match text {
                Some(text) => _ = sh.texts.insert(name, text),
                None => _ = sh.texts.remove(&name),
            }
        }
        for (k, slot) in std::mem::take(&mut sink.placed) {
            let set = slot.set;
            let s = sh.trees.place(slot);
            sh.seen.seen(sh.inputs[k as usize].name);
            delta.extend(wrote(s, set));
        }
        let back: Vec<u32> = (sh.trees.lent.get_mut().expect("lent slots").keys().copied())
            .filter(|s| sink.owed.get(s).is_none_or(|&o| o == 0))
            .collect();
        for s in back {
            let slot = sh
                .trees
                .lent
                .get_mut()
                .expect("lent slots")
                .remove(&s)
                .expect("a lent slot");
            sink.owed.remove(&s);
            let set = slot.set;
            sh.trees.wrote(s, slot);
            if sink.wrote.remove(&s) {
                delta.extend(wrote(s, set));
            }
        }
        for s in sink.drops.drain(..) {
            if let Some(slot) = sh.trees.drop(s) {
                delta.extend(wrote(s, slot.set));
            }
        }
        if let Some(built) = sink.sets.take() {
            let derived = Shared::sets(&sh.node(at).writes);
            let old: Vec<u32> = sh.trees.of(derived);
            for s in old {
                let set = sh.trees.drop(s).expect("a live slot").set;
                delta.extend(wrote(s, set));
            }
            for (set, built) in built {
                for t in built {
                    let s = sh.trees.place(Slot::new(set, vec![t]));
                    delta.extend(wrote(s, set));
                }
            }
        }
        for (_, (name, reason, stop)) in std::mem::take(&mut sink.fails) {
            if let Some(stop) = &stop {
                sh.engine.on(Event::Killed(stop));
            }
            let bytes = sh.input(&name).map_or(0, |i| i.bytes);
            let failure = Failure {
                name,
                reason,
                bytes,
                stop,
            };
            sh.failed.insert(failure.name.clone());
            sh.seen.fail(failure.clone());
            self.failures.push(failure);
        }
        let attributes = &sh.engine.image.runtime.declared.edge_attributes;
        delta.extend(sink.edges.changed(attributes).into_iter().map(end));
        sh.index.drop(&delta);
        sh.graph.drop(&delta);
        sh.wide.fold(&delta);
        let stop = sink.stops.remove(&at);
        let stopped = stop
            .map(|stop| sh.engine.on(Event::Killed(&stop)))
            .is_some();
        self.release(last);
        (delta, stopped)
    }

    fn on(shared: &Shared<'_>, e: Event<'_>) {
        shared.engine.on(e);
    }
}
