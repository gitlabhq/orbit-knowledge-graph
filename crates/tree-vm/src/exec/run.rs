use std::rc::Rc;
use std::time::Instant;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::cases::run_cases;
use crate::exec::edit;
use crate::exec::session::Session;
use crate::exec::step::Step;
use crate::exec::store::{Local, Parked, SetStore};
use crate::exec::{Content, Engine, Failure, Input, Report, Source};
use crate::observe::Event;
use crate::plan::{Again, At, Body, Op, ROUNDS};
use crate::program::TreeSets;
use crate::program::counters::Counters;
use crate::program::out::Row;
use crate::sentinel::{Meter, Stop};
use crate::tree::graph::{End, Graph, ends};
use crate::tree::symbols::TreeSet;
use crate::tree::value::{Loc, Val};
use crate::tree::{Edge, NodeSpec, Slot, Tree, Trees, settle_group, tree_id};

/// The executor's state: the store, which sets are open, and the report.
pub(crate) struct Exec<'a> {
    engine: &'a Engine,
    limits: &'a Meter,
    inputs: &'a [Input<'a>],
    source: &'a dyn Source,
    /// Content READ fetched, by input name, held until the node that needs it ran.
    texts: FxHashMap<String, String>,
    active: Vec<u32>,
    pub(crate) parse: Vec<Input<'a>>,
    /// This run's fresh inputs, the only slots scans before the barrier walk.
    fresh: Vec<u32>,
    indexes: Vec<SetStore>,
    known: FxHashSet<Edge>,
    open: u64,
    barrier: bool,
    session: Session,
    report: Report,
}

#[derive(Default)]
struct Out {
    edges: Vec<Edge>,
    rows: Vec<Row>,
    reads: FxHashSet<End>,
    counters: Counters,
    reindex: bool,
}

struct Task<'a> {
    at: At,
    scope: &'a Meter,
    graph: Option<&'a Graph>,
    slots: &'a [Option<Slot>],
    stores: &'a [SetStore],
    own: Option<Id<TreeSet>>,
    read: u64,
}

impl Task<'_> {
    fn trees<'s>(&'s self, s: u32, own: Option<&'s Slot>) -> Trees<'s> {
        Trees::Store {
            slots: self.slots,
            own: own.map(|slot| (s, slot)),
            read: self.read,
        }
    }
}

impl<'a> Exec<'a> {
    pub(crate) fn new(
        engine: &'a Engine,
        limits: &'a Meter,
        inputs: &'a [Input<'a>],
        source: &'a dyn Source,
        active: Vec<u32>,
        mut session: Session,
        report: Report,
    ) -> Self {
        let input = engine.image.plan.declared.input_set();
        session.input = input;
        Exec {
            engine,
            limits,
            inputs,
            source,
            texts: FxHashMap::default(),
            active,
            parse: Vec::new(),
            fresh: Vec::new(),
            indexes: Vec::new(),
            known: FxHashSet::default(),
            open: TreeSets::only(input).0,
            barrier: false,
            session,
            report,
        }
    }

    pub(crate) fn fail(&mut self, name: &str, reason: String, stop: Option<Stop>) {
        if let Some(stop) = &stop {
            self.engine.on(Event::Killed(stop));
        }
        let bytes = self
            .inputs
            .iter()
            .find(|i| i.name == name)
            .map_or(0, |i| i.bytes);
        let failure = Failure {
            name: name.into(),
            reason,
            bytes,
            stop,
        };
        self.session.fail(failure.clone());
        self.report.failures.push(failure);
    }

    /// Runs a plan node and loops back while its condition holds; true when a region's meter ended it.
    pub(crate) fn node(&mut self, at: At) -> Result<bool, Stop> {
        let plan = &self.engine.image.plan;
        let node = plan.node(at);
        let begun = Instant::now();
        let rows = self.report.rows.len();
        let mut pass = 0;
        let ended = loop {
            let grown = self.session.group.len();
            let mut ended = false;
            match &node.body {
                Body::Seq => {
                    for &child in &node.children {
                        ended |= self.node(child)?;
                        if ended && node.again.is_some() {
                            break;
                        }
                    }
                }
                Body::Read { sets } => self.read_content(*sets),
                Body::Parse => self.parse_inputs(at)?,
                Body::Barrier => self.barrier(),
                Body::Scan(_) => ended = self.scan(at)?,
                body => unreachable!("the pipeline holds no {body:?}"),
            }
            pass += 1;
            let Some(Again::UntilStable(max)) =
                node.again.filter(|_| matches!(node.body, Body::Seq))
            else {
                break ended;
            };
            if ended || self.session.group.len() == grown {
                break false;
            }
            if pass == max {
                self.engine.on(Event::Killed(&Stop::cut(
                    node.name.clone(),
                    "",
                    pass as u64,
                    max as u64,
                )));
                break false;
            }
            self.report.rows.truncate(rows);
        };
        self.engine.on(Event::Node {
            at,
            tree: "",
            elapsed: begun.elapsed(),
        });
        Ok(ended)
    }

    /// READ: fetches the content the parse inputs or the whole sets' members were passed without.
    fn read_content(&mut self, sets: bool) {
        let wanted: Vec<&str> = match sets {
            false => self.parse.iter(),
            true => self.inputs.iter(),
        }
        .filter(|i| matches!(i.content, Content::Unread) && (!sets || !i.sets.is_empty()))
        .map(|i| i.name)
        .collect();
        let source = self.source;
        let read: Vec<Option<String>> = (wanted.par_iter())
            .map(|name| String::from_utf8(source.read(name)?).ok())
            .collect();
        let unread = &self.engine.image.plan.failures.unread;
        for (name, text) in wanted.into_iter().zip(read) {
            // A set member with no grammar has no tree either way; its failure waits for this read to name the reason.
            let member = sets
                && self.session.fresh(name)
                && self
                    .inputs
                    .iter()
                    .any(|i| i.name == name && i.grammar.is_none());
            let reason = match text {
                Some(text) => {
                    self.texts.insert(name.into(), text);
                    if !member {
                        continue;
                    }
                    String::new()
                }
                None if !sets => {
                    self.parse.retain(|i| i.name != name);
                    unread.clone()
                }
                None if member => unread.clone(),
                None => continue,
            };
            self.fail(name, reason, None);
        }
    }

    /// An input with the content READ fetched for it.
    fn with_text<'s>(&'s self, input: &Input<'s>) -> Input<'s> {
        match (input.content, self.texts.get(input.name)) {
            (Content::Unread, Some(text)) => Input {
                content: Content::Text(text),
                ..*input
            },
            _ => *input,
        }
    }

    fn parse_inputs(&mut self, at: At) -> Result<(), Stop> {
        let engine = self.engine;
        let region = engine.image.plan.region(at);
        let (label, ms) = (
            region.map_or("parse", |r| r.label),
            region.and_then(|r| r.tree),
        );
        let parse = std::mem::take(&mut self.parse);
        let texts: Vec<Input<'_>> = parse.iter().map(|i| self.with_text(i)).collect();
        let built: Vec<_> = (texts.par_iter())
            .map(|input| {
                let grammar = input.grammar.expect("a parsed input names its grammar");
                let meter = self.limits.enter(label, ms, input.name, None);
                let (mut tree, cut) = engine.build(grammar, *input, &meter)?;
                tree.guards = engine.variant(grammar, &self.active);
                Ok::<_, Stop>((tree, cut))
            })
            .collect();
        let input = engine.image.plan.declared.input_set();
        let mut trees = Vec::new();
        for (parsed, built) in parse.iter().zip(built) {
            match built {
                Ok((tree, cut)) => {
                    if let Some(cut) = cut {
                        engine.on(Event::Killed(&cut));
                    }
                    trees.push(Slot::new(input, vec![tree]));
                }
                Err(stop) if self.limits.cancelled() => return Err(stop),
                Err(stop) => self.fail(parsed.name, engine.reason(region, &stop), Some(stop)),
            }
        }
        self.texts.clear();
        let placed = self.session.place(trees);
        self.fresh.extend(placed);
        Ok(())
    }

    /// The barrier: fresh inputs join the session where they lie, and the derived sets are rebuilt.
    fn barrier(&mut self) {
        let (engine, declared) = (self.engine, &self.engine.image.plan.declared);
        let input = declared.input_set();
        self.ready(TreeSets::default(), false);
        for &s in &self.fresh {
            let s = s as usize;
            if let Some(slot) = &self.session.slots[s] {
                let name = slot.trees[0].name.clone();
                self.session.seen(&name);
            }
        }
        for slot in &mut self.session.slots {
            if slot.as_ref().is_some_and(|s| s.set != input) {
                *slot = None;
            }
        }
        for (k, set) in declared.tree_sets.iter().enumerate() {
            let built = match (set.whole(), set.failures) {
                (true, _) => {
                    let name = engine.sets[k].expect("a whole tree set has a source");
                    let inputs: Vec<Input<'_>> = (self.inputs.iter())
                        .map(|i| match i.sets.contains(&name) {
                            true => self.with_text(i),
                            false => Input {
                                content: Content::Unread,
                                ..*i
                            },
                        })
                        .collect();
                    engine
                        .set_tree(name, &inputs, self.limits)
                        .into_iter()
                        .collect()
                }
                (_, true) => (self.session.failures().iter())
                    .filter_map(|f| engine.failure_tree(&set.name, f, self.limits))
                    .collect(),
                _ => Vec::new(),
            };
            let set = Id::new(k as u32);
            (self.session).place(built.into_iter().map(|t| Slot::new(set, vec![t])));
        }
        let count = engine.image.plan.index_count;
        self.indexes = (0..declared.tree_sets.len())
            .map(|_| SetStore::new(count))
            .collect();
        self.open = !TreeSets::only(input).0;
        self.known = self.session.edges().copied().collect();
        self.texts = FxHashMap::default();
        self.barrier = true;
    }

    /// The live slots of a set a scan walks: before the barrier only this run's fresh inputs.
    fn walked(&self, set: Id<TreeSet>) -> Vec<u32> {
        let live = |&s: &u32| {
            (self.session.slots[s as usize].as_ref()).is_some_and(|slot| slot.set == set)
        };
        match self.barrier {
            true => (0..self.session.slots.len() as u32).filter(live).collect(),
            false => self.fresh.iter().copied().filter(live).collect(),
        }
    }

    /// A scan that builds opens the sets it walks; any other scan first settles every open set.
    fn ready(&mut self, walks: TreeSets, builds: bool) {
        let (vocab, input) = (
            self.engine.vocab(),
            self.engine.image.plan.declared.input_set(),
        );
        let open = self.open;
        let flip = |set: Id<TreeSet>| {
            let bit = 1u64 << set.get();
            (
                builds && walks.0 & bit != 0 && open & bit == 0,
                !builds && open & bit != 0,
            )
        };
        (self.session.slots.par_iter_mut().flatten()).for_each(|slot| match flip(slot.set) {
            (true, _) => slot.trees.iter_mut().for_each(Tree::reopen),
            (_, true) if slot.set == input => settle_group(slot, vocab),
            (_, true) => slot.trees.iter_mut().for_each(Tree::settle),
            _ => {}
        });
        for set in 0..self.engine.image.plan.declared.tree_sets.len() {
            match flip(Id::new(set as u32)) {
                (true, _) => self.open |= 1 << set,
                (_, true) => self.open &= !(1 << set),
                _ => {}
            }
        }
    }

    /// Runs a scan in the access mode its effects pick: writers hold their slots apart, readers share the store.
    fn scan(&mut self, at: At) -> Result<bool, Stop> {
        let engine = self.engine;
        let (scan, region) = (engine.image.plan.scan(at), engine.image.plan.region(at));
        let label = region.map_or("", |r| r.label);
        let scope = (self.limits).enter(label, region.and_then(|r| r.scope), "", None);
        scope.spend()?;
        let walks = match self.barrier {
            true => scan.walks,
            false => TreeSets::only(engine.image.plan.declared.input_set()),
        };
        self.ready(walks, scan.builds);
        let stop = match !self.barrier || scan.writes {
            true => self.write(at, walks, &scope)?,
            false => self.read(at, &scope)?,
        };
        Ok(stop.map(|stop| engine.on(Event::Killed(&stop))).is_some())
    }

    fn write(&mut self, at: At, walks: TreeSets, scope: &Meter) -> Result<Option<Stop>, Stop> {
        let engine = self.engine;
        let read = match self.barrier {
            true => engine.image.plan.scan(at).reads.0,
            false => 0,
        };
        let mut stop = None;
        for set in walks.iter() {
            let ids = self.walked(set);
            let mut held: Vec<Slot> = (ids.iter())
                .map(|&s| self.session.slots[s as usize].take().expect("a live slot"))
                .collect();
            let task = Task {
                at,
                scope,
                graph: None,
                slots: &self.session.slots,
                stores: &self.indexes,
                own: Some(set),
                read,
            };
            let done: Vec<Result<Out, Stop>> = (held.par_iter_mut().zip(&ids))
                .map(|(slot, &s)| run_task(engine, &task, s, Some(slot), None))
                .collect();
            for (&s, slot) in ids.iter().zip(held) {
                self.session.slots[s as usize] = Some(slot);
            }
            for (&s, done) in ids.iter().zip(done) {
                match done {
                    Ok(out) if !self.barrier => {
                        let slot = self.session.slots[s as usize]
                            .as_mut()
                            .expect("a live slot");
                        let mut seen: FxHashSet<Edge> = slot.edges.iter().copied().collect();
                        slot.edges
                            .extend(out.edges.into_iter().filter(|e| seen.insert(*e)));
                        self.report.rows.extend(out.rows);
                        self.report.counters.add(&out.counters);
                    }
                    Ok(out) => {
                        if out.reindex {
                            let count = engine.image.plan.index_count;
                            self.indexes[set.index()] = SetStore::new(count);
                        }
                        self.add(out);
                    }
                    Err(s) if self.limits.cancelled() => return Err(s),
                    Err(e) => stop = self.stopped(at, s, e).or(stop),
                }
            }
        }
        Ok(stop)
    }

    /// A stop fails its tree's input, except a scope cap after the barrier, which ends the scan.
    fn stopped(&mut self, at: At, s: u32, stop: Stop) -> Option<Stop> {
        let engine = self.engine;
        let region = engine.image.plan.region(at);
        let name = (self.session.slots[s as usize].as_ref()).map(|slot| slot.trees[0].name.clone());
        let fails = !self.barrier || stop.tree == Some(s);
        match (fails, name) {
            (true, Some(name)) => {
                self.fail(&name, engine.reason(region, &stop), Some(stop));
                self.session.slots[s as usize] = None;
                None
            }
            _ => Some(stop),
        }
    }

    /// Readers run in rounds; an until-stable scan re-runs the trees whose edge reads its last round changed.
    fn read(&mut self, at: At, scope: &Meter) -> Result<Option<Stop>, Stop> {
        let engine = self.engine;
        let (plan, declared) = (&engine.image.plan, &engine.image.plan.declared);
        let scan = plan.scan(at);
        let until = plan.node(at).again.is_some();
        let tasks: Vec<u32> = scan.walks.iter().flat_map(|set| self.walked(set)).collect();
        let edges: Vec<Edge> = self.session.edges().copied().collect();
        let (mut runs, mut last, mut stops): (Vec<Option<Out>>, Vec<Edge>, Vec<_>) =
            (Vec::new(), Vec::new(), Vec::new());
        runs.resize_with(tasks.len(), || None);
        let mut parked: Vec<Vec<Option<Parked>>> = Vec::new();
        parked.resize_with(tasks.len(), Vec::new);
        let mut pending: Vec<usize> = (0..tasks.len()).collect();
        for round in 0.. {
            let graph = Graph::new(&declared.edge_attributes, edges.iter().chain(&last));
            let task = Task {
                at,
                scope,
                graph: Some(&graph),
                slots: &self.session.slots,
                stores: &self.indexes,
                own: None,
                read: scan.walks.0 | scan.reads.0,
            };
            let work: Vec<(usize, Vec<Option<Parked>>)> = (pending.iter())
                .map(|&i| (i, std::mem::take(&mut parked[i])))
                .collect();
            let done: Vec<(usize, Vec<Option<Parked>>, Result<Out, Stop>)> = (work.into_par_iter())
                .map(|(i, mut p)| {
                    let done = run_task(engine, &task, tasks[i], None, until.then_some(&mut p));
                    (i, p, done)
                })
                .collect();
            for (i, p, done) in done {
                parked[i] = p;
                match done {
                    Ok(mut out) => {
                        if let Some(old) = runs[i].take() {
                            out.reads.extend(old.reads);
                        }
                        runs[i] = Some(out);
                    }
                    Err(s) if self.limits.cancelled() => return Err(s),
                    Err(s) => stops.push((tasks[i], s)),
                }
            }
            let mut seen = FxHashSet::default();
            let now: Vec<Edge> = (runs.iter().flatten())
                .flat_map(|r| r.edges.iter().copied())
                .filter(|e| !self.known.contains(e) && seen.insert(*e))
                .collect();
            let before: FxHashSet<Edge> = last.iter().copied().collect();
            let changed: FxHashSet<End> = (seen.symmetric_difference(&before))
                .flat_map(|e| ends(&declared.edge_attributes, e).collect::<Vec<_>>())
                .collect();
            last = now;
            pending = (0..tasks.len())
                .filter(|&i| {
                    runs[i]
                        .as_ref()
                        .is_some_and(|r| !r.reads.is_disjoint(&changed))
                })
                .collect();
            if !stops.is_empty() || !until || pending.is_empty() {
                break;
            }
            let mut rerun = vec![false; tasks.len()];
            for &i in &pending {
                rerun[i] = true;
                for p in parked[i].iter_mut().flatten() {
                    p.changed(engine.hooks.len(), &changed);
                }
            }
            for (p, _) in parked.iter_mut().zip(rerun).filter(|(_, r)| !r) {
                p.clear();
            }
            if round + 1 == ROUNDS {
                engine.on(Event::Killed(&Stop::cut(
                    scan.name.clone(),
                    "",
                    u64::from(ROUNDS),
                    u64::from(ROUNDS),
                )));
                break;
            }
        }
        let mut out = Out {
            edges: last,
            ..Out::default()
        };
        for run in runs.into_iter().flatten() {
            out.rows.extend(run.rows);
            out.counters.add(&run.counters);
        }
        self.add(out);
        let mut stop = None;
        for (s, e) in stops {
            stop = self.stopped(at, s, e).or(stop);
        }
        Ok(stop)
    }

    /// Adds a task's output, keeping only edges the session lacks.
    fn add(&mut self, out: Out) {
        for e in out.edges {
            if self.known.insert(e) {
                self.session.group.push(e);
            }
        }
        self.report.rows.extend(out.rows);
        self.report.counters.add(&out.counters);
    }

    pub(crate) fn finish(mut self) -> (Session, Report) {
        self.ready(TreeSets::default(), false);
        (self.session, self.report)
    }
}

/// One task: every tree of its slot, host first, runs the walks its rules pick, then its modules finish.
fn run_task(
    engine: &Engine,
    task: &Task<'_>,
    s: u32,
    mut own: Option<&mut Slot>,
    mut parked: Option<&mut Vec<Option<Parked>>>,
) -> Result<Out, Stop> {
    let plan = &engine.image.plan;
    let region = plan.region(task.at);
    let name = task.trees(s, own.as_deref()).slot(s).trees[0].name.clone();
    let label = region.map_or("", |r| r.label);
    let meter = (task.scope).enter(label, region.and_then(|r| r.tree), &name, Some(s));
    let begun = Instant::now();
    let mut out = Out::default();
    let mut k = 0;
    while k < task.trees(s, own.as_deref()).slot(s).trees.len() {
        let ti = tree_id(s, k);
        let modules = engine.hooks.len();
        let resumed = parked.as_mut().and_then(|p| p.get_mut(k)?.take());
        let mut local = match resumed {
            Some(p) => Local::resume(modules, p),
            None => Local::new(modules),
        };
        let mut preorder = None;
        let picks: Vec<(usize, bool)> = {
            let trees = task.trees(s, own.as_deref());
            let tree = trees.get(ti);
            let host = tree
                .mount
                .map(|m| (engine.rules_of(trees.get(Id::new(ti.get() - m.pos))), true));
            host.into_iter()
                .chain([(engine.rules_of(tree), false)])
                .collect()
        };
        'walks: for (rules, mounted) in picks {
            for &walk in plan.rules(task.at, rules, mounted) {
                let at = Walking {
                    task,
                    meter: &meter,
                    k,
                    ti,
                    rules,
                    walk,
                };
                if !at.run(
                    engine,
                    &mut own,
                    &mut local,
                    &mut preorder,
                    &mut out.reindex,
                ) {
                    break 'walks;
                }
            }
        }
        finish(
            engine,
            task,
            task.trees(s, own.as_deref()),
            &mut local,
            &meter,
            ti,
            &mut out,
        );
        match parked.as_mut().map(|p| (p.get_mut(k).is_some(), p)) {
            Some((true, p)) => p[k] = Some(local.park()),
            Some((false, p)) => p.push(Some(local.park())),
            None => {}
        }
        if let Some(slot) = &mut own {
            slot.trees[k].recycle();
        }
        if let Some(stop) = meter.take() {
            return Err(stop);
        }
        k += 1;
    }
    engine.on(Event::Node {
        at: task.at,
        tree: &name,
        elapsed: begun.elapsed(),
    });
    Ok(out)
}

/// One walk over one tree of a task.
struct Walking<'w> {
    task: &'w Task<'w>,
    meter: &'w Meter,
    k: usize,
    ti: Id<Tree>,
    rules: usize,
    walk: At,
}

impl Walking<'_> {
    /// Runs the walk's cases at each node in order and applies each node's edits at once; a repeat walk goes again while it replaced nodes.
    /// The tree's preorder is shared by its walks until a structural edit or a repeat round.
    fn run(
        &self,
        engine: &Engine,
        own: &mut Option<&mut Slot>,
        local: &mut Local,
        preorder: &mut Option<Rc<[Id<NodeSpec>]>>,
        reindex: &mut bool,
    ) -> bool {
        let plan = &engine.image.plan;
        let node = plan.node(self.walk);
        let Op::Switch { table, any } = plan.op(node.ops.start) else {
            unreachable!("a walk starts with SWITCH")
        };
        let (walk, end) = (plan.walk(self.walk), node.ops.end - 1);
        let s = crate::tree::split(self.ti).0;
        let tree = self.task.trees(s, own.as_deref()).get(self.ti);
        if *any == end && table.keys().all(|&kind| tree.lacks(kind)) {
            return true;
        }
        for round in 0..ROUNDS {
            let mut replaced = false;
            if round > 0 {
                *preorder = None;
            }
            let nodes = (preorder.get_or_insert_with(|| {
                order(self.task.trees(s, own.as_deref()).get(self.ti), self.meter)
            }))
            .clone();
            let at = |i: usize| match walk.post {
                true => nodes[nodes.len() - 1 - i],
                false => nodes[i],
            };
            for i in 0..nodes.len() {
                let n = at(i);
                if !self.meter.flush() {
                    return false;
                }
                let trees = self.task.trees(s, own.as_deref());
                let tree = trees.get(self.ti);
                if tree.is_removed(n)
                    || table.get(&tree.node(n).kind).copied().unwrap_or(*any) == end
                {
                    continue;
                }
                let mut step = Step {
                    engine,
                    trees,
                    ti: self.ti,
                    rules: self.rules,
                    scan: plan.scan(self.task.at),
                    meter: self.meter,
                    graph: self.task.graph,
                    sets: Some(self.task.stores),
                    own: self.task.own,
                    local,
                };
                run_cases(
                    &mut step,
                    self.walk,
                    &[Val::Node(Loc {
                        ti: self.ti,
                        node: n,
                    })
                    .one()],
                );
                let edits = std::mem::take(&mut local.out.edits);
                if let (false, Some(slot)) = (edits.is_empty(), own.as_deref_mut()) {
                    let (dirt, moved) =
                        edit::apply(&mut slot.trees, self.k, walk, engine, self.meter, edits);
                    if dirt.indexes {
                        slot.pieces.take();
                        *reindex = true;
                    }
                    if dirt.shape {
                        *preorder = None;
                    }
                    local.dirty(dirt);
                    replaced |= moved;
                }
            }
            if !(replaced && node.again == Some(Again::Repeat)) {
                break;
            }
        }
        true
    }
}

fn order(tree: &crate::tree::Tree, meter: &Meter) -> Rc<[Id<NodeSpec>]> {
    (tree.root().metered(meter).subtree())
        .map(|c| c.index())
        .filter(|n| !tree.mounts.contains_key(n))
        .collect()
}

/// Ends a tree: its started modules finish in reverse slot order, then its edges, rows, reads and counters join the task's.
fn finish(
    engine: &Engine,
    task: &Task<'_>,
    trees: Trees<'_>,
    local: &mut Local,
    meter: &Meter,
    ti: Id<Tree>,
    out: &mut Out,
) {
    let scan = engine.image.plan.scan(task.at);
    let rules = engine.rules_of(trees.get(ti));
    let started: Vec<usize> = (0..local.states.len())
        .filter(|&m| local.states[m].is_some())
        .collect();
    for slot in started.into_iter().rev() {
        let mut step = Step {
            engine,
            trees,
            ti,
            rules,
            scan,
            meter,
            graph: task.graph,
            sets: Some(task.stores),
            own: task.own,
            local,
        };
        (engine.hooks[slot].finish)(&mut step, slot as u8);
    }
    let made = std::mem::take(&mut local.out);
    let mut seen = FxHashSet::default();
    out.edges
        .extend(made.edges.into_iter().filter(|e| seen.insert(*e)));
    out.rows.extend(made.rows);
    out.reads.extend(made.reads);
    let tree = &trees.get(ti).name;
    let functions = &engine.image.plan.functions;
    for (id, counts) in std::mem::take(&mut local.counts).into_iter().enumerate() {
        if counts != Default::default() {
            let function = functions[id].to_string();
            out.counters
                .entries
                .insert((tree.clone(), scan.name.clone(), function), counts);
        }
    }
    if local.fires > 0 {
        *out.counters.fires.entry(tree.clone()).or_default() += local.fires;
    }
}
