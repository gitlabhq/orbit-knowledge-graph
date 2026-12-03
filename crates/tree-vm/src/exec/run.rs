use std::time::Instant;

use rayon::prelude::*;
use rustc_hash::FxHashSet;

use crate::base::id::Id;
use crate::exec::cases::run_cases;
use crate::exec::edit;
use crate::exec::session::Session;
use crate::exec::step::Step;
use crate::exec::store::{Local, SetStore};
use crate::exec::{Engine, Failure, Input, Report};
use crate::observe::Event;
use crate::plan::{Again, At, Body, Exhaust, Op, ROUNDS};
use crate::program::TreeSets;
use crate::program::counters::Counters;
use crate::program::out::Row;
use crate::sentinel::{Axis, Meter, Stop};
use crate::tree::graph::{End, Graph, ends};
use crate::tree::symbols::TreeSet;
use crate::tree::value::{Loc, Val};
use crate::tree::{Edge, Layout, NodeSpec, Slot, Tree, Trees, settle_group};

/// The executor's state: the store's slots per tree set, the session, and the report.
pub(crate) struct Exec<'a> {
    engine: &'a Engine,
    limits: &'a Meter,
    inputs: &'a [Input<'a>],
    active: Vec<u32>,
    pub(crate) parse: Vec<Input<'a>>,
    sets: Vec<Vec<Slot>>,
    own: Vec<Vec<Edge>>,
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
}

/// A task's trees: the slot it owns and writes, placed in the layout of the sets it reads, or every tree read through the layout.
enum Access<'s> {
    Write(Id<TreeSet>, &'s mut Slot, Option<(&'s Layout<'s>, u32)>),
    Read(Trees<'s>, u32, usize),
}

impl Access<'_> {
    fn trees(&self) -> Trees<'_> {
        match self {
            Access::Write(set, slot, None) => Trees::Own(*set, slot),
            Access::Write(set, slot, Some((layout, start))) => {
                Trees::Mixed(layout, *set, *start, slot)
            }
            Access::Read(trees, ..) => *trees,
        }
    }

    fn start(&self) -> u32 {
        match self {
            Access::Write(_, _, placed) => placed.map_or(0, |(_, start)| start),
            Access::Read(_, start, _) => *start,
        }
    }

    fn len(&self) -> usize {
        match self {
            Access::Write(_, slot, _) => slot.len(),
            Access::Read(_, _, len) => *len,
        }
    }
}

struct Task<'a> {
    at: At,
    scope: &'a Meter,
    graph: Option<&'a Graph>,
    stores: &'a [SetStore],
    own: Option<Id<TreeSet>>,
}

impl<'a> Exec<'a> {
    pub(crate) fn new(
        engine: &'a Engine,
        limits: &'a Meter,
        inputs: &'a [Input<'a>],
        active: Vec<u32>,
        session: Session,
        report: Report,
    ) -> Self {
        let sets = engine.image.declared.tree_sets.len();
        Exec {
            engine,
            limits,
            inputs,
            active,
            parse: Vec::new(),
            sets: (0..sets).map(|_| Vec::new()).collect(),
            own: Vec::new(),
            known: FxHashSet::default(),
            open: TreeSets::only(engine.image.declared.input_set()).0,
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
                Body::Parse => self.parse_inputs(at)?,
                Body::Barrier => self.cross(),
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

    fn parse_inputs(&mut self, at: At) -> Result<(), Stop> {
        let engine = self.engine;
        let region = engine.image.plan.region(at);
        let (label, key) = (
            region.map_or("parse", |r| r.label),
            region.and_then(|r| r.tree.as_deref()),
        );
        let parse = std::mem::take(&mut self.parse);
        let built: Vec<_> = (parse.par_iter())
            .map(|input| {
                let grammar = input.grammar.expect("a parsed input names its grammar");
                let meter =
                    Meter::tree(&engine.image.config, label, key, input.name).under(self.limits);
                let (mut tree, cut) = engine.build(grammar, *input, &meter)?;
                tree.guards = engine.variant(grammar, &self.active);
                Ok::<_, Stop>((tree, cut))
            })
            .collect();
        let input = engine.image.declared.input_set().index();
        for (parsed, built) in parse.iter().zip(built) {
            match built {
                Ok((tree, cut)) => {
                    if let Some(cut) = cut {
                        engine.on(Event::Killed(&cut));
                    }
                    self.sets[input].push(vec![tree]);
                    self.own.push(Vec::new());
                }
                Err(stop) if stop.axis == Axis::Cancel => return Err(stop),
                Err(stop) => self.fail(parsed.name, engine.reason(region, &stop), Some(stop)),
            }
        }
        Ok(())
    }

    /// The barrier: fresh inputs join the session, and the store takes every tree of every set.
    fn cross(&mut self) {
        let (engine, declared) = (self.engine, &self.engine.image.declared);
        let input = declared.input_set();
        self.ready(TreeSets::default(), false);
        let fresh = std::mem::take(&mut self.sets[input.index()]);
        for (slot, edges) in fresh.into_iter().zip(std::mem::take(&mut self.own)) {
            let Some(name) = slot.first().map(|t| t.name.clone()) else {
                continue;
            };
            let mut seen = FxHashSet::default();
            let edges = edges.into_iter().filter(|e| seen.insert(*e)).collect();
            self.session
                .push(&name, slot.into_iter().map(Tree::freeze).collect(), edges);
        }
        let mut trees = std::mem::take(&mut self.session.trees).into_iter();
        self.sets[input.index()] = (self.session.slots.iter())
            .map(|&n| trees.by_ref().take(n as usize).map(Tree::open).collect())
            .collect();
        for (k, set) in declared.tree_sets.iter().enumerate() {
            if set.whole() {
                let name = engine.sets[k].expect("a whole tree set has a source");
                self.sets[k] = engine
                    .whole_set(name, self.inputs, &self.session, self.limits)
                    .into_iter()
                    .collect();
            } else if set.failures {
                let failures = self.session.failures();
                self.sets[k] = failures
                    .iter()
                    .filter_map(|f| engine.failure_tree(&set.name, f, self.limits))
                    .collect();
            }
        }
        self.open = !TreeSets::only(input).0;
        self.known = self.session.edges().copied().collect();
        self.barrier = true;
    }

    /// A scan that builds opens the sets it walks; any other scan first settles every open set.
    fn ready(&mut self, walks: TreeSets, builds: bool) {
        let (vocab, input) = (
            self.engine.vocab(),
            self.engine.image.declared.input_set().index(),
        );
        for (k, set) in self.sets.iter_mut().enumerate() {
            let bit = 1u64 << k;
            let open = self.open & bit != 0;
            if builds && walks.0 & bit != 0 && !open {
                set.par_iter_mut()
                    .for_each(|slot| slot.iter_mut().for_each(Tree::reopen));
                self.open |= bit;
            } else if !builds && open {
                set.par_iter_mut().for_each(|slot| match k == input {
                    true if !slot.is_empty() => settle_group(slot, vocab),
                    true => {}
                    false => slot.iter_mut().for_each(Tree::settle),
                });
                self.open &= !bit;
            }
        }
    }

    /// Runs a scan in the access mode its effects pick: writers own their slots, readers share every tree.
    fn scan(&mut self, at: At) -> Result<bool, Stop> {
        let engine = self.engine;
        let (scan, region) = (engine.image.plan.scan(at), engine.image.plan.region(at));
        let label = region.map_or("", |r| r.label);
        let scope = self.limits.scope(
            &engine.image.config,
            label,
            region.and_then(|r| r.scope.as_deref()),
        );
        scope.spend(0)?;
        let walks = match self.barrier {
            true => scan.walks,
            false => TreeSets::only(engine.image.declared.input_set()),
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
        let region = engine.image.plan.region(at);
        let reads = engine.image.plan.scan(at).reads;
        let count = engine.image.pipeline.index_count;
        let mut stop = None;
        for set in walks.iter() {
            let placed = self.barrier && reads != TreeSets::default();
            let mut own = std::mem::take(&mut self.sets[set.index()]);
            let mut start: u32 = self.sets[..set.index()]
                .iter()
                .flatten()
                .map(|s| s.len() as u32)
                .sum();
            let starts: Vec<u32> = (own.iter())
                .scan(start, |at, slot| {
                    let here = *at;
                    *at += slot.len() as u32;
                    Some(here)
                })
                .collect();
            let len = own.iter().map(|s| s.len() as u32).sum();
            let layout = Layout::new(&self.sets, reads.0, Some((set, len)));
            let stores: Vec<SetStore> = (0..self.sets.len())
                .map(|s| match placed {
                    true => {
                        SetStore::new(Trees::Slots(&layout).range(Id::new(s as u32)).len(), count)
                    }
                    false => SetStore::default(),
                })
                .collect();
            let task = Task {
                at,
                scope,
                graph: None,
                stores: &stores,
                own: Some(set),
            };
            let done: Vec<Result<Out, Stop>> = (own.par_iter_mut().zip(&starts))
                .map(|(slot, &at)| match slot.is_empty() {
                    true => Ok(Out::default()),
                    false => {
                        let placed = placed.then_some((&layout, at));
                        run_task(engine, &task, Access::Write(set, slot, placed))
                    }
                })
                .collect();
            drop(task);
            drop(stores);
            drop(layout);
            self.sets[set.index()] = own;
            for (i, done) in done.into_iter().enumerate() {
                let len = self.sets[set.index()][i].len() as u32;
                match done {
                    Ok(out) if !self.barrier => {
                        self.own[i].extend(out.edges);
                        self.report.rows.extend(out.rows);
                        self.report.counters.add(&out.counters);
                    }
                    Ok(out) if placed => self.add(out, 0),
                    Ok(out) => self.add(out, start),
                    Err(s) if s.axis == Axis::Cancel => return Err(s),
                    Err(s) if region.is_some_and(|r| r.exhaust == Exhaust::Fail) => {
                        let name = self.sets[set.index()][i][0].name.clone();
                        self.fail(&name, engine.reason(region, &s), Some(s));
                        self.sets[set.index()][i].clear();
                    }
                    Err(s) => stop = stop.or(Some(s)),
                }
                start += len;
            }
        }
        Ok(stop)
    }

    /// Readers run in rounds; an until-stable scan re-runs the trees whose edge reads its last round changed.
    fn read(&mut self, at: At, scope: &Meter) -> Result<Option<Stop>, Stop> {
        let engine = self.engine;
        let (plan, declared) = (&engine.image.plan, &engine.image.declared);
        let scan = plan.scan(at);
        let until = plan.node(at).again.is_some();
        let layout = Layout::new(&self.sets, scan.walks.0 | scan.reads.0, None);
        let trees = Trees::Slots(&layout);
        let count = engine.image.pipeline.index_count;
        let stores: Vec<SetStore> = (0..self.sets.len())
            .map(|s| SetStore::new(trees.range(Id::new(s as u32)).len(), count))
            .collect();
        let mut tasks = Vec::new();
        for set in scan.walks.iter() {
            let mut ti = trees.range(set).start;
            for slot in &self.sets[set.index()] {
                tasks.push((ti, slot.len()));
                ti += slot.len() as u32;
            }
        }
        let edges: Vec<Edge> = self.session.edges().copied().collect();
        let (mut runs, mut last, mut stop): (Vec<Option<Out>>, Vec<Edge>, _) =
            (Vec::new(), Vec::new(), None);
        runs.resize_with(tasks.len(), || None);
        let mut pending: Vec<usize> = (0..tasks.len()).filter(|&i| tasks[i].1 > 0).collect();
        for round in 0.. {
            let graph = Graph::new(&declared.edge_attributes, edges.iter().chain(&last));
            let task = Task {
                at,
                scope,
                graph: Some(&graph),
                stores: &stores,
                own: None,
            };
            let done: Vec<Result<Out, Stop>> = (pending.par_iter())
                .map(|&i| run_task(engine, &task, Access::Read(trees, tasks[i].0, tasks[i].1)))
                .collect();
            for (&i, done) in pending.iter().zip(done) {
                match done {
                    Ok(out) => runs[i] = Some(out),
                    Err(s) if s.axis == Axis::Cancel => return Err(s),
                    Err(s) => stop = stop.or(Some(s)),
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
            if stop.is_some() || !until || pending.is_empty() {
                break;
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
        drop(layout);
        let mut out = Out {
            edges: last,
            ..Out::default()
        };
        for run in runs.into_iter().flatten() {
            out.rows.extend(run.rows);
            out.counters.add(&run.counters);
        }
        self.add(out, 0);
        Ok(stop)
    }

    /// Adds a task's output, its tree ids moved by `by`, keeping only edges the session lacks.
    fn add(&mut self, out: Out, by: u32) {
        let shift = |ti: Id<Tree>| Id::new(ti.get() + by);
        for e in out.edges {
            let e = Edge {
                from_tree: shift(e.from_tree),
                to_tree: shift(e.to_tree),
                ..e
            };
            if self.known.insert(e) {
                self.session.group.push(e);
            }
        }
        (self.report.rows).extend(out.rows.into_iter().map(|r| Row {
            at: Loc {
                ti: shift(r.at.ti),
                ..r.at
            },
            ..r
        }));
        self.report.counters.add(&out.counters);
    }

    pub(crate) fn finish(mut self) -> (Session, Report) {
        self.ready(TreeSets::default(), false);
        let input = self.engine.image.declared.input_set().index();
        let mut sets = Vec::new();
        for (k, set) in std::mem::take(&mut self.sets).into_iter().enumerate() {
            let set: Vec<Slot> = set.into_iter().filter(|s| !s.is_empty()).collect();
            let trees: Vec<Tree> = set.iter().flatten().cloned().map(Tree::freeze).collect();
            match k == input {
                true => {
                    self.session.slots = set.iter().map(|s| s.len() as u32).collect();
                    self.session.trees = trees;
                    sets.push(Vec::new());
                }
                false => sets.push(trees),
            }
        }
        (self.session.sets, self.session.input) = (sets, input);
        (self.session, self.report)
    }
}

/// One task: every tree of its slot, host first, runs the walks its rules pick, then its modules finish.
fn run_task(engine: &Engine, task: &Task<'_>, mut access: Access<'_>) -> Result<Out, Stop> {
    let plan = &engine.image.plan;
    let region = plan.region(task.at);
    let start = access.start();
    let name = access.trees().get(Id::new(start)).name.clone();
    let label = region.map_or("", |r| r.label);
    let tree_meter = Meter::tree(
        &engine.image.config,
        label,
        region.and_then(|r| r.tree.as_deref()),
        &name,
    );
    let meter = tree_meter.under(task.scope);
    let begun = Instant::now();
    let mut out = Out::default();
    let mut k = 0;
    while k < access.len() {
        let ti = Id::new(start + k as u32);
        let mut local = Local::new(engine.hooks.len());
        let picks: Vec<(usize, bool)> = {
            let trees = access.trees();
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
                    tree_meter: &tree_meter,
                    k,
                    ti,
                    rules,
                    walk,
                };
                if !at.run(engine, &mut access, &mut local) {
                    break 'walks;
                }
            }
        }
        finish(engine, task, &access, &mut local, &meter, ti, &mut out);
        if let Access::Write(_, slot, _) = &mut access {
            slot[k].recycle();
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
    tree_meter: &'w Meter,
    k: usize,
    ti: Id<Tree>,
    rules: usize,
    walk: At,
}

impl Walking<'_> {
    /// Runs the walk's cases at each node in order and applies each node's edits at once; a repeat walk goes again while it replaced nodes.
    fn run(&self, engine: &Engine, access: &mut Access<'_>, local: &mut Local) -> bool {
        let plan = &engine.image.plan;
        let node = plan.node(self.walk);
        let Op::Switch { table, any } = plan.op(node.ops.start) else {
            unreachable!("a walk starts with SWITCH")
        };
        let (walk, end) = (plan.walk(self.walk), node.ops.end - 1);
        for _ in 0..ROUNDS {
            let mut replaced = false;
            for n in order(access.trees().get(self.ti), walk.post, self.meter) {
                if !self.meter.flush() {
                    return false;
                }
                let trees = access.trees();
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
                if let (false, Access::Write(_, slot, _)) = (edits.is_empty(), &mut *access) {
                    let (dirt, moved) =
                        edit::apply(slot, self.k, walk, engine, self.tree_meter, edits);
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

fn order(tree: &crate::tree::TreeData, post: bool, meter: &Meter) -> Vec<Id<NodeSpec>> {
    let mut nodes: Vec<Id<NodeSpec>> = (tree.root().metered(meter).subtree())
        .map(|c| c.index())
        .filter(|n| !tree.mounts.contains_key(n))
        .collect();
    if post {
        nodes.reverse();
    }
    nodes
}

/// Ends a tree: its started modules finish in reverse slot order, then its edges, rows, reads and counters join the task's.
fn finish(
    engine: &Engine,
    task: &Task<'_>,
    access: &Access<'_>,
    local: &mut Local,
    meter: &Meter,
    ti: Id<Tree>,
    out: &mut Out,
) {
    let (trees, scan) = (access.trees(), engine.image.plan.scan(task.at));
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
    let labels = &engine.image.pipeline.labels;
    for (id, counts) in std::mem::take(&mut local.counts).into_iter().enumerate() {
        if counts != Default::default() {
            let function = labels.function(Id::new(id as u32)).to_string();
            out.counters
                .entries
                .insert((tree.clone(), scan.name.clone(), function), counts);
        }
    }
    if local.fires > 0 {
        *out.counters.fires.entry(tree.clone()).or_default() += local.fires;
    }
}
