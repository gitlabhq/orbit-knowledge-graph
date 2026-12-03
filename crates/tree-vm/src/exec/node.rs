use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::Engine;
use crate::exec::commit::{self, Committed};
use crate::exec::ops::{View, run_cases};
use crate::exec::store::{Local, Shared};
use crate::observe::{Event, Outcome, VmCounts};
use crate::plan::{Again, At, Op, Phase, ROUNDS};
use crate::program::TreeSets;
use crate::program::counters::Counters;
use crate::program::out::Row;
use crate::sentinel::schedule::Scheduler;
use crate::sentinel::{Axis, Meter, Stop};
use crate::tree::edit::Edit;
use crate::tree::graph::{End as GraphEnd, Graph};
use crate::tree::symbols::TreeSet;
use crate::tree::value::{Loc, Val};
use crate::tree::{Building, Edge, Frozen, NodeSpec, Part, Set, Tree, Trees};

#[derive(Default)]
pub(crate) struct Out {
    pub(crate) edges: Vec<Edge>,
    pub(crate) rows: Vec<Row>,
    pub(crate) counters: Counters,
}

pub(crate) enum End {
    Stable(Out),
    Capped { out: Out, cut: Stop },
    Killed { killed: Stop, kept: Out },
}

impl End {
    pub(crate) fn out(&mut self) -> &mut Out {
        match self {
            End::Stable(out) | End::Capped { out, .. } | End::Killed { kept: out, .. } => out,
        }
    }
}

#[derive(Default)]
struct TreeRun {
    out: Out,
    reads: FxHashSet<GraphEnd>,
}

fn parts(sets: &[Set]) -> SmallVec<[Part<'_>; 4]> {
    sets.iter().map(Set::part).collect()
}

/// A phase node: rounds of tree tasks; `until_stable` loops back while a round changes edges a tree read.
pub(crate) fn phase(
    engine: &Engine,
    at: At,
    sets: &mut [Set],
    base: &[&[Edge]],
    shared: &mut Shared,
    budget: &Meter,
) -> Result<End, Stop> {
    budget.spend(0)?;
    let plan = &engine.image.plan;
    let phase = plan.phase(at);
    let until_stable = plan.node(at).again == Some(Again::UntilStable);
    let scope = budget.scope(
        &engine.image.config,
        phase.label,
        phase.budget.scope.as_deref(),
    );
    let attrs = &engine.image.declared.edge_attributes;
    let known: FxHashSet<Edge> = base.iter().copied().flatten().copied().collect();
    let reads = phase.walks.0 | phase.reads.0;
    let lens: Vec<usize> = sets.iter().map(Set::len).collect();
    shared.fits(&lens);
    let walk: Vec<Id<Tree>> = {
        let parts = parts(sets);
        let trees = Trees::Sets(&parts, reads);
        (phase.walks.iter())
            .flat_map(|set| trees.range(set).map(Id::new))
            .filter(|&ti| trees.get(ti).mount.is_none())
            .collect()
    };
    let mut runs: Vec<Option<TreeRun>> = walk.iter().map(|_| None).collect();
    let mut pending: Vec<usize> = (0..walk.len()).collect();
    let mut last: Vec<Edge> = Vec::new();
    let mut counters = Counters::default();
    let found_in = |runs: &[Option<TreeRun>]| {
        let mut seen = FxHashSet::default();
        (runs.iter().flatten())
            .flat_map(|run| run.out.edges.iter().copied())
            .filter(|e| !known.contains(e) && seen.insert(*e))
            .collect::<Vec<Edge>>()
    };
    let mut round = 0;
    let end = loop {
        engine.on(Event::Node {
            at,
            tree: "",
            begin: true,
        });
        let done = match phase.shared() {
            true => {
                let graph = Graph::new(attrs, base.iter().copied().flatten().chain(&last));
                let parts = parts(sets);
                let tops: Vec<Id<Tree>> = pending.iter().map(|&i| walk[i]).collect();
                let task = Task {
                    engine,
                    at,
                    round,
                    scope: &scope,
                    reads,
                    graph: Some(&graph),
                    shared,
                    own: None,
                };
                walk_shared(&task, &parts, &tops)
            }
            false => walk_own(engine, at, round, sets, &scope, shared),
        };
        engine.on(Event::Node {
            at,
            tree: "",
            begin: false,
        });
        let done = match done {
            Ok(done) => done,
            Err(killed) if killed.axis != Axis::Cancel => break Err(killed),
            Err(killed) => return Err(killed),
        };
        for (&i, mut run) in pending.iter().zip(done) {
            counters.add(&std::mem::take(&mut run.out.counters));
            let mut seen = FxHashSet::default();
            (run.out.edges).retain(|e| !known.contains(e) && seen.insert(*e));
            runs[i] = Some(run);
        }
        let found = found_in(&runs);
        let now: FxHashSet<Edge> = found.iter().copied().collect();
        let before: FxHashSet<Edge> = last.iter().copied().collect();
        let changed: FxHashSet<GraphEnd> = (now.symmetric_difference(&before))
            .flat_map(|e| crate::tree::graph::ends(attrs, e))
            .collect();
        last = found;
        pending = (0..walk.len())
            .filter(|&i| (runs[i].as_ref()).is_some_and(|run| !run.reads.is_disjoint(&changed)))
            .collect();
        engine.on(Event::Checkpoint {
            machine: "round",
            of: &phase.name,
            at: round,
            dirty: pending.len(),
            edges: last.len(),
        });
        if !until_stable || pending.is_empty() {
            break Ok(None);
        }
        if round + 1 == ROUNDS as usize {
            let cut = Stop::cut(phase.name.clone(), "", u64::from(ROUNDS), u64::from(ROUNDS));
            break Ok(Some(cut));
        }
        round += 1;
    };
    let mut out = Out {
        edges: found_in(&runs),
        counters,
        ..Out::default()
    };
    for run in runs.into_iter().flatten() {
        out.rows.extend(run.out.rows);
    }
    if phase.writes {
        for set in phase.walks.iter() {
            shared.dirty(set.index(), sets[set.index()].len());
        }
    }
    Ok(match end {
        Ok(None) => End::Stable(out),
        Ok(Some(cut)) => End::Capped { out, cut },
        Err(killed) => End::Killed { killed, kept: out },
    })
}

struct Task<'a> {
    engine: &'a Engine,
    at: At,
    round: usize,
    scope: &'a Meter,
    reads: u64,
    graph: Option<&'a Graph>,
    shared: &'a Shared,
    own: Option<Id<TreeSet>>,
}

enum Mine<'a> {
    Shared {
        parts: &'a [Part<'a>],
    },
    Building {
        before: &'a [Set],
        after: &'a [Set],
        trees: Vec<Tree<Building>>,
    },
    Frozen {
        before: &'a [Set],
        after: &'a [Set],
        trees: Vec<Tree<Frozen>>,
    },
}

impl Mine<'_> {
    /// Mounts grow a building group while it is walked.
    fn len(&self, shared: usize) -> usize {
        match self {
            Mine::Shared { .. } => shared,
            Mine::Building { trees, .. } => trees.len(),
            Mine::Frozen { trees, .. } => trees.len(),
        }
    }

    fn view(&self) -> SmallVec<[Part<'_>; 4]> {
        let (before, mine, after) = match self {
            Mine::Shared { parts } => return parts.iter().copied().collect(),
            Mine::Building {
                before,
                after,
                trees,
            } => (before, Part::Building(trees), after),
            Mine::Frozen {
                before,
                after,
                trees,
            } => (before, Part::Frozen(trees), after),
        };
        let mut parts = parts(before);
        parts.push(mine);
        parts.extend(after.iter().map(Set::part));
        parts
    }

    fn commit(
        &mut self,
        k: usize,
        scan: At,
        engine: &Engine,
        budget: &Meter,
        edits: Vec<Edit>,
    ) -> Option<Committed> {
        match self {
            Mine::Shared { .. } => None,
            Mine::Building { trees, .. } => {
                let scan = engine.image.plan.scan(scan);
                Some(commit::building(trees, k, scan, engine, budget, edits))
            }
            Mine::Frozen { trees, .. } => Some(commit::frozen(&mut trees[k], engine, edits)),
        }
    }

    fn walked(&mut self, k: usize) {
        if let Mine::Building { trees, .. } = self {
            trees[k].recycle();
        }
    }
}

fn walk_shared(task: &Task<'_>, parts: &[Part<'_>], at: &[Id<Tree>]) -> Result<Vec<TreeRun>, Stop> {
    let trees = Trees::Sets(parts, task.reads);
    let runs = Scheduler::ambient().map(at.to_vec(), |top| {
        let end = trees.range(trees.set_of(top)).end;
        let len = 1
            + (top.get() + 1..end)
                .take_while(|&t| trees.get(Id::new(t)).mount.is_some())
                .count();
        let mut mine = Mine::Shared { parts };
        walk_group(task, &mut mine, top.get(), len)
    });
    runs.into_iter().collect()
}

fn walk_own(
    engine: &Engine,
    at: At,
    round: usize,
    sets: &mut [Set],
    scope: &Meter,
    shared: &Shared,
) -> Result<Vec<TreeRun>, Stop> {
    let phase = engine.image.plan.phase(at);
    let set = phase.walks.iter().next().expect("a phase walks a tree set");
    let (before, rest) = sets.split_at_mut(set.index());
    let (mine, after) = rest.split_first_mut().expect("every tree set has an entry");
    let start: u32 = before.iter().map(|s| s.len() as u32).sum();
    let task = Task {
        engine,
        at,
        round,
        scope,
        reads: phase.reads.0 | TreeSets::only(set).0,
        graph: None,
        shared,
        own: Some(set),
    };
    let (before, after) = (&*before, &*after);
    match mine {
        Set::Building(trees) => {
            let groups = split_groups(std::mem::take(trees));
            let walked = Scheduler::ambient().map(groups, |trees| {
                let len = trees.len();
                let mut mine = Mine::Building {
                    before,
                    after,
                    trees,
                };
                let done = walk_group(&task, &mut mine, start, len);
                let Mine::Building { trees, .. } = mine else {
                    unreachable!()
                };
                (trees, done)
            });
            reassemble(walked, start, trees)
        }
        Set::Frozen(trees) => {
            let groups = split_groups(std::mem::take(trees));
            let walked = Scheduler::ambient().map(groups, |trees| {
                let len = trees.len();
                let mut mine = Mine::Frozen {
                    before,
                    after,
                    trees,
                };
                let done = walk_group(&task, &mut mine, start, len);
                let Mine::Frozen { trees, .. } = mine else {
                    unreachable!()
                };
                (trees, done)
            });
            reassemble(walked, start, trees)
        }
    }
}

fn split_groups<S>(trees: Vec<Tree<S>>) -> Vec<Vec<Tree<S>>> {
    let mut groups: Vec<Vec<Tree<S>>> = Vec::new();
    for tree in trees {
        match (tree.mount, groups.last_mut()) {
            (Some(_), Some(group)) => group.push(tree),
            _ => groups.push(vec![tree]),
        }
    }
    groups
}

fn reassemble<S>(
    walked: Vec<(Vec<Tree<S>>, Result<TreeRun, Stop>)>,
    start: u32,
    mine: &mut Vec<Tree<S>>,
) -> Result<Vec<TreeRun>, Stop> {
    let mut offset = start;
    let mut out = Vec::with_capacity(walked.len());
    for (trees, done) in walked {
        let to = |ti: Id<Tree>| Id::new(ti.get() - start + offset);
        out.push(done.map(|mut done| {
            for e in &mut done.out.edges {
                e.from_tree = to(e.from_tree);
                e.to_tree = to(e.to_tree);
            }
            done
        }));
        offset += trees.len() as u32;
        mine.extend(trees);
    }
    out.into_iter().collect()
}

/// The scans of one tree: its mount host's mounted rules first, then its own.
fn scans(engine: &Engine, phase: At, trees: Trees<'_>, ti: Id<Tree>) -> Vec<(usize, Vec<At>)> {
    let plan = &engine.image.plan;
    let own = engine.rules_of(trees, ti);
    let mut out = Vec::with_capacity(2);
    if let Some(m) = trees.get(ti).mount {
        let host = engine.rules_of(trees, Id::new(ti.get() - m.pos));
        if let Some(seq) = plan.rules(phase, host, true) {
            out.push((host, plan.node(seq).children.clone()));
        }
    }
    if let Some(seq) = plan.rules(phase, own, false) {
        out.push((own, plan.node(seq).children.clone()));
    }
    out.retain(|(_, scans)| !scans.is_empty());
    out
}

fn walk_group(
    task: &Task<'_>,
    mine: &mut Mine<'_>,
    start: u32,
    len: usize,
) -> Result<TreeRun, Stop> {
    let engine = task.engine;
    let plan = &engine.image.plan;
    let phase: &Phase = plan.phase(task.at);
    let label = Trees::Sets(&mine.view(), task.reads)
        .get(Id::new(start))
        .label
        .clone();
    let budget = Meter::tree(
        &engine.image.config,
        phase.label,
        phase.budget.tree.as_deref(),
        &label,
    );
    let meter = budget.under(task.scope);
    engine.on(Event::Enter {
        phase: &phase.name,
        round: Some(task.round),
        tree: &label,
    });
    let mut done = TreeRun::default();
    let walked = (|| {
        let mut k = 0;
        while k < mine.len(len) {
            let ti = Id::new(start + k as u32);
            let mut local = Local::new(engine.hooks.len(), engine.image.pipeline.index_count);
            let list = scans(engine, task.at, Trees::Sets(&mine.view(), task.reads), ti);
            'tree: for (rules, list) in list {
                for scan in list {
                    if !walk_scan(task, mine, &mut local, &meter, &budget, k, ti, rules, scan) {
                        break 'tree;
                    }
                }
            }
            finish(task, mine, &mut local, &meter, ti, &label, &mut done);
            mine.walked(k);
            if let Some(killed) = meter.take() {
                return Err(killed);
            }
            k += 1;
        }
        Ok(())
    })();
    let outcome = match walked {
        Ok(()) => Outcome::Done,
        Err(_) => Outcome::Killed,
    };
    if let Err(killed) = &walked {
        engine.on(Event::Killed(killed));
    }
    let counts = VmCounts {
        steps: meter.ticks(),
        ..VmCounts::default()
    };
    engine.on(Event::Exit { outcome, counts });
    walked.map(|()| done)
}

/// A scan node: visits nodes in order, commits each op's edits at once, loops back while a repeat scan replaced nodes.
#[expect(clippy::too_many_arguments, reason = "one scan's inputs")]
fn walk_scan(
    task: &Task<'_>,
    mine: &mut Mine<'_>,
    local: &mut Local,
    meter: &Meter,
    budget: &Meter,
    k: usize,
    ti: Id<Tree>,
    rules: usize,
    scan: At,
) -> bool {
    let engine = task.engine;
    let plan = &engine.image.plan;
    let node = plan.node(scan);
    let post = plan.scan(scan).post;
    let repeat = node.again == Some(Again::Repeat);
    let Op::Switch { table, any } = plan.op(node.ops.start) else {
        unreachable!("a scan starts with SWITCH")
    };
    let end = node.ops.end - 1;
    let (mut nodes, mut at, mut replaced, mut rounds) = (None, 0, false, 0);
    loop {
        let parts = mine.view();
        let trees = Trees::Sets(&parts, task.reads);
        let nodes = nodes.get_or_insert_with(|| order(trees, ti, post, meter));
        if at == nodes.len() {
            if !(replaced && repeat && rounds + 1 < ROUNDS) {
                return true;
            }
            if !meter.flush() {
                return false;
            }
            rounds += 1;
            (*nodes, at, replaced) = (order(trees, ti, post, meter), 0, false);
            continue;
        }
        if !meter.flush() {
            return false;
        }
        let n = nodes[at];
        at += 1;
        let tree = trees.get(ti);
        let kind = tree.node(n).kind;
        if tree.is_removed(n) || table.get(&kind).copied().unwrap_or(*any) == end {
            continue;
        }
        let mut view = View {
            engine,
            trees,
            ti,
            rules,
            phase: plan.phase(task.at),
            meter,
            graph: task.graph,
            shared: Some(task.shared),
            own: task.own,
            local,
        };
        let args = [Val::Node(Loc { ti, node: n }).one()];
        run_cases(&mut view, scan, &args);
        drop(parts);
        let edits = std::mem::take(&mut local.out.edits);
        if edits.is_empty() {
            continue;
        }
        if let Some(c) = mine.commit(k, scan, engine, budget, edits) {
            engine.on(Event::Dirty {
                resource: c.dirt.root,
                cause: scan,
            });
            local.dirty(c.dirt);
            replaced |= c.replaced;
        }
    }
}

fn finish(
    task: &Task<'_>,
    mine: &Mine<'_>,
    local: &mut Local,
    meter: &Meter,
    ti: Id<Tree>,
    label: &str,
    done: &mut TreeRun,
) {
    let engine = task.engine;
    let parts = mine.view();
    let rules = engine.rules_of(Trees::Sets(&parts, task.reads), ti);
    let started: Vec<u8> = (0..local.states.len() as u8)
        .filter(|&m| local.states[usize::from(m)].is_some())
        .collect();
    for slot in started.into_iter().rev() {
        let mut view = View {
            engine,
            trees: Trees::Sets(&parts, task.reads),
            ti,
            rules,
            phase: engine.image.plan.phase(task.at),
            meter,
            graph: task.graph,
            shared: Some(task.shared),
            own: task.own,
            local,
        };
        (engine.hooks[usize::from(slot)].finish)(&mut view, slot);
    }
    let phase = &engine.image.plan.phase(task.at).name;
    let mut seen = FxHashSet::default();
    let out = std::mem::take(&mut local.out);
    done.out
        .edges
        .extend(out.edges.into_iter().filter(|e| seen.insert(*e)));
    done.out.rows.extend(out.rows);
    done.reads.extend(out.reads);
    let tree = Trees::Sets(&parts, task.reads).get(ti).label.clone();
    let labels = &engine.image.pipeline.labels;
    let mut counters = Counters::default();
    for (id, counts) in std::mem::take(&mut local.counts).into_iter().enumerate() {
        if counts != Default::default() {
            let name = labels.function(Id::new(id as u32)).to_string();
            counters
                .entries
                .insert((tree.clone(), phase.clone(), name), counts);
        }
    }
    if local.fires > 0 {
        counters.fires.insert(label.to_string(), local.fires);
    }
    done.out.counters.add(&counters);
}

fn order(trees: Trees<'_>, ti: Id<Tree>, post: bool, meter: &Meter) -> Vec<Id<NodeSpec>> {
    let tree = trees.get(ti);
    let mut nodes: Vec<Id<NodeSpec>> = (tree.root().metered(meter).subtree())
        .map(|c| c.index())
        .filter(|n| !tree.mounts.contains_key(n))
        .collect();
    if post {
        nodes.reverse();
    }
    nodes
}
