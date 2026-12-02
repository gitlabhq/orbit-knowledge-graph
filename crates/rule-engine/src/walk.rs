//! Runs a phase over tree sets. A pass fires its cases at each node in
//! order; edges and rows land when a round ends, tree writes before the next
//! node, since the walk reads the tree it writes.

use rayon::prelude::*;
use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use super::graph::End;
use super::observe::Event;
use super::pattern::{self, Cap, Nodes, Pat};
use super::program::{Pass, Phase, Scratch, Template};
use super::{Cursor, Edit, Graph, Indexed, Loc, Out, Reading, Run, Tag, Tree, Trees, WHOLE, vm};
use crate::intern::Symbols;
use crate::machine::{self, Log, Machine, Mark};
use crate::sentinel::{Kill, Killed, Meter, Sentinel};
use crate::state::{Stage, Writes};
use crate::tree::Edge;
use crate::tree::{Building, Frozen, IndexCache, Node, Part, Set, TreeData};
use crate::{Engine, Id};

/// Runs `phase` over `sets`, one entry per tree set, each set's trees
/// numbered after the sets before it; `base` holds the edges the trees
/// already have. A group of trees, a tree and those mounted in it, walk
/// together in order. A phase whose walks read its own trees reruns, while
/// it is `until_stable`, the groups that read an end of an edge the last
/// round added or dropped; any other phase may write the trees it walks and
/// mount new ones.
pub fn run_phase(
    phase: &Phase,
    sets: &mut [Set],
    base: &[&[Edge]],
    engine: &Engine,
    budget: &Sentinel,
    log: &Log,
) -> Result<machine::End, Killed> {
    budget.check()?;
    let mut state = Machine::start(engine, log, &phase.name, machine::Phase::Start);
    let scope = scope_budget(phase, engine, budget);
    let known: FxHashSet<Edge> = base.iter().copied().flatten().copied().collect();
    let walk: Vec<Id<Tree>> = {
        let parts: SmallVec<[Part; 4]> = sets.iter().map(Set::part).collect();
        let trees = Trees::Sets(&parts, phase.walks.0 | phase.reads.0);
        phase
            .walks
            .iter()
            .flat_map(|set| trees.range(set).map(Id::new))
            .filter(|&ti| trees.get(ti).mount.is_none())
            .collect()
    };
    let mut runs: Vec<Option<TreeRun>> = walk.iter().map(|_| None).collect();
    let mut pending: Vec<usize> = (0..walk.len()).collect();
    let mut last: Vec<Edge> = Vec::new();
    let mut counters = crate::Counters::default();
    let found_in = |runs: &[Option<TreeRun>]| {
        let mut seen = FxHashSet::default();
        runs.iter()
            .flatten()
            .flat_map(|run| run.out.edges.iter().copied())
            .filter(|e| !known.contains(e) && seen.insert(*e))
            .collect::<Vec<Edge>>()
    };
    let mut n = 0;
    let end = loop {
        state.go(machine::Phase::Round {
            n,
            dirty: pending.len(),
        });
        let mut round = Machine::start(
            engine,
            log,
            &phase.name,
            machine::Round::Pending {
                n,
                trees: pending.len(),
            },
        );
        round.go(machine::Round::Walking(n));
        let at: Vec<Id<Tree>> = pending.iter().map(|&i| walk[i]).collect();
        let done = match phase.shared() {
            true => {
                let graph =
                    Graph::new(&engine.symbols, base.iter().copied().flatten().chain(&last));
                walk_shared(phase, sets, &at, &graph, engine, &scope)
            }
            false => walk_own(phase, sets, engine, &scope),
        };
        let done = match done {
            Ok(done) => done,
            Err(killed) if killed.kill != Kill::Cancelled => break Err(killed),
            Err(killed) => return Err(killed),
        };
        for (&i, mut run) in pending.iter().zip(done) {
            counters.add(&std::mem::take(&mut run.out.counters));
            let mut seen = FxHashSet::default();
            run.out
                .edges
                .retain(|e| !known.contains(e) && seen.insert(*e));
            runs[i] = Some(run);
        }
        let found = found_in(&runs);
        let (now, before): (FxHashSet<Edge>, FxHashSet<Edge>) = (
            found.iter().copied().collect(),
            last.iter().copied().collect(),
        );
        let changed: FxHashSet<End> = now
            .symmetric_difference(&before)
            .flat_map(|e| super::graph::ends(engine.symbols.edge_attributes(), e))
            .collect();
        last = found;
        pending = (0..walk.len())
            .filter(|&i| {
                runs[i]
                    .as_ref()
                    .is_some_and(|run| !run.reads.is_disjoint(&changed))
            })
            .collect();
        round.end(machine::Round::Committed(n));
        let dirty: Vec<Id<Tree>> = pending.iter().map(|&i| walk[i]).collect();
        engine.on(Event::Checkpoint(Mark {
            machine: "round",
            of: &phase.name,
            at: n,
            dirty: &dirty,
            edges: &last,
        }));
        n += 1;
        if !phase.until_stable || pending.is_empty() {
            break Ok(None);
        }
        if n == super::MAX_FIXPOINT_ROUNDS as usize {
            break Ok(Some(n));
        }
    };
    let mut out = Out {
        edges: found_in(&runs),
        counters,
        ..Out::default()
    };
    for run in runs.into_iter().flatten() {
        out.rows.extend(run.out.rows);
    }
    let end = match end {
        Ok(None) => machine::End::Stable(out),
        Ok(Some(rounds)) => machine::End::Capped {
            out,
            cut: crate::sentinel::Cut::new(
                phase.name.clone(),
                "",
                rounds,
                super::MAX_FIXPOINT_ROUNDS as usize,
            ),
        },
        Err(killed) => machine::End::Killed { killed, kept: out },
    };
    state.end(end.status());
    Ok(end)
}

/// What one group's walk of a phase wrote, and the graph ends it read.
#[derive(Default)]
struct TreeRun {
    out: Out,
    reads: FxHashSet<End>,
}

impl TreeRun {
    fn add(&mut self, run: &mut Run<'_>) -> Result<(), Killed> {
        self.out
            .extend(run.end().map_err(|killed| run.engine.killed(killed))?);
        self.reads.extend(run.graph_reads.take());
        Ok(())
    }
}

/// The number of trees of the group whose own tree is `ti`: it and the trees
/// mounted in it, which follow it.
fn group_len(trees: Trees<'_>, ti: Id<Tree>, end: u32) -> u32 {
    1 + (ti.get() + 1..end)
        .take_while(|&t| trees.get(Id::new(t)).mount.is_some())
        .count() as u32
}

/// Walks the groups whose own trees are `at` in place, each reading every
/// tree of the sets the phase reads and the edges of `graph`.
fn walk_shared(
    phase: &Phase,
    sets: &[Set],
    at: &[Id<Tree>],
    graph: &Graph,
    engine: &Engine,
    scope: &Sentinel,
) -> Result<Vec<TreeRun>, Killed> {
    let parts: SmallVec<[Part; 4]> = sets.iter().map(Set::part).collect();
    let trees = Trees::Sets(&parts, phase.walks.0 | phase.reads.0);
    let indexed = Indexed::new(phase, trees, engine, scope);
    at.par_iter()
        .map(|&top| {
            let end = trees.range(trees.set_of(top)).end;
            let len = group_len(trees, top, end);
            let budget = tree_budget(phase, engine, &trees.get(top).label);
            let meter = Meter::new(scope, &budget);
            let mut done = TreeRun::default();
            engine.on(Event::TreeStart {
                phase: &phase.name,
                label: &trees.get(top).label,
            });
            for ti in (top.get()..top.get() + len).map(Id::new) {
                for (rules, passes) in walks(phase, engine, trees, ti) {
                    let mut walk = Walk::new(passes);
                    while !walk.ended() {
                        let input = Reading {
                            trees,
                            ti,
                            rules,
                            graph: Some(graph),
                            indexed: Some(&indexed),
                            meter: &meter,
                        };
                        let mut run = Run::new(input, phase, engine);
                        run.start_modules();
                        segment(&mut run, &mut walk);
                        done.add(&mut run)?;
                    }
                }
            }
            group_end(engine, &meter)?;
            Ok(done)
        })
        .collect::<Vec<_>>()
        .into_iter()
        .collect()
}

/// Walks each group of the one set the phase walks, committing its writes
/// between segments; a group's trees see each other and the sets the phase
/// reads. A tree a walk mounts joins its group and walks in turn.
fn walk_own(
    phase: &Phase,
    sets: &mut [Set],
    engine: &Engine,
    scope: &Sentinel,
) -> Result<Vec<TreeRun>, Killed> {
    let set = phase.walks.iter().next().expect("a phase walks a tree set");
    let (before, rest) = sets.split_at_mut(set.index());
    let (mine, after) = rest.split_first_mut().expect("every tree set has an entry");
    let (before, after) = (&*before, &*after);
    let start: u32 = before.iter().map(|s| s.len() as u32).sum();
    let around = Around {
        before,
        after,
        start,
        reads: phase.reads.0 | crate::TreeSets::only(set).0,
    };
    match mine {
        Set::Building(mine) => walk_set(phase, engine, scope, &around, mine, None),
        Set::Frozen { trees, caches, .. } => {
            walk_set(phase, engine, scope, &around, trees, Some(caches))
        }
    }
}

/// Walks each group of `mine`, the set `around` surrounds.
fn walk_set<S: Commit>(
    phase: &Phase,
    engine: &Engine,
    scope: &Sentinel,
    around: &Around<'_>,
    mine: &mut Vec<Tree<S>>,
    caches: Option<&mut Vec<IndexCache>>,
) -> Result<Vec<TreeRun>, Killed> {
    let start = around.start;
    let mut groups: Vec<Vec<Tree<S>>> = Vec::new();
    for tree in std::mem::take(mine) {
        match (tree.mount, groups.last_mut()) {
            (Some(_), Some(group)) => group.push(tree),
            _ => groups.push(vec![tree]),
        }
    }
    let mut own: Vec<IndexCache> = Vec::new();
    let caches = caches.unwrap_or(&mut own);
    caches.resize_with(groups.len(), IndexCache::default);
    let mut offsets = Vec::with_capacity(groups.len());
    let mut walked = Vec::with_capacity(groups.len());
    groups
        .par_iter_mut()
        .zip(caches.par_iter_mut())
        .map(|(group, cache)| walk_group(phase, engine, scope, around, group, cache))
        .collect_into_vec(&mut walked);
    let mut at = start;
    for group in &groups {
        offsets.push(at);
        at += group.len() as u32;
    }
    *mine = groups.into_iter().flatten().collect();
    walked
        .into_iter()
        .zip(offsets)
        .map(|(done, offset)| {
            let mut done = done?;
            let to = |ti: Id<Tree>| Id::new(ti.get() - start + offset);
            done.out.edges.iter_mut().for_each(|e| {
                e.from_tree = to(e.from_tree);
                e.to_tree = to(e.to_tree);
            });
            Ok(done)
        })
        .collect()
}

/// The tree sets around the one a phase walks, and how its walks see them.
struct Around<'a> {
    before: &'a [Set],
    after: &'a [Set],
    /// Where the walked group's trees start in the walk's view.
    start: u32,
    reads: u64,
}

/// Walks one group's trees in order, `group[0]` its own; edges name the trees
/// from `around.start`, as the walk's view numbers them.
fn walk_group<S: Commit>(
    phase: &Phase,
    engine: &Engine,
    scope: &Sentinel,
    around: &Around<'_>,
    group: &mut Vec<Tree<S>>,
    cache: &mut IndexCache,
) -> Result<TreeRun, Killed> {
    let &Around {
        before,
        after,
        start,
        reads,
    } = around;
    let budget = tree_budget(phase, engine, &group[0].label);
    let meter = Meter::new(scope, &budget);
    let mut done = TreeRun::default();
    engine.on(Event::TreeStart {
        phase: &phase.name,
        label: &group[0].label,
    });
    let mut k = 0;
    while k < group.len() {
        let ti = Id::new(start + k as u32);
        let ones = vec![0; group.len()];
        let plan: Vec<(usize, Vec<&Pass>)> = {
            let parts = view(before, S::part(group, cache, &ones), after);
            walks(phase, engine, Trees::Sets(&parts, reads), ti)
        };
        for (rules, passes) in plan {
            let mut walk = Walk::new(passes);
            while !walk.ended() {
                let writes = {
                    let parts = view(before, S::part(group, cache, &ones), after);
                    let trees = Trees::Sets(&parts, reads);
                    let indexed = Indexed::new(phase, trees, engine, scope);
                    let input = Reading {
                        trees,
                        ti,
                        rules,
                        graph: None,
                        indexed: Some(&indexed),
                        meter: &meter,
                    };
                    let mut run = Run::new(input, phase, engine);
                    run.start_modules();
                    let writes = segment(&mut run, &mut walk);
                    done.add(&mut run)?;
                    writes
                };
                if !writes.is_empty() {
                    let writes = writes.into_iter().filter_map(S::take).collect();
                    *cache = IndexCache::default();
                    walk.commit(|pass| S::commit(group, k, pass, engine, &budget, writes));
                }
            }
        }
        S::walked(&mut group[k]);
        k += 1;
    }
    group_end(engine, &meter)?;
    Ok(done)
}

/// Ends a group's walk: the stop its budget hit, if any, else the group's event.
fn group_end(engine: &Engine, meter: &Meter<'_>) -> Result<(), Killed> {
    match meter.take() {
        Some(killed) => Err(engine.killed(killed)),
        None => {
            engine.on(Event::TreeEnd);
            Ok(())
        }
    }
}

/// Every tree set's trees, with `group`'s trees alone in place of its own set.
fn view<'a>(before: &'a [Set], group: Part<'a>, after: &'a [Set]) -> SmallVec<[Part<'a>; 4]> {
    let mut parts: SmallVec<[Part; 4]> = before.iter().map(Set::part).collect();
    parts.push(group);
    parts.extend(after.iter().map(Set::part));
    parts
}

/// How a phase's writes land on trees in stage `S`.
trait Commit: Stage + Sized + Send + Sync {
    fn part<'a>(trees: &'a [Tree<Self>], cache: &'a IndexCache, group: &'a [u32]) -> Part<'a>;

    /// The write `edit` makes in this stage, if it makes one.
    fn take(edit: Edit) -> Option<Self::Write>;

    /// Applies one node's writes to `group[k]` in order; whether a build
    /// replaced it.
    fn commit(
        group: &mut Vec<Tree<Self>>,
        k: usize,
        pass: &Pass,
        engine: &Engine,
        budget: &Sentinel,
        writes: Writes<Self>,
    ) -> bool;

    /// Ends a tree's walk, once no id the walk held is live.
    fn walked(_: &mut Tree<Self>) {}
}

impl Commit for Building {
    fn part<'a>(trees: &'a [Tree<Building>], _: &'a IndexCache, _: &'a [u32]) -> Part<'a> {
        Part::Building(trees)
    }

    fn take(edit: Edit) -> Option<Edit> {
        Some(edit)
    }

    /// Builds read their case's captures before any write lands.
    fn commit(
        group: &mut Vec<Tree<Building>>,
        k: usize,
        pass: &Pass,
        engine: &Engine,
        budget: &Sentinel,
        writes: Writes<Building>,
    ) -> bool {
        let symbols = &engine.symbols;
        let mut caps: Vec<Vec<Nodes>> = writes
            .iter()
            .filter_map(|w| match w {
                Edit::Build { template, at, .. } => Some(captures(
                    &group[k],
                    symbols,
                    pass,
                    &pass.templates[usize::from(*template)],
                    *at,
                )),
                _ => None,
            })
            .collect();
        caps.reverse();
        for write in writes {
            match write {
                Edit::Tag(t) => tag(&mut group[k], t),
                Edit::Parse { at, frontend } => mount(group, k, engine, at, frontend, budget),
                Edit::Build { template, at, syms } => {
                    let t = &pass.templates[usize::from(template)];
                    let caps = caps.pop().unwrap_or_default();
                    if build(&mut group[k], symbols, t, at, &caps, &syms) {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn walked(tree: &mut Tree<Building>) {
        tree.recycle();
    }
}

impl Commit for Frozen {
    fn part<'a>(trees: &'a [Tree], cache: &'a IndexCache, group: &'a [u32]) -> Part<'a> {
        Part::Frozen {
            trees,
            caches: std::slice::from_ref(cache),
            group,
        }
    }

    fn take(edit: Edit) -> Option<Tag> {
        let Edit::Tag(t) = edit else { return None };
        Some(t)
    }

    fn commit(
        group: &mut Vec<Tree>,
        k: usize,
        _: &Pass,
        _: &Engine,
        _: &Sentinel,
        writes: Writes<Frozen>,
    ) -> bool {
        for Tag { at, key, on, val } in writes {
            let at = first_of_kind(&group[k], at, on);
            crate::tree::tag(&mut group[k], at, key, val);
        }
        false
    }
}

fn tag(tree: &mut Tree<Building>, Tag { at, key, on, val }: Tag) {
    let at = first_of_kind(tree, at, on);
    tree.set_tag(at, key, val);
}

/// The walks of tree `ti`, as (rules, passes): a mounted tree first runs the
/// passes its group's rules run inside mounted trees, then its own rules'.
fn walks<'p>(
    phase: &'p Phase,
    engine: &Engine,
    trees: Trees<'_>,
    ti: Id<Tree>,
) -> Vec<(usize, Vec<&'p Pass>)> {
    let own = engine.rules_of(trees, ti);
    let mut out = Vec::with_capacity(2);
    if let Some(m) = trees.get(ti).mount {
        let host = engine.rules_of(trees, Id::new(ti.get() - m.pos));
        out.push((host, phase.mounted_passes(host).collect()));
    }
    out.push((own, phase.passes(own).collect()));
    out.retain(|(_, passes): &(usize, Vec<&Pass>)| !passes.is_empty());
    out
}

/// A walk of passes over one tree's own nodes.
struct Walk<'p> {
    passes: Vec<&'p Pass>,
    at: At,
}

/// Where a walk is: about to list a pass's nodes, firing them, or done.
enum At {
    Load {
        pass: usize,
        rounds: u32,
    },
    Firing {
        pass: usize,
        rounds: u32,
        nodes: Vec<Id<Node>>,
        at: usize,
        replaced: bool,
    },
    Ended,
}

impl<'p> Walk<'p> {
    fn new(passes: Vec<&'p Pass>) -> Self {
        Walk {
            passes,
            at: At::Load { pass: 0, rounds: 0 },
        }
    }

    fn ended(&self) -> bool {
        matches!(self.at, At::Ended)
    }

    /// Applies the last segment's writes with the pass that made them;
    /// `apply` says whether they replaced a node.
    fn commit(&mut self, apply: impl FnOnce(&'p Pass) -> bool) {
        if let At::Firing { pass, replaced, .. } = &mut self.at {
            *replaced |= apply(self.passes[*pass]);
        }
    }
}

/// Fires the walk from where it is until a node writes the tree, the pass
/// ends or the walk ends; the writes. A repeating pass walks again while it
/// replaces nodes.
fn segment<'t, 'p: 't>(run: &mut Run<'t>, walk: &mut Walk<'p>) -> Writes<Building> {
    let Walk { passes, at: state } = walk;
    loop {
        let (pass, node) = match state {
            At::Ended => return Vec::new(),
            At::Load { pass, rounds } => {
                let (pass, rounds) = (*pass, *rounds);
                let root = run
                    .input
                    .trees
                    .get(run.input.ti)
                    .root()
                    .metered(run.input.meter);
                let points = &run.input.trees.get(run.input.ti).mounts;
                let mut nodes: Vec<Id<Node>> = root
                    .subtree()
                    .map(|c| c.index())
                    .filter(|n| !points.iter().any(|&(at, _)| at == *n))
                    .collect();
                if passes[pass].post {
                    nodes.reverse();
                }
                *state = At::Firing {
                    pass,
                    rounds,
                    nodes,
                    at: 0,
                    replaced: false,
                };
                continue;
            }
            At::Firing {
                pass,
                rounds,
                nodes,
                at,
                replaced,
            } if *at == nodes.len() => {
                let (pass, rounds) = (*pass, *rounds);
                let again =
                    *replaced && passes[pass].repeat && rounds + 1 < super::MAX_FIXPOINT_ROUNDS;
                *state = match again {
                    true if !run.step() => At::Ended,
                    true => At::Load {
                        pass,
                        rounds: rounds + 1,
                    },
                    false if pass + 1 == passes.len() => At::Ended,
                    false => At::Load {
                        pass: pass + 1,
                        rounds: 0,
                    },
                };
                if !again {
                    return Vec::new();
                }
                continue;
            }
            At::Firing {
                pass, nodes, at, ..
            } => {
                *at += 1;
                (passes[*pass], nodes[*at - 1])
            }
        };
        if !run.step() {
            *state = At::Ended;
            return Vec::new();
        }
        let tree = run.input.trees.get(run.input.ti);
        if tree.is_removed(node) || !pass.cases.tries(tree.node(node).kind) {
            continue;
        }
        let ti = run.input.ti;
        vm::fire(run, &pass.cases, pass.slots, Loc { ti, node });
        if !run.out.writes.is_empty() {
            return std::mem::take(&mut run.out.writes);
        }
    }
}

/// How deep mounts nest: a parse under this many is skipped.
const MAX_MOUNT_DEPTH: usize = 8;

/// Parses node `at` of `group[k]` with the frontend `name` names into a new
/// tree, its spans placed in the group, mounted at a mount point appended
/// under the node.
fn mount(
    group: &mut Vec<Tree<Building>>,
    k: usize,
    engine: &Engine,
    at: Id<Node>,
    name: u32,
    budget: &Sentinel,
) {
    let symbols = &engine.symbols;
    let depth = std::iter::successors(group[k].mount, |m| group[m.host as usize].mount).count();
    let Some(mounted) = engine.source_named(symbols.syms.resolve(name)) else {
        return;
    };
    if depth >= MAX_MOUNT_DEPTH {
        return;
    }
    let host = &group[k];
    let base = *host.node(at);
    let point = crate::tree::Node {
        kind: engine.pipeline.mount,
        named: true,
        sym: 0,
        ..base
    };
    let text = &host.source[base.start as usize..base.end as usize];
    let input = crate::Input {
        label: &host.label,
        text: Some(text),
    };
    let Ok((sub, _)) = mounted
        .source
        .build(&[input], symbols, &engine.config, budget)
    else {
        return;
    };
    let mut tree = Tree::new(point);
    tree.label = host.label.clone();
    tree.source = host.source.clone();
    let root = tree.root().index();
    tree.graft(root, Some(&sub), sub.root, |tree, into, _, node| {
        tree.append(into, shifted(node, &base))
    });
    let pos = group.len() as u32;
    tree.mount = Some(crate::tree::Mount {
        pos,
        host: k as u32,
        frontend: name,
    });
    let slot = group[k].append(at, point);
    group[k].mounts.push((slot, pos));
    group.push(tree);
}

/// A node of a tree parsed from `base`'s text, placed in `base`'s group.
fn shifted(mut node: crate::tree::Node, base: &crate::tree::Node) -> crate::tree::Node {
    if node.start_row == 0 {
        node.start_col += base.start_col;
    }
    if node.end_row == 0 {
        node.end_col += base.start_col;
    }
    node.start += base.start;
    node.end += base.start;
    node.start_row += base.start_row;
    node.end_row += base.start_row;
    node
}

/// The captures of a template's case at `at`, slot 0 holding the node.
fn captures(
    tree: &TreeData,
    symbols: &Symbols,
    pass: &Pass,
    t: &Template,
    at: Id<Node>,
) -> Vec<Nodes> {
    let mut caps: Vec<Cap> = Vec::new();
    if let Some(m) = &pass.cases.items[usize::from(t.case)].0 {
        m.capture(symbols, tree.cursor(at), &mut caps, &[]);
    }
    let mut nodes: Vec<Nodes> = caps
        .iter()
        .map(|cap| cap.iter().map(|l| l.node).collect())
        .collect();
    if nodes.is_empty() {
        nodes.push(SmallVec::new());
    }
    nodes[0] = SmallVec::from_elem(at, 1);
    nodes
}

/// Builds a template at `at`, its tag values then its texts in `syms`:
/// appended under the node, or in its place unless `unique` finds a sibling
/// with the same key. Whether it replaced the node.
fn build(
    tree: &mut Tree<Building>,
    symbols: &Symbols,
    t: &Template,
    at: Id<Node>,
    caps: &[Nodes],
    syms: &[Option<u32>],
) -> bool {
    let texts: Vec<u32> = syms[t.tags.len()..]
        .iter()
        .map(|s| s.unwrap_or(0))
        .collect();
    let target = at;
    if !t.replace {
        pattern::build(tree, symbols, target, &t.tpl, caps, None, &mut |i, _| {
            texts[i]
        });
        return false;
    }
    let mv = t.unique.is_none().then_some(target);
    let holder = tree.new_node(crate::tree::Node::default());
    let built = pattern::build(tree, symbols, holder, &t.tpl, caps, mv, &mut |i, _| {
        texts[i]
    });
    for &n in &built {
        tree.detach(n);
    }
    tree.remove_subtree(holder);
    if let Some(unique) = &t.unique
        && taken(tree, symbols, target, built.first().copied(), unique)
    {
        built.into_iter().for_each(|n| tree.remove_subtree(n));
        return false;
    }
    let first = built.first().copied();
    tree.replace(target, built);
    if let Some(root) = first {
        let root = first_of_kind(tree, root, t.tag_on.unwrap_or(0));
        for (&key, val) in t.tags.iter().zip(syms) {
            if let Some(val) = val {
                tree.set_tag(root, key, *val);
            }
        }
    }
    true
}

/// The first node of `kind` at or under `at` in source order; `at` itself
/// for kind 0 or when there is none.
fn first_of_kind(tree: &TreeData, at: Id<Node>, kind: u16) -> Id<Node> {
    if kind == 0 {
        return at;
    }
    tree.cursor(at)
        .subtree()
        .find(|n| n.kind() == kind)
        .map_or(at, |n| n.index())
}

/// Whether a sibling of `target` matching `unique` has the built node's key:
/// the text of the node `$ROOT` holds, `depth` levels under the matched node.
fn taken(
    tree: &TreeData,
    symbols: &Symbols,
    target: Id<Node>,
    built: Option<Id<Node>>,
    unique: &(Pat, u8, u16, usize),
) -> bool {
    let (pat, depth, kind, slots) = unique;
    let Some(built) = built else {
        return false;
    };
    let key = |at: Id<Node>| {
        let mut keyed = Vec::new();
        keyed_under(tree, at, *depth, *kind, &mut keyed);
        keyed
    };
    let wanted: Vec<_> = key(built)
        .into_iter()
        .map(|k| tree.cursor(k).sym_opt())
        .collect();
    let mut caps: Vec<Cap> = vec![SmallVec::new(); *slots];
    tree.parent(target).is_some_and(|parent| {
        tree.cursor(parent)
            .children()
            .map(|c| c.index())
            .filter(|&c| c != target)
            .any(|c| {
                key(c).into_iter().any(|k| {
                    wanted.contains(&tree.cursor(k).sym_opt())
                        && pattern::matches(
                            tree.cursor(c),
                            symbols,
                            Some(tree.cursor(k)),
                            pat,
                            &mut caps,
                            &[],
                        )
                })
            })
    })
}

fn keyed_under(tree: &TreeData, at: Id<Node>, depth: u8, kind: u16, out: &mut Vec<Id<Node>>) {
    if depth == 0 {
        if tree.cursor(at).kind() == kind {
            out.push(at);
        }
        return;
    }
    for kid in tree.cursor(at).children() {
        keyed_under(tree, kid.index(), depth - 1, kind, out);
    }
}

/// One group's piece of the declared index `id`, over its own tree from `root`
/// and the trees mounted in it: each match filed under its innermost
/// enclosing scope and under the whole group, as positions in the group.
pub(super) fn piece<'t>(
    phase: &'t Phase,
    run: &mut Run<'t>,
    root: Cursor<'_>,
    id: Id<crate::expr::IndexSpec>,
) -> crate::tree::Piece {
    let mut out = crate::tree::Piece::default();
    let mine: Vec<_> = phase.indexers.iter().filter(|i| i.id == id).collect();
    let slots = mine.iter().map(|i| i.at.slots.len()).max().unwrap_or(1);
    let mut w = Scratch::new(slots);
    for c in root.subtree() {
        for indexer in mine
            .iter()
            .filter(|i| i.at.kinds.iter().any(|&k| k == 0 || k == c.kind()))
        {
            if !w.matches(run, &indexer.at, c, &[]) {
                continue;
            }
            let at = (c.ti().get() - root.ti().get(), c.index());
            let owner = run
                .scope_above(Loc::from(c))
                .map_or(at, |l| (l.ti.get() - root.ti().get(), l.node));
            for key in indexer
                .key
                .eval(run, &w.vals)
                .iter()
                .filter_map(|&k| run.text_of(k))
            {
                out.entry((owner, key)).or_default().push(at);
                out.entry(((WHOLE, Id::new(WHOLE)), key))
                    .or_default()
                    .push(at);
            }
        }
    }
    out
}

/// The phase's per-tree budget, on thread CPU time; unbounded when the phase
/// declares none.
fn tree_budget(phase: &Phase, engine: &Engine, label: &str) -> Sentinel {
    let budget = phase
        .budget
        .tree
        .as_deref()
        .and_then(|name| engine.config.budget(name));
    Sentinel::new(phase.label, label, budget).on_thread_cpu()
}

/// A phase's per-scope budget, a child of `run`.
pub fn scope_budget(phase: &Phase, engine: &Engine, run: &Sentinel) -> Sentinel {
    let budget = phase
        .budget
        .scope
        .as_deref()
        .and_then(|name| engine.config.budget(name));
    run.child(phase.label, "", budget)
}
