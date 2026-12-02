use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::base::state::{Stage, Writes};
use crate::observe::Mark;
use crate::observe::{Event, Vm, VmCounts};
use crate::pattern::{self, Cap, Nodes, Pat};
use crate::program::out::Out;
use crate::program::{Pass, Phase, Template};
use crate::run::Engine;
use crate::run::machine::{self, Log, Machine};
use crate::sentinel::schedule::Scheduler;
use crate::sentinel::{Kill, Limits, Of, Reason, TreeMeter};
use crate::tree::Edge;
use crate::tree::Tree;
use crate::tree::Trees;
use crate::tree::edit::Edit;
use crate::tree::edit::Tag;
use crate::tree::graph::End;
use crate::tree::graph::Graph;
use crate::tree::symbols::Symbols;
use crate::tree::value::Loc;
use crate::tree::{Building, Frozen, IndexCache, NodeSpec, Part, Set, TreeData};
use crate::vm;
use crate::vm::run::Indexed;
use crate::vm::run::Reading;
use crate::vm::run::Run;

pub(crate) trait Walker: Send + Sync {
    fn phase(
        &self,
        phase: &Phase,
        sets: &mut [Set],
        base: &[&[Edge]],
        engine: &Engine,
        limits: &Limits,
        log: &Log,
    ) -> Result<machine::End, Kill>;
}

pub(crate) struct PhaseWalk;

impl Walker for PhaseWalk {
    fn phase(
        &self,
        phase: &Phase,
        sets: &mut [Set],
        base: &[&[Edge]],
        engine: &Engine,
        limits: &Limits,
        log: &Log,
    ) -> Result<machine::End, Kill> {
        run_phase(phase, sets, base, engine, limits, log)
    }
}

fn run_phase(
    phase: &Phase,
    sets: &mut [Set],
    base: &[&[Edge]],
    engine: &Engine,
    budget: &Limits,
    log: &Log,
) -> Result<machine::End, Kill> {
    budget.check()?;
    let mut state = Machine::start(engine, log, &phase.name, machine::Phase::Start);
    let scope = budget.derive(
        &engine.image.config,
        phase.label,
        phase.budget.scope.as_deref(),
        Of::Scope,
    );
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
    let mut counters = crate::program::counters::Counters::default();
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
                let graph = Graph::new(
                    &engine.image.declared.edge_attributes,
                    base.iter().copied().flatten().chain(&last),
                );
                walk_shared(phase, n, sets, &at, &graph, engine, &scope)
            }
            false => walk_own(phase, n, sets, engine, &scope),
        };
        let done = match done {
            Ok(done) => done,
            Err(killed) if killed.reason != Reason::Cancelled => break Err(killed),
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
            .flat_map(|e| crate::tree::graph::ends(&engine.image.declared.edge_attributes, e))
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
        if n == crate::program::MAX_FIXPOINT_ROUNDS as usize {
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
                crate::program::MAX_FIXPOINT_ROUNDS as usize,
            ),
        },
        Err(killed) => machine::End::Killed { killed, kept: out },
    };
    state.end(end.status());
    Ok(end)
}

#[derive(Default)]
struct TreeRun {
    out: Out,
    reads: FxHashSet<End>,
    memo_entries: u64,
}

impl TreeRun {
    fn add(&mut self, run: &mut Run<'_>) -> Result<(), Kill> {
        self.memo_entries += run.memo.entries.len() as u64;
        self.out.extend(run.end()?);
        self.reads.extend(run.graph_reads.take());
        Ok(())
    }

    fn counts(&self, meter: &TreeMeter<'_>) -> VmCounts {
        let mut counts = VmCounts {
            steps: meter.steps(),
            memo_entries: self.memo_entries,
            ..VmCounts::default()
        };
        for c in self.out.counters.entries.values() {
            counts.calls += c.calls;
            counts.hits += c.hits;
            counts.misses += c.misses;
        }
        counts
    }
}

fn walk_shared(
    phase: &Phase,
    round: usize,
    sets: &[Set],
    at: &[Id<Tree>],
    graph: &Graph,
    engine: &Engine,
    scope: &Limits,
) -> Result<Vec<TreeRun>, Kill> {
    let parts: SmallVec<[Part; 4]> = sets.iter().map(Set::part).collect();
    let trees = Trees::Sets(&parts, phase.walks.0 | phase.reads.0);
    let rules_of = |t: Trees<'_>, ti| engine.rules_of(t, ti);
    let indexed = Indexed::new(
        phase,
        trees,
        &engine.image,
        &engine.hooks,
        &engine.observer,
        &rules_of,
        &scope.run,
    );
    Scheduler::ambient()
        .map(at.to_vec(), |top| {
            let end = trees.range(trees.set_of(top)).end;
            let len = 1
                + (top.get() + 1..end)
                    .take_while(|&t| trees.get(Id::new(t)).mount.is_some())
                    .count() as u32;
            let budget = scope.derive(
                &engine.image.config,
                phase.label,
                phase.budget.tree.as_deref(),
                Of::Tree(&trees.get(top).label),
            );
            let meter = TreeMeter::new(&scope.run, &budget.run);
            let mut done = TreeRun::default();
            engine.on(Event::Vm(Vm::Enter {
                phase: &phase.name,
                round: Some(round),
                tree: &trees.get(top).label,
            }));
            let walked = (|| {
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
                            let mut run = Run::new(
                                input,
                                phase,
                                &engine.image,
                                &engine.hooks,
                                &engine.observer,
                            );
                            run.start_modules();
                            segment(&mut run, &mut walk);
                            done.add(&mut run)?;
                        }
                    }
                }
                group_end(&meter)
            })();
            engine.exit(walked, done.counts(&meter)).map(|()| done)
        })
        .into_iter()
        .collect()
}

fn walk_own(
    phase: &Phase,
    round: usize,
    sets: &mut [Set],
    engine: &Engine,
    scope: &Limits,
) -> Result<Vec<TreeRun>, Kill> {
    let set = phase.walks.iter().next().expect("a phase walks a tree set");
    let (before, rest) = sets.split_at_mut(set.index());
    let (mine, after) = rest.split_first_mut().expect("every tree set has an entry");
    let (before, after) = (&*before, &*after);
    let start: u32 = before.iter().map(|s| s.len() as u32).sum();
    let around = Around {
        before,
        after,
        start,
        reads: phase.reads.0 | crate::program::TreeSets::only(set).0,
    };
    match mine {
        Set::Building(mine) => walk_set(phase, round, engine, scope, &around, mine, None),
        Set::Frozen { trees, caches, .. } => {
            walk_set(phase, round, engine, scope, &around, trees, Some(caches))
        }
    }
}

fn walk_set<S: Commit>(
    phase: &Phase,
    round: usize,
    engine: &Engine,
    scope: &Limits,
    around: &Around<'_>,
    mine: &mut Vec<Tree<S>>,
    caches: Option<&mut Vec<IndexCache>>,
) -> Result<Vec<TreeRun>, Kill> {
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
    walked.extend(Scheduler::ambient().map(
        groups.iter_mut().zip(caches.iter_mut()).collect(),
        |(group, cache)| walk_group(phase, round, engine, scope, around, group, cache),
    ));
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

struct Around<'a> {
    before: &'a [Set],
    after: &'a [Set],
    start: u32,
    reads: u64,
}

fn walk_group<S: Commit>(
    phase: &Phase,
    round: usize,
    engine: &Engine,
    scope: &Limits,
    around: &Around<'_>,
    group: &mut Vec<Tree<S>>,
    cache: &mut IndexCache,
) -> Result<TreeRun, Kill> {
    let &Around {
        before,
        after,
        start,
        reads,
    } = around;
    let budget = scope.derive(
        &engine.image.config,
        phase.label,
        phase.budget.tree.as_deref(),
        Of::Tree(&group[0].label),
    );
    let meter = TreeMeter::new(&scope.run, &budget.run);
    let mut done = TreeRun::default();
    engine.on(Event::Vm(Vm::Enter {
        phase: &phase.name,
        round: Some(round),
        tree: &group[0].label,
    }));
    let walked = (|| {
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
                        let rules_of = |t: Trees<'_>, ti| engine.rules_of(t, ti);
                        let indexed = Indexed::new(
                            phase,
                            trees,
                            &engine.image,
                            &engine.hooks,
                            &engine.observer,
                            &rules_of,
                            &scope.run,
                        );
                        let input = Reading {
                            trees,
                            ti,
                            rules,
                            graph: None,
                            indexed: Some(&indexed),
                            meter: &meter,
                        };
                        let mut run =
                            Run::new(input, phase, &engine.image, &engine.hooks, &engine.observer);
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
        group_end(&meter)
    })();
    engine.exit(walked, done.counts(&meter)).map(|()| done)
}

fn group_end(meter: &TreeMeter<'_>) -> Result<(), Kill> {
    match meter.take() {
        Some(killed) => Err(killed),
        None => Ok(()),
    }
}

fn view<'a>(before: &'a [Set], group: Part<'a>, after: &'a [Set]) -> SmallVec<[Part<'a>; 4]> {
    let mut parts: SmallVec<[Part; 4]> = before.iter().map(Set::part).collect();
    parts.push(group);
    parts.extend(after.iter().map(Set::part));
    parts
}

trait Commit: Stage + Sized + Send + Sync {
    fn part<'a>(trees: &'a [Tree<Self>], cache: &'a IndexCache, group: &'a [u32]) -> Part<'a>;

    fn take(edit: Edit) -> Option<Self::Write>;

    fn commit(
        group: &mut Vec<Tree<Self>>,
        k: usize,
        pass: &Pass,
        engine: &Engine,
        budget: &Limits,
        writes: Writes<Self>,
    ) -> bool;

    fn walked(_: &mut Tree<Self>) {}
}

impl Commit for Building {
    fn part<'a>(trees: &'a [Tree<Building>], _: &'a IndexCache, _: &'a [u32]) -> Part<'a> {
        Part::Building(trees)
    }

    fn take(edit: Edit) -> Option<Edit> {
        Some(edit)
    }

    fn commit(
        group: &mut Vec<Tree<Building>>,
        k: usize,
        pass: &Pass,
        engine: &Engine,
        budget: &Limits,
        writes: Writes<Building>,
    ) -> bool {
        let symbols = &engine.image.symbols;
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
        _: &Limits,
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

struct Walk<'p> {
    passes: Vec<&'p Pass>,
    at: At,
}

enum At {
    Load {
        pass: usize,
        rounds: u32,
    },
    Firing {
        pass: usize,
        rounds: u32,
        nodes: Vec<Id<NodeSpec>>,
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

    fn commit(&mut self, apply: impl FnOnce(&'p Pass) -> bool) {
        if let At::Firing { pass, replaced, .. } = &mut self.at {
            *replaced |= apply(self.passes[*pass]);
        }
    }
}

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
                let mut nodes: Vec<Id<NodeSpec>> = root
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
                let again = *replaced
                    && passes[pass].repeat
                    && rounds + 1 < crate::program::MAX_FIXPOINT_ROUNDS;
                *state = match again {
                    true if !run.input.meter.check() => At::Ended,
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
        if !run.input.meter.check() {
            *state = At::Ended;
            return Vec::new();
        }
        let tree = run.input.trees.get(run.input.ti);
        if tree.is_removed(node)
            || pass
                .cases
                .by_kind
                .get(&tree.node(node).kind)
                .unwrap_or(&pass.cases.any)
                .is_empty()
        {
            continue;
        }
        let ti = run.input.ti;
        vm::fire(run, &pass.cases, pass.slots, Loc { ti, node });
        if !run.out.writes.is_empty() {
            return std::mem::take(&mut run.out.writes);
        }
    }
}

const MAX_MOUNT_DEPTH: usize = 8;

fn mount(
    group: &mut Vec<Tree<Building>>,
    k: usize,
    engine: &Engine,
    at: Id<NodeSpec>,
    name: u32,
    budget: &Limits,
) {
    let symbols = &engine.image.symbols;
    let depth = std::iter::successors(group[k].mount, |m| group[m.host as usize].mount).count();
    let Some(route) = engine.frontend.named(symbols.syms.name(name)) else {
        return;
    };
    if depth >= MAX_MOUNT_DEPTH {
        return;
    }
    let host = &group[k];
    let base = *host.node(at);
    let point = crate::tree::NodeSpec {
        kind: engine.image.pipeline.mount,
        named: true,
        sym: 0,
        ..base
    };
    let text = &host.source[base.start as usize..base.end as usize];
    let input = crate::run::Input {
        label: &host.label,
        text: Some(text),
    };
    let Ok((crate::tree::TreeBuilder(sub), _)) = engine.frontend.build(
        crate::run::Route::Input(route),
        &[input],
        engine.vocab(),
        &engine.image.config,
        budget,
    ) else {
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

fn shifted(mut node: crate::tree::NodeSpec, base: &crate::tree::NodeSpec) -> crate::tree::NodeSpec {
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

fn captures(
    tree: &TreeData,
    symbols: &Symbols,
    pass: &Pass,
    t: &Template,
    at: Id<NodeSpec>,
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

fn build(
    tree: &mut Tree<Building>,
    symbols: &Symbols,
    t: &Template,
    at: Id<NodeSpec>,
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
    let holder = tree.new_node(crate::tree::NodeSpec::default());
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

fn first_of_kind(tree: &TreeData, at: Id<NodeSpec>, kind: u16) -> Id<NodeSpec> {
    if kind == 0 {
        return at;
    }
    tree.cursor(at)
        .subtree()
        .find(|n| n.kind() == kind)
        .map_or(at, |n| n.index())
}

fn taken(
    tree: &TreeData,
    symbols: &Symbols,
    target: Id<NodeSpec>,
    built: Option<Id<NodeSpec>>,
    unique: &(Pat, u8, u16, usize),
) -> bool {
    let (pat, depth, kind, slots) = unique;
    let Some(built) = built else {
        return false;
    };
    let key = |at: Id<NodeSpec>| {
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

fn keyed_under(
    tree: &TreeData,
    at: Id<NodeSpec>,
    depth: u8,
    kind: u16,
    out: &mut Vec<Id<NodeSpec>>,
) {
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
