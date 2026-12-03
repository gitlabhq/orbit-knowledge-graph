use std::rc::Rc;

use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::observe::{Event, VmCounts};
use crate::pattern::{self, Cap, Nodes, Pat};
use crate::program::out::Out;
use crate::program::{Pass, Phase, Template, TreeSets};
use crate::run::{Engine, Log};
use crate::sentinel::schedule::Scheduler;
use crate::sentinel::{Axis, Meter, Stop};
use crate::tree::edit::{Edit, Tag};
use crate::tree::graph::{End as GraphEnd, Graph};
use crate::tree::symbols::Symbols;
use crate::tree::value::Loc;
use crate::tree::{Building, Edge, Frozen, IndexCache, NodeSpec, Part, Set, Tree, TreeData, Trees};
use crate::vm;
use crate::vm::fixpoint::Fixpoint;
use crate::vm::run::{Indexed, Reading, Rules, Run, SetMaps};

pub(crate) trait Walker: Send + Sync {
    fn phase(
        &self,
        phase: &Phase,
        sets: &mut [Set],
        base: &[&[Edge]],
        engine: &Engine,
        limits: &Meter,
        log: &Log<'_>,
    ) -> Result<End, Stop>;
}

pub(crate) struct PhaseWalk;

pub enum End {
    Stable(Out),
    Capped { out: Out, cut: Stop },
    Killed { killed: Stop, kept: Out },
}

impl End {
    pub fn out(&mut self) -> &mut Out {
        match self {
            End::Stable(out) | End::Capped { out, .. } | End::Killed { kept: out, .. } => out,
        }
    }
}

fn parts(sets: &[Set]) -> SmallVec<[Part<'_>; 4]> {
    sets.iter().map(Set::part).collect()
}

impl Walker for PhaseWalk {
    fn phase(
        &self,
        phase: &Phase,
        sets: &mut [Set],
        base: &[&[Edge]],
        engine: &Engine,
        budget: &Meter,
        log: &Log<'_>,
    ) -> Result<End, Stop> {
        budget.spend(0)?;
        let of = phase.name.as_str();
        log.go("phase", of, "", "start", None);
        let scope = budget.scope(
            &engine.image.config,
            phase.label,
            phase.budget.scope.as_deref(),
        );
        let attrs = &engine.image.declared.edge_attributes;
        let known: FxHashSet<Edge> = base.iter().copied().flatten().copied().collect();
        let reads = phase.walks.0 | phase.reads.0;
        let walk: Vec<Id<Tree>> = {
            let parts = parts(sets);
            let trees = Trees::Sets(&parts, reads);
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
        let mut fixpoint = Fixpoint::rounds();
        let maps = SetMaps::new(&engine.image);
        let end = loop {
            let n = fixpoint.round() as usize;
            let from = if n == 0 { "start" } else { "round" };
            log.go("phase", of, from, "round", Some(n));
            log.go("round", of, "", "pending", Some(n));
            log.go("round", of, "pending", "walking", Some(n));
            let done = match phase.shared() {
                true => {
                    let graph = Graph::new(attrs, base.iter().copied().flatten().chain(&last));
                    let parts = parts(sets);
                    let at: Vec<Id<Tree>> = pending.iter().map(|&i| walk[i]).collect();
                    let trees = Trees::Sets(&parts, reads);
                    let rules: Vec<usize> = (0..parts.iter().map(|p| p.len()).sum::<usize>())
                        .map(|ti| engine.rules_of(trees, Id::new(ti as u32)))
                        .collect();
                    walk_shared(
                        phase,
                        n,
                        &parts,
                        reads,
                        &at,
                        (&graph, &maps),
                        engine,
                        &scope,
                        &rules,
                    )
                }
                false => walk_own(phase, n, sets, engine, &scope),
            };
            let done = match done {
                Ok(done) => done,
                Err(killed) if killed.axis != Axis::Cancel => break Err(killed),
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
            let now: FxHashSet<Edge> = found.iter().copied().collect();
            let before: FxHashSet<Edge> = last.iter().copied().collect();
            let changed: FxHashSet<GraphEnd> = now
                .symmetric_difference(&before)
                .flat_map(|e| crate::tree::graph::ends(attrs, e))
                .collect();
            last = found;
            pending = (0..walk.len())
                .filter(|&i| {
                    runs[i]
                        .as_ref()
                        .is_some_and(|run| !run.reads.is_disjoint(&changed))
                })
                .collect();
            log.go("round", of, "walking", "committed", Some(n));
            engine.on(Event::Checkpoint {
                machine: "round",
                of,
                at: n,
                dirty: pending.len(),
                edges: last.len(),
            });
            if !phase.until_stable || pending.is_empty() {
                break Ok(None);
            }
            if !fixpoint.again() {
                break Ok(Some(fixpoint.cut(phase.name.clone())));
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
        let (to, end) = match end {
            Ok(None) => ("stable", End::Stable(out)),
            Ok(Some(cut)) => ("capped", End::Capped { out, cut }),
            Err(killed) => ("killed", End::Killed { killed, kept: out }),
        };
        log.go("phase", of, "round", to, Some(fixpoint.round() as usize));
        Ok(end)
    }
}

#[derive(Default)]
struct TreeRun {
    out: Out,
    reads: FxHashSet<GraphEnd>,
    memo_entries: u64,
}

impl TreeRun {
    fn add(&mut self, run: &mut Run<'_>) -> Result<(), Stop> {
        self.memo_entries += run.memo.entries.len() as u64;
        self.out.extend(run.end()?);
        self.reads.extend(std::mem::take(&mut run.graph_reads));
        Ok(())
    }

    fn counts(&self, meter: &Meter) -> VmCounts {
        let mut counts = VmCounts {
            steps: meter.ticks(),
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

trait Group {
    fn view(&self) -> SmallVec<[Part<'_>; 4]>;

    fn len(&self) -> usize;

    fn apply(
        &mut self,
        k: usize,
        pass: &Pass,
        engine: &Engine,
        budget: &Meter,
        writes: Vec<Edit>,
    ) -> bool;

    fn walked(&mut self, _k: usize) {}
}

struct Shared<'a> {
    parts: &'a [Part<'a>],
    len: usize,
}

impl Group for Shared<'_> {
    fn view(&self) -> SmallVec<[Part<'_>; 4]> {
        self.parts.iter().copied().collect()
    }

    fn len(&self) -> usize {
        self.len
    }

    fn apply(&mut self, _: usize, _: &Pass, _: &Engine, _: &Meter, _: Vec<Edit>) -> bool {
        false
    }
}

struct Own<'a, S> {
    before: &'a [Set],
    after: &'a [Set],
    trees: Vec<Tree<S>>,
    cache: &'a mut IndexCache,
    ones: Vec<u32>,
}

impl<S> Own<'_, S> {
    fn around<'s>(&'s self, mine: Part<'s>) -> SmallVec<[Part<'s>; 4]> {
        let mut parts = parts(self.before);
        parts.push(mine);
        parts.extend(self.after.iter().map(Set::part));
        parts
    }
}

impl Group for Own<'_, Building> {
    fn view(&self) -> SmallVec<[Part<'_>; 4]> {
        self.around(Part::Building(&self.trees))
    }

    fn len(&self) -> usize {
        self.trees.len()
    }

    fn apply(
        &mut self,
        k: usize,
        pass: &Pass,
        engine: &Engine,
        budget: &Meter,
        writes: Vec<Edit>,
    ) -> bool {
        engine
            .observer
            .span("index clear", || *self.cache = IndexCache::default());
        let group = &mut self.trees;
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
                Edit::Tag(t) => {
                    let at = first_of_kind(&group[k], t.at, t.on);
                    group[k].set_tag(at, t.key, t.val);
                }
                Edit::Parse { at, frontend } => engine
                    .observer
                    .span("graft", || mount(group, k, engine, at, frontend, budget)),
                Edit::Build { template, at, syms } => {
                    let t = &pass.templates[usize::from(template)];
                    let caps = caps.pop().unwrap_or_default();
                    let built = engine.observer.span("build", || {
                        build(&mut group[k], symbols, t, at, &caps, &syms)
                    });
                    if built {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn walked(&mut self, k: usize) {
        self.trees[k].recycle();
    }
}

impl Group for Own<'_, Frozen> {
    fn view(&self) -> SmallVec<[Part<'_>; 4]> {
        self.around(Part::Frozen {
            trees: &self.trees,
            caches: std::slice::from_ref(&*self.cache),
            group: &self.ones,
        })
    }

    fn len(&self) -> usize {
        self.trees.len()
    }

    fn apply(&mut self, k: usize, _: &Pass, engine: &Engine, _: &Meter, writes: Vec<Edit>) -> bool {
        engine
            .observer
            .span("index clear", || *self.cache = IndexCache::default());
        for write in writes {
            if let Edit::Tag(Tag { at, key, on, val }) = write {
                let at = first_of_kind(&self.trees[k], at, on);
                crate::tree::tag(&mut self.trees[k], at, key, val);
            }
        }
        false
    }
}

#[expect(clippy::too_many_arguments, reason = "the walk's inputs")]
fn walk_shared(
    phase: &Phase,
    round: usize,
    parts: &[Part<'_>],
    reads: u64,
    at: &[Id<Tree>],
    (graph, sets): (&Graph, &SetMaps),
    engine: &Engine,
    scope: &Meter,
    rules: &[usize],
) -> Result<Vec<TreeRun>, Stop> {
    let trees = Trees::Sets(parts, reads);
    Scheduler::ambient()
        .map(at.to_vec(), |top| {
            let end = trees.range(trees.set_of(top)).end;
            let len = 1
                + (top.get() + 1..end)
                    .take_while(|&t| trees.get(Id::new(t)).mount.is_some())
                    .count();
            let mut group = Shared { parts, len };
            let at = top.index();
            walk_group(
                phase,
                round,
                engine,
                scope,
                &mut group,
                top.get(),
                reads,
                Some((graph, sets)),
                (&rules[..at], &rules[at + len..]),
            )
        })
        .into_iter()
        .collect()
}

fn walk_own(
    phase: &Phase,
    round: usize,
    sets: &mut [Set],
    engine: &Engine,
    scope: &Meter,
) -> Result<Vec<TreeRun>, Stop> {
    let set = phase.walks.iter().next().expect("a phase walks a tree set");
    let rules = {
        let parts = parts(sets);
        let trees = Trees::Sets(&parts, 0);
        let start: usize = sets[..set.index()].iter().map(Set::len).sum();
        let end = start + sets[set.index()].len();
        let total: usize = sets.iter().map(Set::len).sum();
        let of = |r: std::ops::Range<usize>| {
            r.map(|ti| engine.rules_of(trees, Id::new(ti as u32)))
                .collect::<Vec<usize>>()
        };
        [of(0..start), of(end..total)]
    };
    let (before, rest) = sets.split_at_mut(set.index());
    let (mine, after) = rest.split_first_mut().expect("every tree set has an entry");
    let at = Around {
        before,
        after,
        start: before.iter().map(|s| s.len() as u32).sum(),
        reads: phase.reads.0 | TreeSets::only(set).0,
        rules,
    };
    match mine {
        Set::Building(trees) => walk_set(phase, round, engine, scope, &at, trees, &mut Vec::new()),
        Set::Frozen { trees, caches, .. } => {
            walk_set(phase, round, engine, scope, &at, trees, caches)
        }
    }
}

struct Around<'a> {
    before: &'a [Set],
    after: &'a [Set],
    start: u32,
    reads: u64,
    rules: [Vec<usize>; 2],
}

fn walk_set<S: Send + Sync>(
    phase: &Phase,
    round: usize,
    engine: &Engine,
    scope: &Meter,
    at: &Around<'_>,
    mine: &mut Vec<Tree<S>>,
    caches: &mut Vec<IndexCache>,
) -> Result<Vec<TreeRun>, Stop>
where
    for<'c> Own<'c, S>: Group,
{
    let mut groups: Vec<Vec<Tree<S>>> = Vec::new();
    for tree in std::mem::take(mine) {
        match (tree.mount, groups.last_mut()) {
            (Some(_), Some(group)) => group.push(tree),
            _ => groups.push(vec![tree]),
        }
    }
    caches.resize_with(groups.len(), IndexCache::default);
    let walked = Scheduler::ambient().map(
        groups.into_iter().zip(caches.iter_mut()).collect(),
        |(trees, cache)| {
            let ones = vec![0; trees.len()];
            let mut own = Own {
                before: at.before,
                after: at.after,
                trees,
                cache,
                ones,
            };
            let done = walk_group(
                phase,
                round,
                engine,
                scope,
                &mut own,
                at.start,
                at.reads,
                None,
                (&at.rules[0], &at.rules[1]),
            );
            (own.trees, done)
        },
    );
    let mut offset = at.start;
    let mut out = Vec::with_capacity(walked.len());
    for (trees, done) in walked {
        let to = |ti: Id<Tree>| Id::new(ti.get() - at.start + offset);
        out.push(done.map(|mut done| {
            done.out.edges.iter_mut().for_each(|e| {
                e.from_tree = to(e.from_tree);
                e.to_tree = to(e.to_tree);
            });
            done
        }));
        offset += trees.len() as u32;
        mine.extend(trees);
    }
    out.into_iter().collect()
}

#[expect(clippy::too_many_arguments, reason = "the walk's inputs")]
fn walk_group(
    phase: &Phase,
    round: usize,
    engine: &Engine,
    scope: &Meter,
    group: &mut impl Group,
    start: u32,
    reads: u64,
    shared: Option<(&Graph, &SetMaps)>,
    around: (&[usize], &[usize]),
) -> Result<TreeRun, Stop> {
    let graph = shared.map(|(graph, _)| graph);
    let label = Trees::Sets(&group.view(), reads)
        .get(Id::new(start))
        .label
        .clone();
    let budget = Meter::tree(
        &engine.image.config,
        phase.label,
        phase.budget.tree.as_deref(),
        &label,
    );
    let meter = budget.under(scope);
    let mut done = TreeRun::default();
    engine.on(Event::Enter {
        phase: &phase.name,
        round: Some(round),
        tree: &label,
    });
    let image = &engine.image;
    let walked = (|| {
        let mut k = 0;
        while k < group.len() {
            let ti = Id::new(start + k as u32);
            let plan = walks(phase, engine, Trees::Sets(&group.view(), reads), ti);
            let mut preorder: Option<Rc<[Id<NodeSpec>]>> = None;
            for (rules, passes) in plan {
                'passes: for pass in passes {
                    let lacking = pass.cases.any.is_empty() && {
                        let parts = group.view();
                        let tree = Trees::Sets(&parts, reads).get(ti);
                        pass.cases.by_kind.keys().all(|&kind| tree.lacks(kind))
                    };
                    if lacking {
                        continue;
                    }
                    let (mut nodes, mut at, mut fixpoint, mut replaced) =
                        (None, 0, Fixpoint::rounds(), false);
                    loop {
                        let (writes, ended) = {
                            let parts = group.view();
                            let trees = Trees::Sets(&parts, reads);
                            let mine: Vec<usize> = (0..group.len() as u32)
                                .map(|j| engine.rules_of(trees, Id::new(start + j)))
                                .collect();
                            let per_tree = Rules {
                                before: around.0,
                                mine: &mine,
                                after: around.1,
                            };
                            let o = &engine.observer;
                            let own;
                            let sets = match shared {
                                Some((_, sets)) => sets,
                                None => {
                                    own = SetMaps::new(image);
                                    &own
                                }
                            };
                            let indexed = o.span("indexed", || Indexed::new(per_tree, scope, sets));
                            let input = Reading {
                                trees,
                                ti,
                                rules,
                                graph,
                                indexed: Some(&indexed),
                                meter: &meter,
                            };
                            let mut run =
                                o.span("run", || Run::new(input, phase, image, &engine.hooks, o));
                            run.start_modules();
                            let mut found = (Vec::new(), None);
                            loop {
                                let nodes = nodes.get_or_insert_with(|| {
                                    preorder
                                        .get_or_insert_with(|| {
                                            o.span("order", || order(trees, ti, &meter))
                                        })
                                        .clone()
                                });
                                if at == nodes.len() {
                                    if !(replaced && pass.repeat && fixpoint.again()) {
                                        found.1 = Some(false);
                                        break;
                                    }
                                    if !meter.flush() {
                                        found.1 = Some(true);
                                        break;
                                    }
                                    let fresh = o.span("order", || order(trees, ti, &meter));
                                    preorder = Some(fresh.clone());
                                    (*nodes, at, replaced) = (fresh, 0, false);
                                    continue;
                                }
                                if !meter.flush() {
                                    found.1 = Some(true);
                                    break;
                                }
                                let node = match pass.post {
                                    true => nodes[nodes.len() - 1 - at],
                                    false => nodes[at],
                                };
                                at += 1;
                                let tree = trees.get(ti);
                                let cases = pass
                                    .cases
                                    .by_kind
                                    .get(&tree.node(node).kind)
                                    .unwrap_or(&pass.cases.any);
                                if tree.is_removed(node) || cases.is_empty() {
                                    continue;
                                }
                                vm::fire(&mut run, &pass.cases, pass.slots, Loc { ti, node });
                                if !run.out.writes.is_empty() {
                                    found.0 = std::mem::take(&mut run.out.writes);
                                    break;
                                }
                            }
                            done.add(&mut run)?;
                            found
                        };
                        match ended {
                            Some(true) => break 'passes,
                            Some(false) => break,
                            None => {
                                let o = &engine.observer;
                                o.span("walk restart", || ());
                                if writes
                                    .iter()
                                    .any(|w| matches!(w, Edit::Build { .. } | Edit::Parse { .. }))
                                {
                                    preorder = None;
                                }
                                replaced |= o.span("apply", || {
                                    group.apply(k as usize, pass, engine, &budget, writes)
                                })
                            }
                        }
                    }
                }
            }
            group.walked(k);
            k += 1;
        }
        match meter.take() {
            Some(killed) => Err(killed),
            None => Ok(()),
        }
    })();
    engine.exit(walked, done.counts(&meter)).map(|()| done)
}

fn order(trees: Trees<'_>, ti: Id<Tree>, meter: &Meter) -> Rc<[Id<NodeSpec>]> {
    let tree = trees.get(ti);
    tree.root()
        .metered(meter)
        .subtree()
        .map(|c| c.index())
        .filter(|n| !tree.mounts.contains_key(n))
        .collect()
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

const MAX_MOUNT_DEPTH: usize = 8;

fn mount(
    group: &mut Vec<Tree<Building>>,
    k: usize,
    engine: &Engine,
    at: Id<NodeSpec>,
    name: u32,
    budget: &Meter,
) {
    let frontend = engine.image.symbols.syms.name(name);
    let unmounted = |reason: &str| {
        engine.on(Event::Unmounted {
            tree: &group[k].label,
            frontend,
            reason,
        })
    };
    let depth = std::iter::successors(group[k].mount, |m| group[m.host as usize].mount).count();
    let Some(route) = engine.frontend.named(frontend) else {
        return unmounted("unknown_frontend");
    };
    if depth >= MAX_MOUNT_DEPTH {
        return unmounted("too_deep");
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
    let built = engine.frontend.build(
        crate::run::Route::Input(route),
        &[input],
        engine.vocab(),
        &engine.image.config,
        budget,
    );
    let crate::tree::TreeBuilder(sub) = match built {
        Ok((tree, _)) => tree,
        Err(stop) => return unmounted(&stop.label),
    };
    let mut tree = Tree::new(point);
    tree.label = host.label.clone();
    tree.source = host.source.clone();
    tree.guards = host.guards.clone();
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
    group[k].mounts.insert(slot, pos);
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
