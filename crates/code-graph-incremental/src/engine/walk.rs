//! Runs a phase over tree sets. A pass fires its cases at each node in
//! order; edges and rows land when a round ends, tree writes before the next
//! node, since the walk reads the tree it writes.

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;
use u32;

use super::graph::End;
use super::observe::{self, observe};
use super::pattern::{self, Cap, Pat};
use super::program::{Pass, Phase, Scratch, Template};
use super::{Cursor, Graph, Indexed, Input, Loc, Out, Run, Tree, Trees, WHOLE, Write, vm};
use crate::engine::Engine;
use crate::intern::Lang;
use crate::sentinel::{Killed, Meter, Sentinel};
use crate::tree::Edge;

/// What a phase wrote, and the stop of the tree a budget stopped, if one did.
#[derive(Default)]
pub struct Ran {
    pub out: Out,
    pub stopped: Option<Killed>,
}

/// Runs `phase` over `sets`, one entry per tree set, each set's trees
/// numbered after the sets before it; `base` holds the edges the trees
/// already have. A phase whose walks read its own trees reruns, while it is
/// `until_stable`, the trees that read an end of an edge the last round
/// added or dropped; any other phase may write the trees it walks.
pub fn run_phase(
    phase: &Phase,
    sets: &mut [Vec<Tree>],
    base: &[Edge],
    engine: &Engine,
    budget: &Sentinel,
) -> Result<Ran, Killed> {
    budget.check()?;
    let mut obs = observe::open(engine, None);
    observe!(obs, phase_start());
    let scope = scope_budget(phase, engine, budget);
    let known: FxHashSet<Edge> = base.iter().copied().collect();
    let walk: Vec<u32> = {
        let parts: SmallVec<[&[Tree]; 4]> = sets.iter().map(Vec::as_slice).collect();
        let trees = Trees::Sets(&parts, phase.walks.0 | phase.reads.0);
        phase
            .walks
            .iter()
            .flat_map(|set| trees.range(set))
            .collect()
    };
    let mut runs: Vec<Option<FileRun>> = walk.iter().map(|_| None).collect();
    let mut pending: Vec<usize> = (0..walk.len()).collect();
    let (mut last, mut stopped): (Vec<Edge>, _) = (Vec::new(), None);
    let found_in = |runs: &[Option<FileRun>]| {
        let mut seen = FxHashSet::default();
        runs.iter()
            .flatten()
            .flat_map(|run| run.out.edges.iter().copied())
            .filter(|e| !known.contains(e) && seen.insert(*e))
            .collect::<Vec<Edge>>()
    };
    let mut round = 0;
    settle(|| {
        let mut obs = observe::open(engine, None);
        observe!(obs, round_start());
        let at: Vec<u32> = pending.iter().map(|&i| walk[i]).collect();
        let done = match phase.shared() {
            true => {
                let graph = Graph::new(&engine.lang, base.iter().chain(&last));
                walk_shared(phase, sets, &at, &graph, engine, &scope)
            }
            false => walk_own(phase, sets, engine, &scope),
        };
        let done = match done {
            Ok(done) => done,
            Err(killed) if !killed.cancelled => {
                stopped = Some(killed);
                return Ok(false);
            }
            Err(killed) => return Err(killed),
        };
        for (&i, run) in pending.iter().zip(done) {
            runs[i] = Some(run);
        }
        let found = found_in(&runs);
        let (now, before): (FxHashSet<Edge>, FxHashSet<Edge>) = (
            found.iter().copied().collect(),
            last.iter().copied().collect(),
        );
        let changed: FxHashSet<End> = now
            .symmetric_difference(&before)
            .flat_map(|e| super::graph::ends(engine.lang.edge_attributes(), e))
            .collect();
        observe!(obs, round_end(&phase.name, round, at.len(), &now, &before));
        round += 1;
        last = found;
        pending = (0..walk.len())
            .filter(|&i| {
                runs[i]
                    .as_ref()
                    .is_some_and(|run| !run.reads.is_disjoint(&changed))
            })
            .collect();
        Ok(phase.until_stable && !pending.is_empty())
    })?;
    let mut out = Out {
        edges: found_in(&runs),
        ..Out::default()
    };
    for run in runs.into_iter().flatten() {
        out.rows.extend(run.out.rows);
    }
    observe!(obs, phase_end(&phase.name));
    Ok(Ran { out, stopped })
}

/// Runs `round` until it reports no change, or the fixpoint bound.
fn settle<E>(mut round: impl FnMut() -> Result<bool, E>) -> Result<(), E> {
    for _ in 0..super::MAX_FIXPOINT_ROUNDS {
        if !round()? {
            break;
        }
    }
    Ok(())
}

/// What one tree's walk of a phase wrote, and the graph ends it read.
#[derive(Default)]
struct FileRun {
    out: Out,
    reads: FxHashSet<End>,
}

impl FileRun {
    fn add(&mut self, run: &mut Run<'_>) -> Result<(), Killed> {
        self.out.extend(run.end()?);
        self.reads.extend(run.graph_reads.take());
        Ok(())
    }
}

/// Walks the trees `at` in place, each reading every tree of the sets the
/// phase reads and the edges of `graph`.
fn walk_shared(
    phase: &Phase,
    sets: &[Vec<Tree>],
    at: &[u32],
    graph: &Graph,
    engine: &Engine,
    scope: &Sentinel,
) -> Result<Vec<FileRun>, Killed> {
    let parts: SmallVec<[&[Tree]; 4]> = sets.iter().map(Vec::as_slice).collect();
    let trees = Trees::Sets(&parts, phase.walks.0 | phase.reads.0);
    let indexed = Indexed::new(phase, trees, engine, scope);
    at.par_iter()
        .map(|&fi| {
            let mut tree = trees.get(fi);
            let file = tree_budget(phase, engine, &tree.label);
            let meter = Meter::new(scope, &file);
            let mut done = FileRun::default();
            let own = engine.rules_of(trees, fi);
            walk_tree(
                phase,
                engine,
                own,
                &mut tree,
                |t| t,
                &meter,
                |_, walk| {
                    while !walk.ended() {
                        let input = Input {
                            trees,
                            fi,
                            rules: walk.rules,
                            graph: Some(graph),
                            indexed: Some(&indexed),
                            meter: &meter,
                        };
                        let mut run = Run::new(input, phase, engine);
                        run.start_modules();
                        segment(&mut run, walk, engine);
                        done.add(&mut run)?;
                    }
                    Ok(())
                },
            )?;
            Ok(done)
        })
        .collect()
}

/// Walks each tree of the one set the phase walks, committing its writes
/// between segments; a tree sees itself and the sets the phase reads.
fn walk_own(
    phase: &Phase,
    sets: &mut [Vec<Tree>],
    engine: &Engine,
    scope: &Sentinel,
) -> Result<Vec<FileRun>, Killed> {
    let set = phase.walks.iter().next().expect("a phase walks a tree set");
    let (before, rest) = sets.split_at_mut(set);
    let (mine, after) = rest.split_first_mut().expect("every tree set has an entry");
    let (before, after) = (&*before, &*after);
    let start: u32 = before.iter().map(|s| s.len() as u32).sum();
    let reads = phase.reads.0 | 1 << set;
    mine.par_iter_mut()
        .enumerate()
        .map(|(at, tree)| {
            let file = tree_budget(phase, engine, &tree.label);
            let meter = Meter::new(scope, &file);
            let own = engine.rules_of(Trees::Sets(&view(before, tree, after), reads), start);
            let mut done = FileRun::default();
            walk_tree(
                phase,
                engine,
                own,
                tree,
                |t| t,
                &meter,
                |tree, walk| {
                    while !walk.ended() {
                        let writes = {
                            let parts = view(before, tree, after);
                            let trees = Trees::Sets(&parts, reads);
                            let indexed = Indexed::new(phase, trees, engine, scope);
                            let input = Input {
                                trees,
                                fi: start,
                                rules: walk.rules,
                                graph: None,
                                indexed: Some(&indexed),
                                meter: &meter,
                            };
                            let mut run = Run::new(input, phase, engine);
                            run.start_modules();
                            let writes = segment(&mut run, walk, engine);
                            done.add(&mut run)?;
                            writes
                        };
                        if !writes.is_empty() {
                            walk.commit(|pass| commit(tree, pass, engine, &file, writes));
                        }
                    }
                    tree.recycle();
                    Ok(())
                },
            )?;
            let fi = start + at as u32;
            done.out.edges.iter_mut().for_each(|e| *e = e.in_file(fi));
            Ok(done)
        })
        .collect()
}

/// Every tree set's trees, with `tree` alone in place of its own set.
fn view<'a>(
    before: &'a [Vec<Tree>],
    tree: &'a Tree,
    after: &'a [Vec<Tree>],
) -> SmallVec<[&'a [Tree]; 4]> {
    let mut parts: SmallVec<[&[Tree]; 4]> = before.iter().map(Vec::as_slice).collect();
    parts.push(std::slice::from_ref(tree));
    parts.extend(after.iter().map(Vec::as_slice));
    parts
}

/// Runs `walk` over each of a tree's walks in order: the tree under its own
/// rules, then each region under the passes its tree's rules run inside
/// regions and the rules of the frontend that built it. A region a walk
/// parses in gets its walks too.
fn walk_tree<'p, T>(
    phase: &'p Phase,
    engine: &Engine,
    own: usize,
    tree: &mut T,
    get: fn(&T) -> &Tree,
    meter: &Meter<'_>,
    mut walk: impl FnMut(&mut T, &mut Walk<'p>) -> Result<(), Killed>,
) -> Result<(), Killed> {
    let mut obs = observe::open(engine, None);
    observe!(obs, file_start());
    let mut done = FxHashSet::default();
    loop {
        let pending: Vec<_> = regions(get(tree).root().metered(meter), engine, own)
            .into_iter()
            .filter(|(root, _)| done.insert(*root))
            .collect();
        if pending.is_empty() {
            break;
        }
        for (region, rules) in pending {
            let inside = phase.region_passes(own).filter(|_| region != HOST);
            for (rules, passes) in [
                (own, inside.collect()),
                (rules, phase.passes(rules).collect()),
            ] {
                let passes: Vec<&Pass> = passes;
                if !passes.is_empty() {
                    walk(tree, &mut Walk::new(region, rules, passes))?;
                }
            }
        }
    }
    if let Some(killed) = meter.take() {
        return Err(killed);
    }
    let tree = get(tree);
    observe!(obs, file_end(&phase.name, &tree.label, tree.node_count()));
    Ok(())
}

/// A tree's regions: the tree itself under its own rules, then each region
/// node under the rules of the frontend that built it, in source order.
fn regions(root: Cursor<'_>, engine: &Engine, own: usize) -> Vec<(u32, usize)> {
    let lang = &engine.lang;
    let (kind, key) = (lang.tree_kinds().region, lang.syms.intern(REGION));
    let mut out = vec![(HOST, own)];
    for c in root.descendants().filter(|c| c.kind() == kind) {
        let found = c
            .tag(key)
            .and_then(|name| engine.frontend_named(lang.syms.resolve(name)));
        if let Some(mounted) = found {
            out.push((c.index(), mounted.rules));
        }
    }
    out
}

/// The region of a tree's own nodes, whatever its root is.
const HOST: u32 = u32::MAX;

/// The nodes of `region` in walk order: those whose nearest region at or
/// above them is it.
fn region_nodes(root: Cursor<'_>, regions: &[(u32, usize)], region: u32, post: bool) -> Vec<u32> {
    let mut nodes: Vec<u32> = root.subtree().map(|c| c.index()).collect();
    if post {
        nodes.reverse();
    }
    if regions.len() == 1 {
        return nodes;
    }
    let roots: FxHashSet<u32> = regions.iter().map(|(r, _)| *r).collect();
    let mut of: FxHashMap<u32, u32> = FxHashMap::default();
    of.insert(root.index(), HOST);
    for c in root.descendants() {
        let parent = c.parent().map_or(HOST, |p| of[&p.index()]);
        of.insert(
            c.index(),
            if roots.contains(&c.index()) {
                c.index()
            } else {
                parent
            },
        );
    }
    nodes
        .into_iter()
        .filter(|n| of.get(n) == Some(&region))
        .collect()
}

/// A walk of passes over one region.
struct Walk<'p> {
    region: u32,
    rules: usize,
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
        nodes: Vec<u32>,
        at: usize,
        replaced: bool,
    },
    Ended,
}

impl<'p> Walk<'p> {
    fn new(region: u32, rules: usize, passes: Vec<&'p Pass>) -> Self {
        Walk {
            region,
            rules,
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
fn segment<'t, 'p: 't>(run: &mut Run<'t>, walk: &mut Walk<'p>, engine: &Engine) -> Vec<Write> {
    let Walk {
        region,
        rules,
        passes,
        at: state,
    } = walk;
    loop {
        let (pass, node) = match state {
            At::Ended => return Vec::new(),
            At::Load { pass, rounds } => {
                let (pass, rounds) = (*pass, *rounds);
                let root = run
                    .input
                    .trees
                    .get(run.input.fi)
                    .root()
                    .metered(run.input.meter);
                let regions = regions(root, engine, *rules);
                let nodes = region_nodes(root, &regions, *region, passes[pass].post);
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
        let tree = run.input.trees.get(run.input.fi);
        if tree.is_removed(node) || !pass.cases.tries(tree.node(node).kind) {
            continue;
        }
        let fi = run.input.fi;
        vm::fire(run, &pass.cases, pass.slots, Loc { fi, node });
        if !run.out.writes.is_empty() {
            return std::mem::take(&mut run.out.writes);
        }
    }
}

/// Applies one node's tree writes in order; whether a build replaced it.
/// Builds read their case's captures before any write lands.
fn commit(
    tree: &mut Tree,
    pass: &Pass,
    engine: &Engine,
    budget: &Sentinel,
    writes: Vec<Write>,
) -> bool {
    let lang = &engine.lang;
    let mut caps: Vec<Vec<Cap>> = writes
        .iter()
        .filter_map(|w| match w {
            Write::Build { template, at, .. } => Some(captures(
                tree,
                lang,
                pass,
                &pass.templates[usize::from(*template)],
                *at,
            )),
            Write::Tag { .. } | Write::Parse { .. } => None,
        })
        .collect::<Vec<_>>();
    caps.reverse();
    for write in writes {
        match write {
            Write::Tag { at, key, on, val } => {
                let at = first_of_kind(tree, at, on);
                tree.set_tag(at, key, val);
            }
            Write::Parse { at, frontend } => {
                tree.indexes.clear();
                embed(tree, engine, at, frontend, budget);
            }
            Write::Build { template, at, syms } => {
                let t = &pass.templates[usize::from(template)];
                let caps = caps.pop().unwrap_or_default();
                tree.indexes.clear();
                if build(tree, lang, t, at, &caps, &syms) {
                    return true;
                }
            }
        }
    }
    false
}

/// How deep regions nest: a parse under this many is skipped.
const MAX_REGIONS: usize = 8;

/// Parses node `at`'s text with the frontend `name` names and grafts its tree
/// under the node, inside a region node tagged with the name.
fn embed(tree: &mut Tree, engine: &Engine, at: u32, name: u32, budget: &Sentinel) {
    let lang = &engine.lang;
    let region = lang.tree_kinds().region;
    let cursor = tree.cursor(at);
    let depth = std::iter::once(cursor)
        .chain(cursor.ancestors())
        .filter(|c| c.kind() == region)
        .count();
    let Some(mounted) = engine.frontend_named(lang.syms.resolve(name)) else {
        return;
    };
    if depth >= MAX_REGIONS {
        return;
    }
    let target = at;
    let base = *tree.node(target);
    let text = tree.source[base.start as usize..base.end as usize].to_owned();
    let label = tree.label.clone();
    let Ok((sub, _)) = mounted
        .frontend
        .parse(&text, &label, lang, &engine.limits, budget)
    else {
        return;
    };
    let wrapper = tree.append(
        target,
        crate::tree::Node {
            kind: region,
            named: true,
            sym: 0,
            ..base
        },
    );
    tree.set_tag(wrapper, lang.syms.intern(REGION), name);
    let root = tree.append(wrapper, shifted(*sub.node(sub.root), &base));
    let mut stack = vec![(sub.root, root)];
    while let Some((from, into)) = stack.pop() {
        for child in sub.cursor(from).children().map(|c| c.index()) {
            let id = tree.append(into, shifted(*sub.node(child), &base));
            stack.push((child, id));
        }
    }
}

/// The tag a region node carries: the name of the frontend that built it.
pub(super) const REGION: &str = "region";

/// A node of a tree parsed from `base`'s text, placed in `base`'s file.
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
fn captures(tree: &Tree, lang: &Lang, pass: &Pass, t: &Template, at: u32) -> Vec<Cap> {
    let mut caps = Vec::new();
    if let Some(m) = &pass.cases.items[usize::from(t.case)].0 {
        m.capture(lang, tree.cursor(at), &mut caps, &[]);
    }
    if caps.is_empty() {
        caps.push(SmallVec::new());
    }
    caps[0] = SmallVec::from_elem(at, 1);
    caps
}

/// Builds a template at `at`, its tag values then its texts in `syms`:
/// appended under the node, or in its place unless `unique` finds a sibling
/// with the same key. Whether it replaced the node.
fn build(
    tree: &mut Tree,
    lang: &Lang,
    t: &Template,
    at: u32,
    caps: &[Cap],
    syms: &[Option<u32>],
) -> bool {
    let texts: Vec<u32> = syms[t.tags.len()..]
        .iter()
        .map(|s| s.unwrap_or(0))
        .collect();
    let target = at;
    if !t.replace {
        pattern::build(tree, lang, target, &t.tpl, caps, None, &mut |i, _| texts[i]);
        return false;
    }
    let mv = t.unique.is_none().then_some(target);
    let holder = tree.new_node(crate::tree::Node::default());
    let built = pattern::build(tree, lang, holder, &t.tpl, caps, mv, &mut |i, _| texts[i]);
    for &n in &built {
        tree.detach(n);
    }
    tree.remove_subtree(holder);
    if let Some(unique) = &t.unique
        && taken(tree, lang, target, built.first().copied(), unique)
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
fn first_of_kind(tree: &Tree, at: u32, kind: u16) -> u32 {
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
    tree: &Tree,
    lang: &Lang,
    target: u32,
    built: Option<u32>,
    unique: &(Pat, u8, u16, usize),
) -> bool {
    let (pat, depth, kind, slots) = unique;
    let Some(built) = built else {
        return false;
    };
    let key = |at: u32| {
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
                        && pattern::matches(tree, lang, c, Some(k), pat, &mut caps, &[])
                })
            })
    })
}

fn keyed_under(tree: &Tree, at: u32, depth: u8, kind: u16, out: &mut Vec<u32>) {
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

/// One tree's piece of the declared index `id`: each match filed under its
/// innermost enclosing scope and under the whole tree.
pub(super) fn piece<'t>(
    phase: &'t Phase,
    run: &mut Run<'t>,
    root: Cursor<'_>,
    id: u32,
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
            let owner = run.scope_above(Loc::from(c)).map_or(c.index(), |l| l.node);
            for key in indexer
                .key
                .eval(run, &w.vals)
                .iter()
                .filter_map(|&k| run.text_of(k))
            {
                out.entry((owner, key)).or_default().push(c.index());
                out.entry((WHOLE, key)).or_default().push(c.index());
            }
        }
    }
    out
}

/// The phase's per-tree budget, on thread CPU time; unbounded when the phase
/// declares none.
fn tree_budget(phase: &Phase, engine: &Engine, label: &str) -> Sentinel {
    let ms = phase
        .budget
        .tree
        .as_deref()
        .and_then(|name| engine.limits.ms(name))
        .unwrap_or(u64::MAX);
    Sentinel::new(phase.label, label, ms).on_thread_cpu()
}

/// A phase's per-scope budget, a child of `run`.
pub fn scope_budget(phase: &Phase, engine: &Engine, run: &Sentinel) -> Sentinel {
    let ms = phase
        .budget
        .scope
        .as_deref()
        .and_then(|name| engine.limits.ms(name))
        .unwrap_or(u64::MAX);
    run.child(phase.label, "", ms)
}
