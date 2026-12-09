use std::sync::Arc;
use std::time::{Duration, Instant};

use rustc_hash::FxHashSet;

use crate::base::{Loc, Val, intern};
use crate::eval::{Cx, Effect};
use crate::load::{Pass, Phase, Plan};
use crate::store::{Block, Deps, Store};
use crate::tree::{NONE, Tree};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Axis {
    Fail,
    Time,
    Bytes,
    Steps,
}

#[derive(Clone, Debug)]
pub struct Stop {
    pub reason: String,
    pub name: String,
    pub label: String,
    pub axis: Axis,
    pub spent: u64,
    pub limit: u64,
    pub fatal: bool,
}

impl Stop {
    pub fn new(reason: &str, name: &str, axis: Axis, spent: u64, limit: u64) -> Self {
        Stop {
            reason: reason.into(),
            name: name.into(),
            label: reason.into(),
            axis,
            spent,
            limit,
            fatal: true,
        }
    }
    pub fn cut(reason: &str, name: &str, spent: u64, limit: u64) -> Self {
        Stop {
            fatal: false,
            ..Stop::new(reason, name, Axis::Steps, spent, limit)
        }
    }
}

impl ::std::fmt::Display for Stop {
    fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
        write!(
            f,
            "{} {} ({}/{})",
            self.reason, self.name, self.spent, self.limit
        )
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub max_tree_depth: usize,
    pub max_inputs: usize,
    pub cache_bytes: u64,
    pub budgets: Vec<(String, u64)>,
}

impl Config {
    pub const UNLIMITED: Config = Config {
        max_tree_depth: 0,
        max_inputs: 0,
        cache_bytes: 320 << 20,
        budgets: Vec::new(),
    };
    pub fn budget(mut self, name: &str, ms: u64) -> Self {
        self.budgets.push((name.into(), ms));
        self
    }
}

impl Default for Config {
    fn default() -> Self {
        Config::UNLIMITED
    }
}

#[derive(Clone, Default)]
pub struct Meter {
    cancel: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl Meter {
    pub fn none() -> Self {
        Meter::default()
    }
    pub fn cancel(self, f: Arc<dyn Fn() -> bool + Send + Sync>) -> Self {
        Meter { cancel: Some(f) }
    }
    pub fn spend(&self) -> Result<(), Stop> {
        match &self.cancel {
            Some(f) if f() => Err(Stop::new("cancelled", "", Axis::Fail, 0, 0)),
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit,
    Miss,
    Cycle,
}

pub enum Event<'a> {
    Killed(&'a Stop),
    Evaluated {
        phase: &'a str,
        file: &'a str,
        name: &'a str,
        caller: &'a str,
        sizes: [usize; 5],
        ns: [u64; 2],
        outcome: Outcome,
        id: u32,
        kids: &'a [u32],
    },
    Rule {
        phase: &'a str,
        file: &'a str,
        pass: &'a str,
        rule: &'a str,
        counts: [u64; 3],
        ns: [u64; 2],
    },
    Rerun([&'a str; 4]),
    Span([&'a str; 2], u64, u64),
    Phase {
        phase: &'a str,
        file: &'a str,
        ns: u64,
        counts: [usize; 4],
    },
}

pub trait Observer: Send + Sync {
    fn on(&self, e: Event<'_>);
}

pub type Fail<'a> = dyn Fn(&str, &str, &str) -> Option<Tree> + 'a;

pub type Mount<'a> = dyn Fn(u32, &str, &str, &str) -> Option<(Tree, u32)> + 'a;

pub fn walk(
    plan: &Plan,
    store: &mut Store,
    out: &mut Vec<Box<[u8]>>,
    (mount, fail): (&Mount<'_>, &Fail<'_>),
    (meter, budgets): (&Meter, &[(String, u64)]),
    observer: Option<&dyn Observer>,
) -> Result<Vec<(String, String, String)>, Stop> {
    let mut cuts = Vec::new();
    for (&base, conds) in &plan.variants {
        let files: Vec<usize> = (0..store.files.len())
            .filter(|&f| store.files[f].scope == base)
            .collect();
        let mut mask = 0;
        let run = crate::eval::Run {
            program: &plan.program,
            observer: None,
            phase: "",
        };
        let mut c = Cx::new(run, store, base as usize);
        for (b, terms) in conds.iter().enumerate() {
            let hit = files.iter().any(|&f| {
                let order = c.store.files[f].tree.order(c.store.files[f].tree.root);
                order.into_iter().any(|n| {
                    terms.iter().any(|t| {
                        crate::term::matches(&mut c, t, Loc::new(f, n), &mut Default::default())
                    })
                })
            });
            mask |= (hit as u32) << b;
        }
        for f in files {
            store.files[f].scope = base + mask;
        }
    }
    for (pi, phase) in plan.phases.iter().enumerate() {
        let n = store.files.len();
        let ms = (phase.budget.as_ref())
            .and_then(|(_, b)| budgets.iter().find(|x| x.0 == *b).map(|x| x.1));
        let mut seen: Vec<Option<Deps>> = vec![None; n];
        let mut chunks = vec![Vec::new(); n];
        let mut wrote: Vec<Vec<u32>> = vec![Vec::new(); n];
        let started = observer.map(|_| Instant::now());
        let mut tick = started;
        let report = |store: &Store, file: &str, counts: [usize; 3]| {
            if let (Some(o), Some(t)) = (observer, started) {
                let counts = [counts[0], counts[1], store.cache.rows.len(), counts[2]];
                let (phase, ns) = (&phase.name, t.elapsed().as_nanos() as u64);
                o.on(Event::Phase {
                    phase,
                    file,
                    ns,
                    counts,
                });
            }
        };
        let (mut items, mut reruns, mut edges) = (0, 0, 0);
        let (mut clock, at) = (started, |l| [phase.name.as_str(), l]);
        loop {
            let stale: Vec<usize> = (0..n)
                .filter(|&f| {
                    phase.walks.contains(&store.files[f].set)
                        && seen[f].as_ref().is_none_or(|d| {
                            d.reads.iter().any(|(b, v)| store.version(*b) != *v)
                                || d.rows.iter().any(|&r| !store.valid(r))
                        })
                })
                .collect();
            lap(&mut clock, observer, at("stale"), 0);
            if stale.is_empty() {
                break;
            }
            let mut changes = Vec::new();
            for f in stale {
                meter.spend()?;
                if let Some(t) = tick
                    .as_mut()
                    .filter(|t| t.elapsed() >= Duration::from_secs(1))
                {
                    *t = Instant::now();
                    report(store, &store.files[f].tree.name, [items, reruns, edges]);
                }
                items += 1;
                reruns += seen[f].is_some() as usize;
                let mut read = observer
                    .and(seen[f].as_ref())
                    .into_iter()
                    .flat_map(|d| &d.reads);
                if let Some((Block::Edge(t, k, _), _)) =
                    read.find(|(b, v)| store.version(**b) != **v)
                    && let Some(o) = observer
                {
                    let (file, cause) = (
                        &store.files[f].tree.name,
                        &store.files[*t as usize].tree.name,
                    );
                    o.on(Event::Rerun([
                        &phase.name,
                        file,
                        cause,
                        &plan.program.edges[*k as usize],
                    ]));
                }
                let host = store.files[f].scope as usize;
                let old = std::mem::take(&mut wrote[f]);
                (store.cache.item, store.cache.file) = (store.cache.item + 1, f as u32);
                store.cache.made.clear();
                let run = crate::eval::Run {
                    program: &plan.program,
                    observer,
                    phase: &phase.name,
                };
                let mut cx = Cx::new(run, store, host);
                cx.budget.deadline = ms.map(|ms| Instant::now() + Duration::from_millis(ms));
                let mut regions = vec![(NONE, host, None)];
                let mut ran = FxHashSet::default();
                let mut i = 0;
                while let Some(&(start, scope, outer)) = regions.get(i) {
                    let at = Loc::new(f, start);
                    for (scope, m) in outer.map(|o| (o, true)).into_iter().chain([(scope, false)]) {
                        let passes = plan.passes[scope][pi].iter().filter(|p| p.mounted == m);
                        for pass in passes.filter(|p| ran.insert((start, &p.name))) {
                            cx.stack.top_mut().scope = scope;
                            while !cx.budget.cut
                                && run_pass(&mut cx, plan, mount, at, pass, phase)
                                && pass.repeat
                            {}
                        }
                    }
                    if i == 0 {
                        let mounts = &cx.store.files[f].tree.mounts;
                        regions.extend(mounts.iter().map(|&(m, s)| (m, s as usize, Some(host))));
                    }
                    i += 1;
                }
                lap(&mut clock, observer, at("items"), 0);
                let Cx {
                    budget,
                    mut stack,
                    effects,
                    ..
                } = cx;
                let (cut, mut reads) = (budget.cut, stack.frames.pop().expect("item").deps);
                let mut written = Vec::new();
                chunks[f].clear();
                for e in effects.list {
                    match e {
                        Effect::Edge(k, from, e) => written.push((k, from, e)),
                        Effect::Out(s) => chunks[f].extend_from_slice(s.as_bytes()),
                        Effect::Mount(..) | Effect::Stage(..) => {}
                    }
                }
                reads.reads.retain(|b, _| matches!(b, Block::Edge(..)));
                if let Some((label, _)) = phase.budget.as_ref().filter(|_| cut) {
                    chunks[f].clear();
                    written.clear();
                    let file = &mut store.files[f];
                    let reason = plan.failures.get(label).cloned().unwrap_or_default();
                    if let Some(t) = fail(&file.tree.name, &file.tree.grammar, &reason) {
                        file.set = plan.sets.get("failures").copied().unwrap_or(0);
                        file.tree = t;
                    }
                    cuts.push((file.tree.name.clone(), label.clone(), reason));
                }
                for id in std::mem::take(&mut store.cache.made) {
                    if let Some(r) = store.cache.rows[id as usize]
                        .as_deref()
                        .filter(|r| r.local && !r.kept)
                    {
                        let edges = r.reads.iter().filter(|(b, _)| matches!(b, Block::Edge(..)));
                        edges.for_each(|&(b, v)| _ = reads.reads.entry(b).or_insert(v));
                        reads.rows.remove(&id);
                        store.cache.release(id);
                    }
                }
                lap(&mut clock, observer, at("release"), 0);
                let mut held = FxHashSet::default();
                wrote[f] = (written.iter())
                    .map(|(k, from, e)| store.intern(*k, *from, e))
                    .filter(|&id| held.insert(id))
                    .collect();
                let old_held: FxHashSet<u32> = old.iter().copied().collect();
                changes.extend(
                    wrote[f]
                        .iter()
                        .filter(|i| !old_held.contains(i))
                        .map(|&i| (i, true)),
                );
                changes.extend(
                    old.iter()
                        .filter(|i| !held.contains(i))
                        .map(|&i| (i, false)),
                );
                seen[f] = Some(reads);
                lap(&mut clock, observer, at("edges"), 0);
            }
            if changes.is_empty() {
                break;
            }
            edges += changes.iter().filter(|c| c.1).count();
            for (id, add) in changes {
                store.hold(id, add);
            }
            lap(&mut clock, observer, at("edges"), edges as u64);
        }
        out.extend(
            (chunks.into_iter())
                .filter(|c| !c.is_empty())
                .map(Vec::into_boxed_slice),
        );
        lap(&mut clock, observer, at("output"), 0);
        for (l, n) in ["cache", "edge", "tree", "evicted"]
            .into_iter()
            .zip(store.bytes())
        {
            lap(&mut clock, observer, at(l), n);
        }
        report(store, "", [items, reruns, edges]);
        store.reset();
    }
    Ok(cuts)
}

fn run_pass(
    cx: &mut Cx<'_>,
    plan: &Plan,
    mount: &Mount<'_>,
    at: Loc,
    pass: &Pass,
    phase: &Phase,
) -> bool {
    let (f, start, observer) = (at.tree, at.node, cx.run.observer);
    let (timer, mut visited) = (cx.budget.timer(observer.is_some()), 0);
    let tree = &cx.store.files[f as usize].tree;
    let kinds = |n: &crate::tree::N| pass.by_kind.contains_key(&n.spec.kind);
    let none = pass.any_kind.is_empty() && !tree.nodes.iter().any(kinds);
    cx.stack.top_mut().name = observer.map_or(0, |_| intern(&pass.name));
    let start = if start == NONE { tree.root } else { start };
    let mut n = tree.begin(start, !phase.bottom_up);
    let mut changed = false;
    let t = &mut cx.store.files[f as usize].tree;
    t.born = vec![0; t.nodes.len() / 64 + 1];
    let (root, mut env) = (plan.program.root, crate::Env::new());
    let mut stats: Vec<Vec<[u64; 5]>> = (observer.iter())
        .flat_map(|_| pass.groups.iter().map(|g| vec![[0; 5]; g.len()]))
        .collect();
    while n != NONE && !none {
        visited += 1;
        let tree = &cx.store.files[f as usize].tree;
        let kind = tree.nodes[n as usize].spec.kind;
        let skip = (tree.born.get(n as usize / 64)).is_none_or(|w| w >> (n % 64) & 1 == 1)
            || tree.mounted(n);
        let cases = pass.by_kind.get(&kind).unwrap_or(&pass.any_kind);
        let mark = cx.effects.list.len();
        let mut next = None;
        for run in cases.chunk_by(|a, b| a.0 == b.0).filter(|_| !skip) {
            let (gi, g) = (run[0].0, &pass.groups[run[0].0]);
            let at = Loc { tree: f, node: n };
            cx.stack.top_mut().anchor = at;
            env.clear();
            env.push((root, Val::Node(at).one()));
            let run = run.iter().map(|&(_, c)| (c, &g[c]));
            let v = cx.cases(run, &mut env, stats.get_mut(gi).map(|s| s.as_mut_slice()));
            let new: Vec<u32> = v
                .iter()
                .filter_map(|x| x.loc())
                .filter(|l| l.tree == f)
                .map(|l| l.node)
                .collect();
            if new.is_empty() || new == [n] {
                continue;
            }
            commit(cx, plan, mount, mark);
            cx.edit(f, true).replace(n, &new);
            next = Some(new[0]);
            changed = true;
            break;
        }
        commit(cx, plan, mount, mark);
        let tree = &cx.store.files[f as usize].tree;
        n = match next {
            Some(r) if phase.bottom_up => tree.step(r, start, false),
            Some(r) => r,
            None => tree.step(n, start, !phase.bottom_up),
        };
    }
    let ns = cx.budget.spent(timer);
    observer.map(|o| o.on(Event::Span([&phase.name, &pass.name], ns, visited)));
    let cases = pass
        .groups
        .iter()
        .zip(&stats)
        .flat_map(|(g, s)| g.iter().zip(s));
    for (c, &[a, m, b, mns, bns]) in cases.filter(|x| x.1[0] > 0) {
        if let Some(o) = observer {
            let (file, pass, rule) = (&cx.store.files[f as usize].tree.name, &pass.name, &c.name);
            o.on(Event::Rule {
                phase: &phase.name,
                file,
                pass,
                rule,
                counts: [a, m, b],
                ns: [mns, bns],
            });
        }
    }
    changed
}

fn commit(cx: &mut Cx<'_>, plan: &Plan, mount: &Mount<'_>, mark: usize) {
    if cx.effects.list.len() == mark {
        return;
    }
    let (now, keep): (Vec<_>, Vec<_>) = (cx.effects.list.drain(mark..))
        .partition(|e| matches!(e, Effect::Stage(..) | Effect::Mount(..)));
    cx.effects.list.extend(keep);
    for e in &now {
        if let Effect::Stage(at, holder) = *e {
            let t = cx.edit(at.tree, true);
            while t.nodes[holder as usize].first != NONE {
                t.splice(t.nodes[holder as usize].first, at.node, NONE);
            }
            t.move_tags(holder, at.node, false);
            cx.effects.holders.push(holder);
        }
    }
    for e in now {
        if let Effect::Mount(seat, text, grammar) = e {
            let name = &cx.store.files[seat.tree as usize].tree.name;
            if let Some((t, s)) = mount(cx.stack.top().scope as u32, &grammar, name, &text) {
                cx.edit(seat.tree, true)
                    .graft(seat.node, plan.mount_kind, &t, s);
            }
        }
    }
}

fn lap(clock: &mut Option<Instant>, o: Option<&dyn Observer>, at: [&str; 2], n: u64) {
    if let (Some(t), Some(o)) = (clock, o) {
        o.on(Event::Span(at, t.elapsed().as_nanos() as u64, n));
        *t = Instant::now();
    }
}
