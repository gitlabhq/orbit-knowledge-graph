use std::sync::Arc;
use std::time::{Duration, Instant};

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::{Loc, Val};
use crate::eval::Cx;
use crate::load::{Pass, Plan};
use crate::store::{Block, Edge, Reads, Store};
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
            label: String::new(),
            axis,
            spent,
            limit,
            fatal: true,
        }
    }
    pub fn cut(reason: &str, name: &str, spent: u64, limit: u64) -> Self {
        Stop {
            fatal: false,
            label: reason.into(),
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
    pub budgets: Vec<(String, u64)>,
}

impl Config {
    pub const UNLIMITED: Config = Config {
        max_tree_depth: 0,
        max_inputs: 0,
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
        sizes: [usize; 5],
        ns: u64,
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
    Phase {
        phase: &'a str,
        ns: u64,
        counts: [usize; 4],
    },
}

pub trait Observer: Send + Sync {
    fn on(&self, e: Event<'_>);
}

pub type Fail<'a> = dyn Fn(&str, &str, &str) -> Option<Tree> + 'a;

pub type Mount<'a> = dyn Fn(u32, &str, &str, &str) -> Option<(Tree, u32)> + 'a;

fn cx<'a>(
    plan: &'a Plan,
    store: &'a mut Store,
    out: &'a mut Vec<u8>,
    scope: usize,
    phase: &'a str,
    observer: Option<&'a dyn Observer>,
) -> Cx<'a> {
    Cx {
        observer,
        phase,
        nested_ns: 0,
        program: &plan.program,
        store,
        anchor: Loc::default(),
        scope,
        reads: vec![Default::default()],
        spare: Vec::new(),
        busy: Vec::new(),
        calls: FxHashMap::default(),
        key: Vec::new(),
        cyclic: usize::MAX,
        merged: 0,
        out,
        mounts: Vec::new(),
        staged: Vec::new(),
        holders: Vec::new(),
        wrote: Vec::new(),
        steps: 0,
        deadline: None,
        cut: false,
    }
}

pub fn walk(
    plan: &Plan,
    store: &mut Store,
    out: &mut Vec<u8>,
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
        let mut sink = Vec::new();
        let mut c = cx(plan, store, &mut sink, base as usize, "", None);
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
        let mut seen: Vec<Option<Reads>> = vec![None; n];
        let mut chunks = vec![Vec::new(); n];
        let mut wrote: Vec<Vec<_>> = vec![Vec::new(); n];
        let started = observer.map(|_| Instant::now());
        let mut tick = started;
        let report = |store: &Store, counts: [usize; 3]| {
            if let (Some(o), Some(t)) = (observer, started) {
                let counts = [counts[0], counts[1], store.derived.len(), counts[2]];
                let (phase, ns) = (&phase.name, t.elapsed().as_nanos() as u64);
                o.on(Event::Phase { phase, ns, counts });
            }
        };
        let (mut items, mut reruns, mut edges) = (0, 0, 0);
        loop {
            let stale: Vec<usize> = (0..n)
                .filter(|&f| {
                    phase.walks.contains(&store.files[f].set)
                        && seen[f]
                            .as_ref()
                            .is_none_or(|r| r.iter().any(|(b, v)| store.version(*b) != *v))
                })
                .collect();
            if stale.is_empty() {
                break;
            }
            let mut changes = Vec::new();
            for f in stale {
                meter.spend()?;
                items += 1;
                reruns += seen[f].is_some() as usize;
                let mut read = observer.and(seen[f].as_ref()).into_iter().flatten();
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
                let rows = store.rows.len();
                let host = store.files[f].scope as usize;
                let mut reads = Reads::default();
                let deadline = ms.map(|ms| Instant::now() + Duration::from_millis(ms));
                let mut cut = false;
                chunks[f].clear();
                let old = std::mem::take(&mut wrote[f]);
                let mut regions = vec![(NONE, host, None)];
                let mut ran = FxHashSet::default();
                let mut i = 0;
                while let Some(&(start, scope, outer)) = regions.get(i) {
                    for (scope, m) in outer.map(|o| (o, true)).into_iter().chain([(scope, false)]) {
                        let passes = plan.passes[scope][pi].iter().filter(|p| p.mounted == m);
                        for pass in passes.filter(|p| ran.insert((start, &p.name))) {
                            while !cut
                                && run_pass(
                                    plan,
                                    store,
                                    (&mut chunks[f], &mut wrote[f]),
                                    mount,
                                    (f as u32, start, scope),
                                    (pass, phase, observer),
                                    (&mut reads, deadline, &mut cut),
                                )
                                && pass.repeat
                            {}
                        }
                    }
                    if i == 0 {
                        let mounts = &store.files[f].tree.mounts;
                        regions.extend(mounts.iter().map(|&(m, s)| (m, s as usize, Some(host))));
                    }
                    i += 1;
                }
                if let Some((label, _)) = phase.budget.as_ref().filter(|_| cut) {
                    chunks[f].clear();
                    wrote[f].clear();
                    let file = &mut store.files[f];
                    let reason = plan.failures.get(label).cloned().unwrap_or_default();
                    if let Some(t) = fail(&file.tree.name, &file.tree.grammar, &reason) {
                        file.set = plan.sets.get("failures").copied().unwrap_or(0);
                        file.tree = t;
                    }
                    cuts.push((file.tree.name.clone(), label.clone(), reason));
                }
                store.files[f].memo = FxHashMap::default();
                store.prune(rows);
                for (a, b, add) in [(&wrote[f], &old, true), (&old, &wrote[f], false)] {
                    let b: FxHashSet<_> = b.iter().collect();
                    changes.extend(
                        a.iter()
                            .filter(|w| !b.contains(w))
                            .map(|w| (w.clone(), add)),
                    );
                }
                seen[f] = Some(reads);
                if let Some(t) = tick
                    .as_mut()
                    .filter(|t| t.elapsed() >= Duration::from_secs(1))
                {
                    *t = Instant::now();
                    report(store, [items, reruns, edges]);
                }
            }
            edges += changes.iter().filter(|c| c.1).count();
            for ((k, from, e), add) in changes {
                let n = store.owners.entry((k, from, e.clone())).or_default();
                *n = if add { *n + 1 } else { n.saturating_sub(1) };
                if *n == add as u32 {
                    store.link(k, from, e, add);
                }
            }
        }
        out.extend(chunks.concat());
        report(store, [items, reruns, edges]);
        (store.rows, store.derived) = Default::default();
    }
    Ok(cuts)
}

fn run_pass(
    plan: &Plan,
    store: &mut Store,
    (out, wrote): (&mut Vec<u8>, &mut Vec<(u16, Loc, Edge)>),
    mount: &Mount<'_>,
    (f, start, scope): (u32, u32, usize),
    (pass, phase, observer): (&Pass, &crate::load::Phase, Option<&dyn Observer>),
    (reads, deadline, cut): (&mut Reads, Option<Instant>, &mut bool),
) -> bool {
    let tree = &store.files[f as usize].tree;
    let kinds = |n: &crate::tree::N| pass.by_kind.contains_key(&n.spec.kind);
    if pass.any_kind.is_empty() && !tree.nodes.iter().any(kinds) {
        return false;
    }
    let start = if start == NONE { tree.root } else { start };
    let mut n = tree.begin(start, !phase.bottom_up);
    let mut changed = false;
    let t = &mut store.files[f as usize].tree;
    t.born = vec![0; t.nodes.len() / 64 + 1];
    let mut cx = cx(plan, store, out, scope, &phase.name, observer);
    cx.deadline = deadline;
    let (root, mut env) = (plan.program.root, crate::Env::new());
    let mut stats: Vec<Vec<[u64; 5]>> = (observer.iter())
        .flat_map(|_| pass.groups.iter().map(|g| vec![[0; 5]; g.len()]))
        .collect();
    while n != NONE {
        let tree = &cx.store.files[f as usize].tree;
        let kind = tree.nodes[n as usize].spec.kind;
        let skip = (tree.born.get(n as usize / 64)).is_none_or(|w| w >> (n % 64) & 1 == 1)
            || tree.mounted(n);
        let cases = pass.by_kind.get(&kind).unwrap_or(&pass.any_kind);
        let mut next = None;
        for run in cases.chunk_by(|a, b| a.0 == b.0).filter(|_| !skip) {
            let (gi, g) = (run[0].0, &pass.groups[run[0].0]);
            let at = Loc { tree: f, node: n };
            cx.anchor = at;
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
            cx.apply_staged();
            cx.store.tree_mut(f).replace(n, &new);
            if n != start {
                cx.store.tree_mut(f).release(n);
            }
            next = Some(new[0]);
            changed = true;
            break;
        }
        cx.apply_staged();
        for (seat, text, grammar) in std::mem::take(&mut cx.mounts) {
            let name = cx.store.files[seat.tree as usize].tree.name.clone();
            if let Some((t, s)) = mount(scope as u32, &grammar, &name, &text) {
                let tree = cx.store.tree_mut(seat.tree);
                tree.graft(seat.node, plan.mount_kind, &t, s);
            }
        }
        let tree = &cx.store.files[f as usize].tree;
        n = match next {
            Some(r) if phase.bottom_up => tree.step(r, start, false),
            Some(r) => r,
            None => tree.step(n, start, !phase.bottom_up),
        };
    }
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
    *cut = cx.cut;
    wrote.append(&mut cx.wrote);
    reads.extend(
        cx.reads
            .pop()
            .into_iter()
            .flat_map(|d| d.reads)
            .filter(|r| matches!(r.0, Block::Edge(..))),
    );
    changed
}
