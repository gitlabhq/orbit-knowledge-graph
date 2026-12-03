pub(crate) mod cx;
pub(crate) mod fixpoint;
pub(crate) mod macros;
pub(crate) mod run;

use std::cell::Cell;

use smallvec::SmallVec;

use crate::base::id::Id;
#[cfg(feature = "profile")]
use crate::observe::{Event, MemoOp};
use crate::program::expr::Expr;
use crate::program::host::Arg;
use crate::program::host::Entry;
use crate::program::host::Kind;
use crate::program::out::WHOLE;
use crate::program::{Cache, Key};
use crate::program::{Cases, Match, Scratch};
use crate::tree::Node;
use crate::tree::value::Distinct;
use crate::tree::value::Loc;
use crate::tree::value::Val;
use crate::tree::value::Vals;
use crate::vm::fixpoint::Fixpoint;
use crate::vm::run::Memo;
use crate::vm::run::Run;

type Args = SmallVec<[Vals; 3]>;

type Bound = SmallVec<[(u16, u16); 2]>;

#[derive(Clone, Copy)]
enum Combine {
    First,
    Every,
    Union,
}

impl Expr {
    pub fn eval<'t>(&'t self, cx: &mut Run<'t>, caps: &[Vals]) -> Vals {
        eval(cx, self, caps)
    }
}

impl Scratch {
    pub(crate) fn matches(
        &mut self,
        run: &Run<'_>,
        at: &Match,
        c: Node<'_>,
        bound: &[(u16, u16)],
    ) -> bool {
        if at.owner.is_some_and(|l| usize::from(l) != run.input.rules)
            || !at.capture(run.symbols(), c, &mut self.caps, bound)
        {
            return false;
        }
        let n = at.slots.len();
        if self.vals.len() < n {
            self.vals.resize(n, Vals::new());
        }
        self.vals[0] = SmallVec::from_elem(Val::Node(c.into()), 1);
        for slot in 1..n {
            let filter = at.slots.filter(slot as u16);
            self.vals[slot] = self.caps[slot]
                .iter()
                .copied()
                .filter(|l| filter.admits(c.jump(l.ti, l.node).kind()))
                .map(Val::Node)
                .collect();
        }
        true
    }
}

pub(crate) fn eval<'t>(run: &mut Run<'t>, expr: &'t Expr, caps: &[Vals]) -> Vals {
    let mut w = run.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.vals.clear();
    w.vals.extend_from_slice(caps);
    let found = value(run, expr, &mut w.vals);
    run.scratch.push(w);
    found
}

pub(crate) fn call(run: &mut Run<'_>, id: Id<Entry>, args: &[Vals]) -> Vals {
    let id = run.shadow(id);
    cached(run, id, args.iter().cloned().collect())
}

pub(crate) fn fire<'t>(run: &mut Run<'t>, cases: &'t Cases, slots: usize, node: Loc) {
    #[cfg(feature = "profile")]
    run.on(Event::Firing {
        tree: &run.input.trees.get(node.ti).label,
        node: node.node,
        begin: true,
    });
    let args: Args = SmallVec::from_elem(SmallVec::from_elem(Val::Node(node), 1), 1);
    try_cases(run, cases, slots, &args);
    #[cfg(feature = "profile")]
    run.on(Event::Firing {
        tree: &run.input.trees.get(node.ti).label,
        node: node.node,
        begin: false,
    });
}

fn value<'t>(run: &mut Run<'t>, expr: &'t Expr, env: &mut [Vals]) -> Vals {
    match expr {
        Expr::Var(slot) => env[usize::from(*slot)].clone(),
        Expr::Lit(val) => SmallVec::from_elem(*val, 1),
        Expr::Empty => Vals::new(),
        Expr::Data(at) => run.image.pipeline.data[run.input.rules][usize::from(*at)].clone(),
        Expr::Edges(kind, lacking) => {
            let mut out = Vals::new();
            for at in env[0].iter().filter_map(|v| v.loc()) {
                out.extend(run.edge_targets(*kind, *lacking, at).map(Val::Node));
            }
            out
        }
        Expr::Union(parts) => {
            let mut out = Vals::new();
            for part in parts.iter() {
                out.extend(value(run, part, env));
            }
            out
        }
        Expr::Or(a, b) => match value(run, a, env) {
            found if found.is_empty() => value(run, b, env),
            found => found,
        },
        Expr::First(list, slot, body) | Expr::Every(list, slot, body) => {
            let how = match expr {
                Expr::Every(..) => Combine::Every,
                _ => Combine::First,
            };
            let list = value(run, list, env);
            let slot = usize::from(*slot);
            let saved = std::mem::take(&mut env[slot]);
            let found = each(run, &list, how, |run, v| {
                env[slot] = SmallVec::from_elem(v, 1);
                value(run, body, env)
            });
            env[slot] = saved;
            found
        }
        Expr::Call { f, direct, args } => {
            let f = match direct {
                true => *f,
                false => run.shadow(*f),
            };
            let args: Args = args.iter().map(|a| value(run, a, env)).collect();
            spread(run, f, args)
        }
    }
}

fn each<'t>(
    run: &mut Run<'t>,
    list: &Vals,
    how: Combine,
    mut body: impl FnMut(&mut Run<'t>, Val) -> Vals,
) -> Vals {
    let mut acc: Option<Vals> = None;
    let mut union = Distinct::default();
    for &v in list {
        if run.input.meter.killed() {
            return Vals::new();
        }
        let found = body(run, v);
        match how {
            Combine::First if !found.is_empty() => return found,
            Combine::First => {}
            Combine::Every => {
                acc = Some(match acc.take() {
                    None => found,
                    Some(c) => c.into_iter().filter(|x| found.contains(x)).collect(),
                })
            }
            Combine::Union => union.extend(found),
        }
    }
    match how {
        Combine::First => Vals::new(),
        Combine::Every => acc.unwrap_or_default(),
        Combine::Union => union.into_vals(),
    }
}

fn spread(run: &mut Run<'_>, callee: Id<Entry>, mut args: Args) -> Vals {
    let registry = run.registry();
    let at = match registry.def_of(callee) {
        Some(_) => (args.first().is_some_and(|a| a.len() != 1)).then_some(0),
        None => registry
            .function(callee)
            .sig
            .iter()
            .zip(&args)
            .position(|(arg, vals)| *arg == Arg::One && vals.len() != 1),
    };
    let Some(at) = at else {
        return cached(run, callee, args);
    };
    let list = std::mem::take(&mut args[at]);
    // A def with only kind cases yields nothing for a root of any other kind.
    let cases = registry
        .def_of(callee)
        .map(|def| &run.image.pipeline.defs[def].cases)
        .filter(|cases| cases.any.is_empty());
    each(run, &list, Combine::Union, |run, v| {
        if let Some(cases) = cases
            && v.loc()
                .is_none_or(|at| !cases.by_kind.contains_key(&run.cursor(at).kind()))
        {
            return Vals::new();
        }
        args[at] = SmallVec::from_elem(v, 1);
        cached(run, callee, args.clone())
    })
}

fn cached(run: &mut Run<'_>, callee: Id<Entry>, args: Args) -> Vals {
    if !run.input.meter.tick() {
        return Vals::new();
    }
    let key = match run.registry().def_of(callee) {
        Some(def) => (callee, run.image.pipeline.defs[def].key(&args)),
        None => {
            let f = run.registry().function(callee);
            if matches!(f.kind, Kind::Effect | Kind::Inline) {
                return uncached(run, callee, &args);
            }
            run.key(callee, f, &args)
        }
    };
    if let Some(found) = reuse(run, callee, &key, &args) {
        return found;
    }
    run.sweep();
    run.count(key.0, |c| c.misses += 1);
    #[cfg(feature = "profile")]
    run.on(Event::Memo {
        op: MemoOp::Miss,
        key: &key,
        vals: &Vals::new(),
    });
    let frame = Frame::open(run, &key);
    let settled = settle(run, callee, &key, &args);
    let (written, used) = (frame.written, frame.used);
    let read = frame.close(run, &key);
    let Some((found, capped)) = settled else {
        run.used |= used;
        return Vals::new();
    };
    let cache = match run.registry().def_of(callee) {
        Some(def) => run.image.pipeline.defs[def].cache,
        None => Cache::On,
    };
    if written != run.written {
        #[cfg(feature = "profile")]
        run.on(Event::Memo {
            op: MemoOp::Discarded,
            key: &key,
            vals: &found,
        });
        run.memo.remove(&key);
    } else if cache == Cache::Off {
        run.memo.remove(&key);
    } else {
        store(run, key, &found, read, capped, cache);
    }
    run.used |= used;
    found
}

fn uncached(run: &mut Run<'_>, callee: Id<Entry>, args: &[Vals]) -> Vals {
    run.count(callee, |c| c.calls += 1);
    #[cfg(feature = "profile")]
    run.on(Event::Call {
        id: callee,
        begin: true,
    });
    let found = invoke(run, callee, args);
    #[cfg(feature = "profile")]
    {
        let kind = run.registry().function(callee).kind;
        run.on(Event::Native {
            id: callee,
            kind,
            args,
            found: &found,
        });
        run.on(Event::Call {
            id: callee,
            begin: false,
        });
    }
    found
}

fn reuse(run: &mut Run<'_>, callee: Id<Entry>, key: &Key, args: &[Vals]) -> Option<Vals> {
    if let Some(partial) = run.memo.open.get(key) {
        if run.registry().def_of(callee).is_none() && run.reinvoking.insert(key.clone()) {
            let found = invoke(run, callee, args);
            run.reinvoking.remove(key);
            return Some(found);
        }
        let partial = partial.clone();
        #[cfg(feature = "profile")]
        run.on(Event::Memo {
            op: MemoOp::Busy,
            key,
            vals: &partial,
        });
        let head = run.head(key);
        run.cycle_reads.insert(head);
        run.used |= run.phase.deps[callee.index()];
        return Some(partial);
    }
    let memo = run.memo.entries.get(key)?;
    if !memo.fresh(&run.epochs, run.round) {
        return None;
    }
    memo.hit.set(true);
    let (vals, deps) = (memo.vals.clone(), memo.deps);
    let read = memo.within.as_ref().map(|(_, read)| read.clone());
    run.count(key.0, |c| c.hits += 1);
    #[cfg(feature = "profile")]
    run.on(Event::Memo {
        op: MemoOp::Hit {
            deps,
            stamp: run.memo.entries[key].stamp,
        },
        key,
        vals: &vals,
    });
    run.used |= deps;
    if let Some(read) = read {
        run.cycle_reads.merge(&read);
    }
    Some(vals)
}

fn settle(run: &mut Run<'_>, callee: Id<Entry>, key: &Key, args: &[Vals]) -> Option<(Vals, bool)> {
    let mut fixpoint = Fixpoint::reruns();
    loop {
        let found = stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, || body(run, callee, args));
        if run.input.meter.killed() {
            return None;
        }
        let heads = run
            .heads
            .get(key)
            .is_some_and(|&head| run.cycle_reads.remove(head));
        let grew = heads
            && run.cycle_reads.is_empty()
            && run.memo.open.get(key).is_some_and(|partial| {
                !(found.len() == partial.len() && found.iter().all(|v| partial.contains(v)))
            });
        if !grew {
            return Some((found, false));
        }
        if !fixpoint.again() {
            #[cfg(feature = "profile")]
            run.on(Event::Memo {
                op: MemoOp::Capped,
                key,
                vals: &Vals::new(),
            });
            return Some((found, true));
        }
        run.count(key.0, |c| c.cycles += 1);
        #[cfg(feature = "profile")]
        run.on(Event::Memo {
            op: MemoOp::Rerun,
            key,
            vals: &found,
        });
        run.memo.open.insert(key.clone(), found);
        run.round += 1;
    }
}

fn store(
    run: &mut Run<'_>,
    key: Key,
    found: &Vals,
    read: crate::program::Reads,
    capped: bool,
    cache: Cache,
) {
    let stamp = run.stamp(run.used);
    let provisional = !read.is_empty();
    let memo = Memo {
        vals: found.clone(),
        deps: run.used,
        stamp,
        within: provisional.then_some((run.round, read)),
        capped,
        hit: Cell::new(false),
    };
    #[cfg(feature = "profile")]
    run.on(Event::Stored {
        key: &key,
        vals: &memo.vals,
        deps: memo.deps,
        stamp: memo.stamp,
        within: &memo.within,
        capped: memo.capped,
        size: std::mem::size_of::<(Key, Memo)>(),
    });
    run.memo.entries.insert(key.clone(), memo);
    if let Cache::Lru(bound) = cache
        && !provisional
    {
        run.memo.bound(key, bound);
    }
}

#[must_use]
struct Frame {
    written: u64,
    outer: crate::program::Reads,
    used: u64,
}

impl Frame {
    fn open(run: &mut Run<'_>, key: &Key) -> Self {
        run.count(key.0, |c| c.calls += 1);
        #[cfg(feature = "profile")]
        run.on(Event::Call {
            id: key.0,
            begin: true,
        });
        run.memo.open.insert(key.clone(), Vals::new());
        Self {
            written: run.written,
            outer: std::mem::take(&mut run.cycle_reads),
            used: std::mem::take(&mut run.used),
        }
    }

    fn close(self, run: &mut Run<'_>, key: &Key) -> crate::program::Reads {
        run.memo.open.remove(key);
        #[cfg(feature = "profile")]
        run.on(Event::Call {
            id: key.0,
            begin: false,
        });
        let read = run.cycle_reads.clone();
        run.cycle_reads.merge(&self.outer);
        read
    }
}

fn body(run: &mut Run<'_>, callee: Id<Entry>, args: &[Vals]) -> Vals {
    let pipeline = &run.image.pipeline;
    match run.registry().def_of(callee) {
        Some(def) => {
            let d = &pipeline.defs[def];
            try_cases(run, &d.cases, d.slots, args)
        }
        None => invoke(run, callee, args),
    }
}

fn try_cases<'t>(run: &mut Run<'t>, cases: &'t Cases, slots: usize, args: &[Vals]) -> Vals {
    let node = args.first().and_then(|a| a.first()).and_then(|v| v.loc());
    let kind = node.map(|h| run.cursor(h).kind());
    let list = kind
        .and_then(|k| cases.by_kind.get(&k))
        .unwrap_or(&cases.any);
    let mut w = run.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.reset(slots.max(args.len()));
    let bound = bound_kinds(run, cases, args);
    let mut fired: SmallVec<[u16; 4]> = SmallVec::new();
    let mut out = Vals::new();
    let mut at = 0;
    while fired.len() < cases.width
        && let Some(&case) = list.get(at)
    {
        if !run.input.meter.tick() {
            break;
        }
        if fired.contains(&cases.group(case)) {
            at += 1;
            continue;
        }
        let Some(found) = try_case(run, cases, case, at, node, args, &bound, &mut w) else {
            attempted(run, cases, case, false);
            at += 1;
            continue;
        };
        attempted(run, cases, case, true);
        out = match out.is_empty() {
            true => found,
            false => {
                let mut union = Distinct::of(out);
                union.extend(found);
                union.into_vals()
            }
        };
        fired.push(cases.group(case));
        at = match cases.stops[usize::from(case)] {
            true => list.len(),
            false => at + 1,
        };
    }
    run.scratch.push(w);
    out
}

fn bound_kinds(run: &Run<'_>, cases: &Cases, args: &[Vals]) -> Bound {
    let symbols = run.symbols();
    args.iter()
        .filter(|_| cases.binds_kinds)
        .enumerate()
        .skip(1)
        .flat_map(|(slot, vals)| {
            vals.iter().filter_map(move |&v| match v {
                Val::Kind(kind) => Some((slot as u16, kind)),
                Val::Sym(sym) => match symbols.kinds.get(symbols.syms.name(sym)) {
                    0 => None,
                    kind => Some((slot as u16, kind)),
                },
                _ => None,
            })
        })
        .collect()
}

#[expect(clippy::too_many_arguments, reason = "one case attempt's inputs")]
#[cfg_attr(
    not(feature = "profile"),
    expect(unused_variables, reason = "only the profile feature reads at")
)]
fn try_case<'t>(
    run: &mut Run<'t>,
    cases: &'t Cases,
    case: u16,
    at: usize,
    node: Option<Loc>,
    args: &[Vals],
    bound: &Bound,
    w: &mut Scratch,
) -> Option<Vals> {
    let (pat, guard, then) = &cases.items[usize::from(case)];
    #[cfg(feature = "profile")]
    if let Some(m) = pat {
        run.on(Event::Rule {
            src: &m.src,
            fired: None,
        });
    }
    let matched = match (pat, node) {
        (Some(m), Some(h)) => {
            w.matches(run, m, run.cursor(h), bound)
                && m.edge.is_none_or(|(kind, lacking)| {
                    let mut any = false;
                    for root in w.vals[0].iter().filter_map(|v| v.loc()) {
                        any |= run.edge_targets(kind, lacking, root).next().is_some();
                    }
                    any
                })
        }
        (Some(_), None) => false,
        (None, _) => {
            if let Some(first) = args.first() {
                w.vals[0] = first.clone();
            }
            true
        }
    };
    #[cfg(feature = "profile")]
    run.on(Event::Case {
        src: pat.as_ref().map(|m| &*m.src),
        group: cases.group(case),
        at,
        matched,
    });
    if !matched {
        return None;
    }
    if args.len() > 1 {
        w.vals[1..args.len()].clone_from_slice(&args[1..]);
    }
    if let Some(g) = guard {
        let holds = value(run, g, &mut w.vals);
        #[cfg(feature = "profile")]
        run.on(Event::Guard { at, holds: &holds });
        if !Val::truthy(&holds) {
            return None;
        }
    }
    let found = value(run, then, &mut w.vals);
    #[cfg(feature = "profile")]
    run.on(Event::Value {
        group: cases.group(case),
        at,
        found: &found,
    });
    Some(found)
}

fn invoke(run: &mut Run<'_>, id: Id<Entry>, args: &[Vals]) -> Vals {
    let f = run.registry().function(id);
    (run.hooks[usize::from(f.slot)].invoke)(run, f.slot, f.index, args)
}

fn attempted(run: &mut Run<'_>, cases: &Cases, case: u16, fired: bool) {
    let rule = &cases.items[usize::from(case)].0;
    if fired && rule.is_some() {
        run.fired();
    }
    #[cfg(feature = "profile")]
    if let Some(m) = rule {
        run.on(Event::Rule {
            src: &m.src,
            fired: Some(fired),
        });
    }
}

pub(crate) fn piece<'t>(
    run: &mut Run<'t>,
    root: Node<'_>,
    id: Id<crate::program::expr::IndexSpec>,
) -> crate::tree::Piece {
    let mut out = crate::tree::Piece::default();
    let mine: Vec<_> = run
        .image
        .pipeline
        .indexers
        .iter()
        .filter(|i| i.id == id)
        .collect();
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
