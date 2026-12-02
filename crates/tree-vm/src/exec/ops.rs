use std::cell::Cell;

use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::run::{Memo, Run};
#[cfg(feature = "profile")]
use crate::observe::{Event, MemoOp};
use crate::plan::{At, Op};
use crate::program::expr::{Expr, IndexSpec};
use crate::program::host::{Arg, Entry, Kind};
use crate::program::out::WHOLE;
use crate::program::{Cache, Cases, Key, Match, Scratch};
use crate::tree::value::{Distinct, Loc, Val, Vals};
use crate::tree::{Node, Piece};

type Args = SmallVec<[Vals; 3]>;

const ROUNDS: u32 = 64;

#[derive(Clone, Copy)]
enum Combine {
    First,
    Every,
    Union,
}

impl Scratch {
    fn matches(&mut self, run: &Run<'_>, at: &Match, c: Node<'_>, bound: &[(u16, u16)]) -> bool {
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

pub(crate) fn fire<'t>(run: &mut Run<'t>, scan: At, cases: &'t Cases, slots: usize, node: Loc) {
    let args: Args = SmallVec::from_elem(SmallVec::from_elem(Val::Node(node), 1), 1);
    let start = run.plan.program(scan);
    run_cases(run, start, cases, slots, &args);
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
    each(run, &list, Combine::Union, |run, v| {
        args[at] = SmallVec::from_elem(v, 1);
        cached(run, callee, args.clone())
    })
}

struct Frame {
    written: u64,
    outer: rustc_hash::FxHashSet<Key>,
    used: u64,
}

fn cached(run: &mut Run<'_>, callee: Id<Entry>, args: Args) -> Vals {
    if !run.input.meter.tick() {
        return Vals::new();
    }
    let node = run.plan.callee[&callee];
    let ops = run.plan.node(node).ops.clone();
    if ops.is_empty() {
        return uncached(run, callee, &args);
    }
    let key = match run.registry().def_of(callee) {
        Some(def) => (callee, run.image.pipeline.defs[def].key(&args)),
        None => run.key(callee, run.registry().function(callee), &args),
    };
    #[cfg(feature = "profile")]
    run.on(Event::Span { node, begin: true });
    let found = memo(run, ops.start, callee, &key, &args);
    #[cfg(feature = "profile")]
    run.on(Event::Span { node, begin: false });
    found
}

fn memo(run: &mut Run<'_>, start: At, callee: Id<Entry>, key: &Key, args: &[Vals]) -> Vals {
    let plan = run.plan;
    let (mut pc, mut found, mut frame) = (start, Vals::new(), None);
    let (mut round, mut capped, mut killed, mut read) = (0, false, false, Vec::new());
    loop {
        pc = match plan.op(pc) {
            Op::MemoEnter { cycle } => match run.res.memo.open.get(key) {
                Some(_)
                    if run.registry().def_of(callee).is_none()
                        && run.res.reinvoking.insert(key.clone()) =>
                {
                    found = invoke(run, callee, args);
                    run.res.reinvoking.remove(key);
                    *cycle
                }
                Some(partial) => {
                    found = partial.clone();
                    #[cfg(feature = "profile")]
                    memo_event(run, MemoOp::Busy, key);
                    run.res.cycle_reads.insert(key.clone());
                    run.res.used |= run.phase.deps[callee.index()];
                    *cycle
                }
                None => pc + 1,
            },
            Op::MemoGet { hit } => match run.res.memo.entries.get(key) {
                Some(memo) if memo.fresh(&run.res.epochs, run.res.round) => {
                    memo.hit.set(true);
                    found = memo.vals.clone();
                    let deps = memo.deps;
                    let within = memo.within.as_ref().map(|(_, read)| read.clone());
                    run.count(key.0, |c| c.hits += 1);
                    #[cfg(feature = "profile")]
                    memo_event(run, MemoOp::Hit, key);
                    run.res.used |= deps;
                    if let Some(within) = within {
                        run.res.cycle_reads.extend(within);
                    }
                    *hit
                }
                _ => pc + 1,
            },
            Op::Open => {
                run.sweep();
                run.count(key.0, |c| c.misses += 1);
                run.count(key.0, |c| c.calls += 1);
                #[cfg(feature = "profile")]
                memo_event(run, MemoOp::Miss, key);
                run.res.memo.open.insert(key.clone(), Vals::new());
                frame = Some(Frame {
                    written: run.res.written,
                    outer: std::mem::take(&mut run.res.cycle_reads),
                    used: std::mem::take(&mut run.res.used),
                });
                pc + 1
            }
            Op::Body => {
                found =
                    stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, || body(run, callee, args));
                pc + 1
            }
            Op::Settled { head } => {
                if run.input.meter.killed() {
                    killed = true;
                    pc + 1
                } else {
                    let heads = run.res.cycle_reads.remove(key);
                    let grew = heads
                        && run.res.cycle_reads.is_empty()
                        && run.res.memo.open.get(key).is_some_and(|partial| {
                            !(found.len() == partial.len()
                                && found.iter().all(|v| partial.contains(v)))
                        });
                    match grew {
                        false => pc + 1,
                        true if round + 1 == ROUNDS + 1 => {
                            capped = true;
                            pc + 1
                        }
                        true => {
                            round += 1;
                            run.count(key.0, |c| c.cycles += 1);
                            #[cfg(feature = "profile")]
                            memo_event(run, MemoOp::Rerun, key);
                            run.res.memo.open.insert(key.clone(), found.clone());
                            run.res.round += 1;
                            *head
                        }
                    }
                }
            }
            Op::Close => {
                run.res.memo.open.remove(key);
                let f = frame.as_mut().expect("a memo closes the frame it opened");
                read = run.res.cycle_reads.iter().cloned().collect();
                run.res.cycle_reads.extend(std::mem::take(&mut f.outer));
                pc + 1
            }
            Op::Put => {
                let f = frame.take().expect("a memo puts after it closes");
                if killed {
                    run.res.used |= f.used;
                    return Vals::new();
                }
                let cache = match run.registry().def_of(callee) {
                    Some(def) => run.image.pipeline.defs[def].cache,
                    None => Cache::On,
                };
                if f.written != run.res.written {
                    #[cfg(feature = "profile")]
                    memo_event(run, MemoOp::Discarded, key);
                    run.res.memo.remove(key);
                } else if cache == Cache::Off {
                    run.res.memo.remove(key);
                } else {
                    store(
                        run,
                        key.clone(),
                        &found,
                        std::mem::take(&mut read),
                        capped,
                        cache,
                    );
                }
                run.res.used |= f.used;
                pc + 1
            }
            Op::Ret => return found,
            op => unreachable!("{op:?} is not a memo op"),
        };
    }
}

#[cfg(feature = "profile")]
fn memo_event(run: &Run<'_>, op: MemoOp, key: &Key) {
    run.on(Event::Memo {
        node: run.plan.callee[&key.0],
        op,
    });
}

fn store(run: &mut Run<'_>, key: Key, found: &Vals, read: Vec<Key>, capped: bool, cache: Cache) {
    let _ = capped;
    let res = &mut run.res;
    let stamp = crate::exec::run::stamp(&res.epochs, res.used);
    let provisional = !read.is_empty();
    let memo = Memo {
        vals: found.clone(),
        deps: res.used,
        stamp,
        within: provisional.then_some((res.round, read)),
        hit: Cell::new(false),
    };
    res.memo.entries.insert(key.clone(), memo);
    if let Cache::Lru(bound) = cache
        && !provisional
    {
        res.memo.bound(key, bound);
    }
}

fn uncached(run: &mut Run<'_>, callee: Id<Entry>, args: &[Vals]) -> Vals {
    run.count(callee, |c| c.calls += 1);
    #[cfg(feature = "profile")]
    let node = run.plan.callee[&callee];
    #[cfg(feature = "profile")]
    run.on(Event::Span { node, begin: true });
    let found = invoke(run, callee, args);
    #[cfg(feature = "profile")]
    run.on(Event::Span { node, begin: false });
    found
}

fn body(run: &mut Run<'_>, callee: Id<Entry>, args: &[Vals]) -> Vals {
    match run.registry().def_of(callee) {
        Some(def) => {
            let plan = run.plan;
            let d = &run.image.pipeline.defs[def];
            run_cases(
                run,
                plan.program(plan.callee[&callee]),
                &d.cases,
                d.slots,
                args,
            )
        }
        None => invoke(run, callee, args),
    }
}

fn invoke(run: &mut Run<'_>, id: Id<Entry>, args: &[Vals]) -> Vals {
    let f = run.registry().function(id);
    run.start(f.slot);
    (run.hooks[usize::from(f.slot)].invoke)(run, f.slot, f.index, args)
}

fn run_cases<'t>(
    run: &mut Run<'t>,
    start: At,
    cases: &'t Cases,
    slots: usize,
    args: &[Vals],
) -> Vals {
    let plan = run.plan;
    let node = args.first().and_then(|a| a.first()).and_then(|v| v.loc());
    let kind = node.map(|h| run.cursor(h).kind());
    let mut w = run.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.reset(slots.max(args.len()));
    let bound = bound_kinds(run, cases, args);
    let mut fired: SmallVec<[u16; 4]> = SmallVec::new();
    let mut out = Vals::new();
    let mut pc = start;
    loop {
        pc = match plan.op(pc) {
            Op::Switch { table, any } => kind.and_then(|k| table.get(&k)).copied().unwrap_or(*any),
            Op::SkipIfFired { group, to } => {
                if !run.input.meter.tick() {
                    break;
                }
                match fired.contains(group) {
                    true => *to,
                    false => pc + 1,
                }
            }
            Op::Match { case, miss } => {
                match matched(run, cases, *case, node, args, &bound, &mut w) {
                    true => pc + 1,
                    false => {
                        attempted(run, cases, *case, false);
                        *miss
                    }
                }
            }
            Op::Guard { case, miss } => {
                let guard = cases.items[usize::from(*case)]
                    .1
                    .as_ref()
                    .expect("a guard op has a guard");
                match Val::truthy(&value(run, guard, &mut w.vals)) {
                    true => pc + 1,
                    false => {
                        attempted(run, cases, *case, false);
                        *miss
                    }
                }
            }
            Op::Fire {
                case,
                group,
                stops,
                end,
            } => {
                let found = value(run, &cases.items[usize::from(*case)].2, &mut w.vals);
                attempted(run, cases, *case, true);
                out = match out.is_empty() {
                    true => found,
                    false => {
                        let mut union = Distinct::of(out);
                        union.extend(found);
                        union.into_vals()
                    }
                };
                fired.push(*group);
                match *stops || fired.len() >= cases.width {
                    true => *end,
                    false => pc + 1,
                }
            }
            Op::End => break,
            op => unreachable!("{op:?} is not a case op"),
        };
    }
    run.scratch.push(w);
    out
}

fn bound_kinds(run: &Run<'_>, cases: &Cases, args: &[Vals]) -> SmallVec<[(u16, u16); 2]> {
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

fn matched(
    run: &mut Run<'_>,
    cases: &Cases,
    case: u16,
    node: Option<Loc>,
    args: &[Vals],
    bound: &[(u16, u16)],
    w: &mut Scratch,
) -> bool {
    let pat = &cases.items[usize::from(case)].0;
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
    if matched && args.len() > 1 {
        w.vals[1..args.len()].clone_from_slice(&args[1..]);
    }
    matched
}

fn attempted(run: &mut Run<'_>, cases: &Cases, case: u16, fired: bool) {
    if fired && cases.items[usize::from(case)].0.is_some() {
        run.res.fires += 1;
    }
}

pub(crate) fn piece<'t>(run: &mut Run<'t>, root: Node<'_>, id: Id<IndexSpec>) -> Piece {
    let mut out = Piece::default();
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
            for key in eval(run, &indexer.key, &w.vals)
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

pub(crate) fn effect(kind: Kind) -> bool {
    matches!(kind, Kind::Effect | Kind::Inline)
}
