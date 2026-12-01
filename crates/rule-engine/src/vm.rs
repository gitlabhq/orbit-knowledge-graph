//! The rule evaluator: expressions evaluate recursively on the native stack.
//! A cached call, to a definition or a module function, grows the stack when
//! it runs low, and a cycle through it reruns its body until its value stops
//! growing.

use std::cell::Cell;

use smallvec::SmallVec;

use super::expr::Expr;
use super::observe::Event;
use super::program::{Cases, Scratch};
use super::spec::Cache;
use super::{Arg, Distinct, Entry, Id, Kind, Loc, MAX_FIXPOINT_ROUNDS, Memo, Run, Val, Vals};

type Args = SmallVec<[Vals; 3]>;

/// How a loop combines its bodies' values.
#[derive(Clone, Copy)]
enum Combine {
    /// The first value that is not empty.
    First,
    /// The values every body yields.
    Every,
    Union,
}

/// The value of `expr` with `caps` as its slots.
pub(super) fn eval<'t>(run: &mut Run<'t>, expr: &'t Expr, caps: &[Vals]) -> Vals {
    let mut w = run.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.vals.clear();
    w.vals.extend_from_slice(caps);
    let found = value(run, expr, &mut w.vals);
    run.scratch.push(w);
    found
}

/// The value of a call to module function `id`, as module code makes it.
pub(super) fn call(run: &mut Run<'_>, id: Id<Entry>, args: &[Vals]) -> Vals {
    let id = run.shadow(id);
    cached(run, id, args.iter().cloned().collect())
}

/// Fires `cases` at `node`: each group's first case that holds.
pub(super) fn fire<'t>(run: &mut Run<'t>, cases: &'t Cases, slots: usize, node: Loc) {
    run.on(Event::FiringStart {
        site: run.site(),
        label: &run.input.trees.get(node.ti).label,
        node: node.node,
    });
    let args: Args = SmallVec::from_elem(SmallVec::from_elem(Val::Node(node), 1), 1);
    try_cases(run, cases, slots, &args);
    run.on(Event::FiringEnd);
}

fn value<'t>(run: &mut Run<'t>, expr: &'t Expr, env: &mut [Vals]) -> Vals {
    match expr {
        Expr::Var(slot) => env[usize::from(*slot)].clone(),
        Expr::Lit(val) => SmallVec::from_elem(*val, 1),
        Expr::Empty => Vals::new(),
        Expr::Data(at) => run.phase.data[run.input.rules][usize::from(*at)].clone(),
        Expr::Edges(kind, lacking) => edge_targets(run, *kind, *lacking, &env[0]),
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

/// Runs `body` on each value of `list`, combining its values as `how` says.
fn each<'t>(
    run: &mut Run<'t>,
    list: &Vals,
    how: Combine,
    mut body: impl FnMut(&mut Run<'t>, Val) -> Vals,
) -> Vals {
    let mut acc: Option<Vals> = None;
    let mut union = Distinct::default();
    for &v in list {
        if run.killed() {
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

/// Calls `callee`, once per value of the first argument it takes one value
/// of but was given another number of.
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

/// A call's value: a bound function's provider, an uncached function's value,
/// or a cached call's, computed to a fixpoint when a cycle runs through it.
fn cached(run: &mut Run<'_>, callee: Id<Entry>, args: Args) -> Vals {
    if !run.tick() {
        return Vals::new();
    }
    let deps = run.phase.deps[callee.index()];
    let key = match run.registry().def_of(callee) {
        Some(def) => (callee, run.phase.defs[def].key(&args)),
        None => {
            let f = run.registry().function(callee);
            if matches!(f.kind, Kind::Effect | Kind::Inline) {
                run.on(Event::Open(callee));
                let found = invoke(run, callee, &args);
                run.on(Event::Native {
                    site: run.site(),
                    id: callee,
                    kind: f.kind,
                    args: &args,
                    found: &found,
                });
                run.on(Event::Close(callee));
                return found;
            }
            run.key(callee, f, &args)
        }
    };
    if let Some(partial) = run.memo.open.get(&key) {
        if run.registry().def_of(callee).is_none() && run.reinvoking.insert(key.clone()) {
            let found = invoke(run, callee, &args);
            run.reinvoking.remove(&key);
            return found;
        }
        let partial = partial.clone();
        run.on(Event::Busy {
            site: run.site(),
            key: &key,
            partial: &partial,
        });
        run.cycle_reads.insert(key);
        run.used |= deps;
        return partial;
    }
    match run.memo.entries.get(&key) {
        Some(
            memo @ Memo::Done {
                vals,
                deps,
                stamp,
                within,
                hit,
                ..
            },
        ) if memo.fresh(&run.epochs, run.round) => {
            hit.set(true);
            let vals = vals.clone();
            run.on(Event::Hit {
                site: run.site(),
                key: &key,
                vals: &vals,
                deps: *deps,
                stamp: *stamp,
            });
            run.used |= *deps;
            if let Some((_, read)) = within {
                let read = read.clone();
                run.cycle_reads.extend(read);
            }
            return vals;
        }
        Some(_) | None => {}
    }
    run.sweep();
    run.on(Event::Miss {
        site: run.site(),
        key: &key,
    });
    let frame = Frame::open(run, &key);
    let mut rounds = 0;
    let mut capped = false;
    let found = loop {
        let found = stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, || body(run, callee, &args));
        if run.killed() {
            let used = frame.used;
            frame.close(run, &key);
            run.used |= used;
            return Vals::new();
        }
        let heads = run.cycle_reads.remove(&key);
        let grew = heads
            && run.cycle_reads.is_empty()
            && run.memo.open.get(&key).is_some_and(|partial| {
                !(found.len() == partial.len() && found.iter().all(|v| partial.contains(v)))
            });
        if grew && rounds == MAX_FIXPOINT_ROUNDS {
            run.on(Event::Capped {
                site: run.site(),
                key: &key,
            });
            capped = true;
        } else if grew {
            run.on(Event::Rerun {
                site: run.site(),
                key: &key,
                found: &found,
            });
            run.memo.open.insert(key.clone(), found);
            run.round += 1;
            rounds += 1;
            continue;
        }
        break found;
    };
    let (written, used) = (frame.written, frame.used);
    let read = frame.close(run, &key);
    let cache = match run.registry().def_of(callee) {
        Some(def) => run.phase.defs[def].cache,
        None => Cache::On,
    };
    if written != run.written {
        run.on(Event::Discarded {
            site: run.site(),
            key: &key,
            found: &found,
        });
        run.memo.remove(&key);
    } else if cache == Cache::Off {
        run.memo.remove(&key);
    } else {
        let stamp = run.stamp(run.used);
        let provisional = !read.is_empty();
        let within = provisional.then_some((run.round, read));
        let memo = Memo::Done {
            vals: found.clone(),
            deps: run.used,
            stamp,
            within,
            capped,
            hit: Cell::new(false),
        };
        run.on(Event::Stored {
            site: run.site(),
            key: &key,
            memo: &memo,
        });
        run.memo.entries.insert(key.clone(), memo);
        if let Cache::Lru(bound) = cache
            && !provisional
        {
            run.memo.bound(key, bound);
        }
    }
    run.used |= used;
    found
}

/// A cached call's frame: the entry it holds open, and the caller's cycle
/// reads and dependencies, which it sets aside until it closes.
#[must_use]
struct Frame {
    written: u64,
    outer: rustc_hash::FxHashSet<super::Key>,
    used: u64,
}

impl Frame {
    fn open(run: &mut Run<'_>, key: &super::Key) -> Self {
        run.on(Event::Open(key.0));
        run.memo.open.insert(key.clone(), Vals::new());
        Self {
            written: run.written,
            outer: std::mem::take(&mut run.cycle_reads),
            used: std::mem::take(&mut run.used),
        }
    }

    /// Drops the open entry and gives the caller's cycle reads back; the
    /// cycle reads the call made.
    fn close(self, run: &mut Run<'_>, key: &super::Key) -> Vec<super::Key> {
        run.memo.open.remove(key);
        run.on(Event::Close(key.0));
        let read = run.cycle_reads.iter().cloned().collect();
        run.cycle_reads.extend(self.outer);
        read
    }
}

/// A cached call's body: a definition's cases, or a module function.
fn body(run: &mut Run<'_>, callee: Id<Entry>, args: &[Vals]) -> Vals {
    let phase = run.phase;
    match run.registry().def_of(callee) {
        Some(def) => {
            let d = &phase.defs[def];
            try_cases(run, &d.cases, d.slots, args)
        }
        None => invoke(run, callee, args),
    }
}

/// Tries cases in order on `args`, whose first set holds one value: in each
/// group, the first whose pattern matches and whose guard holds gives its value.
fn try_cases<'t>(run: &mut Run<'t>, cases: &'t Cases, slots: usize, args: &[Vals]) -> Vals {
    let node = args.first().and_then(|a| a.first()).and_then(|v| v.loc());
    let kind = node.map(|h| run.cursor(h).kind());
    let list = kind
        .and_then(|k| cases.by_kind.get(&k))
        .unwrap_or(&cases.any);
    let mut w = run.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.reset(slots.max(args.len()));
    let symbols = run.symbols();
    let bound: SmallVec<[(u16, u16); 2]> = args
        .iter()
        .filter(|_| cases.binds_kinds)
        .enumerate()
        .skip(1)
        .flat_map(|(slot, vals)| {
            vals.iter().filter_map(move |&v| match v {
                Val::Kind(kind) => Some((slot as u16, kind)),
                Val::Sym(sym) => match symbols.lookup_kind(symbols.syms.resolve(sym)) {
                    0 => None,
                    kind => Some((slot as u16, kind)),
                },
                _ => None,
            })
        })
        .collect();
    let mut fired: SmallVec<[u16; 4]> = SmallVec::new();
    let mut out = Vals::new();
    let mut at = 0;
    while fired.len() < cases.width
        && let Some(&case) = list.get(at)
    {
        if !run.tick() {
            break;
        }
        let (pat, guard, then) = &cases.items[usize::from(case)];
        if fired.contains(&cases.group(case)) {
            at += 1;
            continue;
        }
        if let Some(m) = pat {
            run.on(Event::RuleOpen(m));
        }
        let matched = match (pat, node) {
            (Some(m), Some(h)) => {
                w.matches(run, m, run.cursor(h), &bound)
                    && m.edge.is_none_or(|(kind, lacking)| {
                        !edge_targets(run, kind, lacking, &w.vals[0]).is_empty()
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
        run.on(Event::Case {
            cases,
            list,
            at,
            matched,
        });
        if !matched {
            attempted(run, cases, case, false);
            at += 1;
            continue;
        }
        if args.len() > 1 {
            w.vals[1..args.len()].clone_from_slice(&args[1..]);
        }
        if let Some(g) = guard {
            let holds = value(run, g, &mut w.vals);
            run.on(Event::Guard { at, holds: &holds });
            if !super::truthy(&holds) {
                attempted(run, cases, case, false);
                at += 1;
                continue;
            }
        }
        let found = value(run, then, &mut w.vals);
        run.on(Event::Value {
            cases,
            list,
            at,
            found: &found,
        });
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

/// Runs module function `id` natively.
fn invoke(run: &mut Run<'_>, id: Id<Entry>, args: &[Vals]) -> Vals {
    let f = run.registry().function(id);
    (run.registry().module(f.slot).invoke)(run, f.slot, f.index, args)
}

/// Ends one attempt of case `case`.
fn attempted(run: &mut Run<'_>, cases: &Cases, case: u16, fired: bool) {
    if let Some(m) = &cases.items[usize::from(case)].0 {
        run.on(Event::RuleClose { rule: m, fired });
    }
}

fn edge_targets(
    run: &Run<'_>,
    kind: crate::tree::EdgeKind,
    lacking: Option<u8>,
    roots: &Vals,
) -> Vals {
    let mut out = Vals::new();
    for at in roots.iter().filter_map(|v| v.loc()) {
        out.extend(run.edge_targets(kind, lacking, at).map(Val::Node));
    }
    out
}
