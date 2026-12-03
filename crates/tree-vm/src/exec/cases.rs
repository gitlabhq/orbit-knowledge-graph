use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::memo::cached;
use crate::exec::step::Step;
use crate::observe::Event;
use crate::plan::{At, Body, Cases, Op};
use crate::program::expr::Expr;
use crate::program::host::{Arg, Entry};
use crate::program::{Match, Scratch};
use crate::tree::Node;
use crate::tree::value::{Distinct, Loc, Val, Vals};

type Args = SmallVec<[Vals; 3]>;

#[derive(Clone, Copy)]
enum Combine {
    First,
    Every,
    Union,
}

/// The CASES op chain of a walk or a def: SWITCH, then SKIP_IF_FIRED, MATCH, GUARD and FIRE per case, then END.
pub(crate) fn run_cases(step: &mut Step<'_>, owner: At, args: &[Vals]) -> Vals {
    let plan = &step.engine.image.plan;
    let cases: &Cases = match &plan.node(owner).body {
        Body::Walk(walk) => &walk.cases,
        Body::Def(def) => &def.cases,
        body => unreachable!("{body:?} runs no cases"),
    };
    let node = args.first().and_then(|a| a.first()).and_then(|v| v.loc());
    let kind = node.map(|h| step.cursor(h).kind());
    let mut w = step.local.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.reset(cases.slots.max(args.len()));
    let bound = bound_kinds(step, cases, args);
    let mut fired: SmallVec<[u16; 4]> = SmallVec::new();
    let mut out = Vals::new();
    let mut pc = plan.program(owner);
    loop {
        pc = match plan.op(pc) {
            Op::Switch { table, any } => kind.and_then(|k| table.get(&k)).copied().unwrap_or(*any),
            Op::SkipIfFired { .. } if !step.meter.tick() => break,
            Op::SkipIfFired { group, to } if fired.contains(group) => *to,
            Op::SkipIfFired { .. } => pc + 1,
            Op::Match { at, miss } => {
                match matched(step, &mut w, at.as_deref(), node, args, &bound) {
                    true => pc + 1,
                    false => *miss,
                }
            }
            Op::Guard { guard, miss } => match Val::truthy(&value(step, guard, &mut w.vals)) {
                true => pc + 1,
                false => *miss,
            },
            Op::Fire {
                value: then,
                rule,
                group,
                stops,
                end,
            } => {
                let found = value(step, then, &mut w.vals);
                step.local.fires += u64::from(*rule);
                if let Some(h) = node {
                    let tree = &step.trees.get(h.ti).name;
                    step.engine.on(Event::Fired {
                        at: pc,
                        tree,
                        node: h.node,
                    });
                }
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
    step.local.scratch.push(w);
    out
}

fn matched(
    step: &mut Step<'_>,
    w: &mut Scratch,
    at: Option<&Match>,
    node: Option<Loc>,
    args: &[Vals],
    bound: &[(u16, u16)],
) -> bool {
    let hit = match (at, node) {
        (Some(m), Some(h)) => {
            matches(w, step, m, step.cursor(h), bound)
                && m.edge.is_none_or(|(kind, lacking)| {
                    let roots: Vec<Loc> = w.vals[0].iter().filter_map(|v| v.loc()).collect();
                    (roots.into_iter())
                        .any(|root| step.edge_targets(kind, lacking, root).next().is_some())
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
    if hit && args.len() > 1 {
        w.vals[1..args.len()].clone_from_slice(&args[1..]);
    }
    hit
}

pub(crate) fn matches(
    w: &mut Scratch,
    step: &Step<'_>,
    at: &Match,
    c: Node<'_>,
    bound: &[(u16, u16)],
) -> bool {
    if at.owner.is_some_and(|l| usize::from(l) != step.rules)
        || !at.capture(step.symbols(), c, &mut w.caps, bound)
    {
        return false;
    }
    let n = at.slots.len();
    if w.vals.len() < n {
        w.vals.resize(n, Vals::new());
    }
    w.vals[0] = SmallVec::from_elem(Val::Node(c.into()), 1);
    for slot in 1..n {
        let filter = at.slots.filter(slot as u16);
        w.vals[slot] = (w.caps[slot].iter().copied())
            .filter(|l| filter.admits(c.jump(l.ti, l.node).kind()))
            .map(Val::Node)
            .collect();
    }
    true
}

fn bound_kinds(step: &Step<'_>, cases: &Cases, args: &[Vals]) -> SmallVec<[(u16, u16); 2]> {
    if !cases.binds_kinds {
        return SmallVec::new();
    }
    let symbols = step.symbols();
    let kind = |slot: usize, v: Val| match v {
        Val::Kind(kind) => Some((slot as u16, kind)),
        Val::Sym(sym) => {
            Some((slot as u16, symbols.kinds.get(symbols.syms.name(sym)))).filter(|(_, k)| *k != 0)
        }
        _ => None,
    };
    (args.iter().enumerate().skip(1))
        .flat_map(|(slot, vals)| vals.iter().filter_map(move |&v| kind(slot, v)))
        .collect()
}

pub(crate) fn eval<'t>(step: &mut Step<'t>, expr: &'t Expr, caps: &[Vals]) -> Vals {
    let mut w = step.local.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.vals.clear();
    w.vals.extend_from_slice(caps);
    let found = value(step, expr, &mut w.vals);
    step.local.scratch.push(w);
    found
}

fn value<'t>(step: &mut Step<'t>, expr: &'t Expr, env: &mut [Vals]) -> Vals {
    match expr {
        Expr::Var(slot) => env[usize::from(*slot)].clone(),
        Expr::Lit(val) => SmallVec::from_elem(*val, 1),
        Expr::Empty => Vals::new(),
        Expr::Data(at) => step.engine.image.plan.data[step.rules][usize::from(*at)].clone(),
        Expr::Edges(kind, lacking) => {
            let from: Vec<Loc> = env[0].iter().filter_map(|v| v.loc()).collect();
            let mut out = Vals::new();
            for at in from {
                out.extend(step.edge_targets(*kind, *lacking, at).map(Val::Node));
            }
            out
        }
        Expr::Union(parts) => parts
            .iter()
            .flat_map(|part| value(step, part, env))
            .collect(),
        Expr::Or(a, b) => match value(step, a, env) {
            found if found.is_empty() => value(step, b, env),
            found => found,
        },
        Expr::First(list, slot, body) | Expr::Every(list, slot, body) => {
            let how = match expr {
                Expr::Every(..) => Combine::Every,
                _ => Combine::First,
            };
            let list = value(step, list, env);
            let slot = usize::from(*slot);
            let saved = std::mem::take(&mut env[slot]);
            let found = each(step, &list, how, |step, v| {
                env[slot] = SmallVec::from_elem(v, 1);
                value(step, body, env)
            });
            env[slot] = saved;
            found
        }
        Expr::Call { f, direct, args } => {
            let f = if *direct { *f } else { step.shadow(*f) };
            let args: Args = args.iter().map(|a| value(step, a, env)).collect();
            spread(step, f, args)
        }
    }
}

fn each<'t>(
    step: &mut Step<'t>,
    list: &Vals,
    how: Combine,
    mut body: impl FnMut(&mut Step<'t>, Val) -> Vals,
) -> Vals {
    let (mut every, mut union) = (None::<Vals>, Distinct::default());
    for &v in list {
        if step.meter.killed() {
            return Vals::new();
        }
        let found = body(step, v);
        match how {
            Combine::First if !found.is_empty() => return found,
            Combine::First => {}
            Combine::Every => {
                every = Some(match every.take() {
                    None => found,
                    Some(kept) => kept.into_iter().filter(|x| found.contains(x)).collect(),
                })
            }
            Combine::Union => union.extend(found),
        }
    }
    match how {
        Combine::First => Vals::new(),
        Combine::Every => every.unwrap_or_default(),
        Combine::Union => union.into_vals(),
    }
}

/// A call whose one-value argument holds many runs once per value and unions the results.
fn spread(step: &mut Step<'_>, callee: Id<Entry>, mut args: Args) -> Vals {
    let registry = &step.engine.image.plan.registry;
    let at = match registry.def_of(callee) {
        Some(_) => (args.first().is_some_and(|a| a.len() != 1)).then_some(0),
        None => (registry.function(callee).sig.iter().zip(&args))
            .position(|(arg, vals)| *arg == Arg::One && vals.len() != 1),
    };
    let Some(at) = at else {
        return cached(step, callee, args);
    };
    let list = std::mem::take(&mut args[at]);
    let plan = &step.engine.image.plan;
    let kinds =
        registry
            .def_of(callee)
            .and_then(|_| match plan.op(plan.program(plan.callee[&callee])) {
                Op::Switch { table, any } if matches!(plan.op(*any), Op::End) => Some(table),
                _ => None,
            });
    each(step, &list, Combine::Union, |step, v| {
        if let Some(kinds) = kinds
            && v.loc()
                .is_none_or(|at| !kinds.contains_key(&step.cursor(at).kind()))
        {
            return Vals::new();
        }
        args[at] = SmallVec::from_elem(v, 1);
        cached(step, callee, args.clone())
    })
}
