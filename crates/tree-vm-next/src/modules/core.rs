use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Val, Vals, live};
use crate::ir::{Call, Env};
use crate::modules::Module;
use crate::vm::{Cx, Native};

pub struct Core;

impl Module for Core {
    fn name(&self) -> &'static str {
        "core"
    }

    fn functions(&self) -> Vec<(&'static str, Native)> {
        vec![
            ("edge", edge),
            ("emit", emit),
            ("parse", parse),
            ("with", with_fn),
            ("if", if_fn),
            ("data", data_fn),
        ]
    }
}

fn with_fn(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let vals = live(cx.arg(call, 0, env));
    if vals.is_empty() {
        Vals::new()
    } else {
        cx.apply(call.args.get(1), env, vals)
    }
}

fn if_fn(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let branch = if cx.arg(call, 0, env).iter().all(|val| *val == Val::Stop) {
        2
    } else {
        1
    };
    cx.arg(call, branch, env)
}

fn data_fn(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let sym = cx
        .arg(call, 0, env)
        .first()
        .map_or(Sym::EMPTY, |&val| cx.symbol(val));
    cx.plan.ir.scopes[cx.scope]
        .data
        .get(&sym)
        .cloned()
        .unwrap_or_default()
}

fn edge(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let kind_sym = cx
        .arg(call, 0, env)
        .first()
        .map_or(Sym::EMPTY, |&val| cx.symbol(val));
    let Some(kind_idx) = cx.plan.ir.edges.iter().position(|&sym| sym == kind_sym) else {
        return Val::Stop.one();
    };
    let from = live(cx.arg(call, 1, env));
    if from.is_empty() {
        return Val::Stop.one();
    }
    let to = live(cx.arg(call, 2, env));
    if to.is_empty() {
        return Val::Stop.one();
    }
    for target in &to {
        let Some(to_loc) = target.loc() else { continue };
        let mut rows: SmallVec<[SmallVec<[Val; 4]>; 2]> = smallvec::smallvec![SmallVec::new()];
        for &attr_sym in &cx.plan.ir.attrs {
            let mut vals = live(cx.apply(call.named_sym(attr_sym), env, target.one()));
            if vals.is_empty() {
                vals.push(Val::Stop);
            }
            rows = rows
                .iter()
                .flat_map(|row| {
                    vals.iter().map(move |&val| {
                        let mut next = row.clone();
                        next.push(val);
                        next
                    })
                })
                .collect();
        }
        for from_loc in from.iter().filter_map(|val| val.loc()) {
            for row in &rows {
                cx.link(kind_idx as u16, from_loc, to_loc, row);
            }
        }
    }
    Val::Stop.one()
}

fn emit(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    cx.with_transient_strings(|cx| {
        for val in live(cx.arg(call, 0, env)) {
            cx.write_out(val);
        }
    });
    Val::Stop.one()
}

fn parse(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> Vals {
    let targets = live(cx.arg(call, 0, env));
    let grammar = cx.sym(call, 1, env).as_str().to_owned();
    for val in targets {
        if let Some(loc) = val.loc() {
            let text = cx.text(val).into_owned();
            cx.queue_mount(loc, text, grammar.clone());
        }
    }
    Val::Stop.one()
}
