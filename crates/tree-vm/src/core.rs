use crate::base::{Val, Vals, live};
use crate::eval::{Cx, Module, Native};
use crate::term::{Call, Env};

pub struct Core;

impl Module for Core {
    fn functions() -> Vec<(&'static str, Native)> {
        vec![("edge", edge), ("emit", emit), ("parse", parse)]
    }
}

fn edge(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let kind = cx.sym(c, 0, env);
    let Some(k) = cx.program.edges.iter().position(|e| *e == kind) else {
        return Val::Stop.one();
    };
    let from = live(&cx.arg(c, 1, env));
    let to = live(&cx.arg(c, 2, env));
    if to.is_empty() {
        return Vals::new();
    }
    for t in &to {
        let Val::Node(tl) = t else { continue };
        let mut rows = vec![Vec::new()];
        for name in &cx.program.attrs {
            let e = cx.named(c, name);
            let vals = live(&e.map_or_else(Vals::new, |e| cx.apply_expr(&e, env, t.one())));
            let vals = if vals.is_empty() {
                Val::Stop.one()
            } else {
                vals
            };
            rows = (rows.iter())
                .flat_map(|r| vals.iter().map(|v| [&r[..], &[*v]].concat()))
                .collect();
        }
        for f in &from {
            if let Val::Node(fl) = f {
                for r in &rows {
                    cx.link(k as u16, *fl, *tl, r[..].into());
                }
            }
        }
    }
    Val::Stop.one()
}

fn emit(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    for v in live(&cx.arg(c, 0, env)) {
        let s = cx.text(v).into_owned();
        cx.out.extend_from_slice(s.as_bytes());
    }
    Val::Stop.one()
}

fn parse(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let at = live(&cx.arg(c, 0, env));
    let grammar = cx.sym(c, 1, env);
    for v in at {
        if let Val::Node(l) = v {
            let text = cx.text(v).into_owned();
            cx.mounts.push((l, text, grammar.to_owned()));
        }
    }
    Val::Stop.one()
}
