use crate::base::{Val, Vals, live};
use crate::eval::{Cx, Effect, Module, Native, sym};
use crate::store::Edge;
use crate::term::{Call, Env};

pub struct Core;

impl Module for Core {
    fn functions() -> Vec<(&'static str, Native)> {
        vec![("edge", edge), ("emit", emit), ("parse", parse)]
    }
}

fn edge(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let kind = sym(cx, c, 0, env);
    let Some(k) = cx.run.program.edges.iter().position(|e| *e == kind) else {
        return Val::Stop.one();
    };
    let from = live(&cx.arg(c, 1, env));
    let to = live(&cx.arg(c, 2, env));
    for t in &to {
        let Some(tl) = t.loc() else { continue };
        let mut rows = vec![Vec::new()];
        for name in &cx.run.program.attrs {
            let e = c.named(name);
            let vals = live(&e.map_or_else(Vals::new, |e| cx.apply(Some(e), env, t.one())));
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
            if let Some(fl) = f.loc() {
                for r in &rows {
                    cx.write(Effect::Edge(
                        k as u16,
                        fl,
                        Edge {
                            other: tl,
                            attrs: r[..].into(),
                        },
                    ));
                }
            }
        }
    }
    Val::Stop.one()
}

fn emit(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    for v in live(&cx.arg(c, 0, env)) {
        let s = cx.text(v).into_owned();
        cx.write(Effect::Out(s.into()));
    }
    Val::Stop.one()
}

fn parse(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let at = live(&cx.arg(c, 0, env));
    let grammar = sym(cx, c, 1, env);
    for v in at {
        if let Some(l) = v.loc() {
            let text = cx.text(v).into_owned();
            cx.write(Effect::Mount(l, text, grammar.to_owned()));
        }
    }
    Val::Stop.one()
}
