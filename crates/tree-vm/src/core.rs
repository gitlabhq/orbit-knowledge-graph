use crate::base::{Val, Vals, intern, live};
use crate::eval::{Call, Cx, Module, Native};
use crate::term::Env;

pub struct Core;

impl Module for Core {
    const NAME: &'static str = "core";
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
    let site = match cx.named(c, "site") {
        Some(e) => cx.eval(&e, env).first().and_then(|v| v.loc()),
        None => None,
    };
    let res = cx.named(c, "resolution");
    for t in &to {
        let Val::Node(tl) = t else { continue };
        let r = match &res {
            Some(e) => {
                let v = cx.apply_expr(e, env, t.one());
                v.first().map(|x| intern(&cx.text(*x))).unwrap_or(0)
            }
            None => 0,
        };
        for f in &from {
            if let Val::Node(fl) = f {
                let from = if site.is_some() { cx.owner(*fl) } else { *fl };
                cx.link(k as u16, from, *tl, site, r);
            }
        }
    }
    Val::Stop.one()
}

fn emit(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    for v in live(&cx.arg(c, 0, env)) {
        let s = cx.text(v);
        cx.out.extend_from_slice(s.as_bytes());
    }
    Val::Stop.one()
}

fn parse(cx: &mut Cx<'_>, c: &Call, env: &Env) -> Vals {
    let at = live(&cx.arg(c, 0, env));
    let grammar = cx.sym(c, 1, env);
    for v in at {
        if let Val::Node(l) = v {
            let text = cx.text(v);
            cx.mounts.push((l, text, grammar.clone()));
        }
    }
    Val::Stop.one()
}
