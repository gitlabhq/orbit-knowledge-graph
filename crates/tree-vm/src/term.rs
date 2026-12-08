use regex::Regex;

use crate::base::{Loc, Val, Vals, intern, resolve};
use smallvec::SmallVec;
use std::sync::Arc;

use crate::eval::Cx;
use crate::tree::{NONE, NodeSpec, Tree};

#[derive(Debug, Clone)]
pub enum Expr {
    Var(u32),
    Lit(Vals),
    Term(Arc<Elem>),
    Call(Arc<Call>),
    Lambda(u32, Arc<Expr>),
    Or(Vec<Expr>),
}

#[derive(Debug, Clone)]
pub struct Call {
    pub f: u32,
    pub args: Vec<Expr>,
    pub named: Vec<(u32, Expr)>,
    pub free: Vec<u32>,
}

#[derive(Debug, Clone)]
pub enum Head {
    Any,
    Kind(u32),
    Hole(Expr),
    Not(Vec<Head>),
}

#[derive(Debug, Clone)]
pub enum Text {
    Lit(u32),
    Re(Regex),
    Hole(Expr),
}

#[derive(Debug, Clone)]
pub enum Elem {
    Node(Vec<Head>, Vec<Item>),
    Alt(Vec<Elem>),
    Any,
    Capture(u32, Option<(bool, Box<Elem>)>, Option<u32>),
    Hole(Expr, Option<u32>),
    Extend(u32, Vec<Item>),
    Tag(u32, Option<Text>),
    Text(Text),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Quant {
    One,
    Opt,
    Star,
}

#[derive(Debug, Clone)]
pub struct Item {
    pub neg: bool,
    pub field: Option<u32>,
    pub elem: Elem,
    pub quant: Quant,
}

pub type Env = SmallVec<[(u32, Vals); 4]>;

pub fn get(env: &Env, name: u32) -> Option<&Vals> {
    env.iter().rev().find(|e| e.0 == name).map(|e| &e.1)
}

fn text_ok(cx: &mut Cx<'_>, t: &Text, v: Val, env: &Env) -> bool {
    match t {
        Text::Lit(l) => resolve(*l) == cx.text(v),
        Text::Re(r) => r.is_match(&cx.text(v)),
        Text::Hole(e) => {
            let s = cx.symbol(v);
            cx.eval(e, env).iter().any(|x| cx.symbol(*x) == s)
        }
    }
}

fn head_ok(cx: &mut Cx<'_>, heads: &[Head], kind: u32, env: &Env) -> bool {
    heads.iter().any(|hd| match hd {
        Head::Any => true,
        Head::Kind(k) => kind == *k,
        Head::Hole(e) => cx.eval(e, env).contains(&Val::Sym(kind)),
        Head::Not(hs) => !head_ok(cx, hs, kind, env),
    })
}

pub fn matches(cx: &mut Cx<'_>, e: &Elem, at: Loc, env: &mut Env) -> bool {
    match e {
        Elem::Any => true,
        Elem::Alt(alts) => alts.iter().any(|a| matches(cx, a, at, env)),
        Elem::Capture(name, test, _) => {
            let bound = get(env, *name).map(|v| v.contains(&Val::Node(at)));
            if bound == Some(false) {
                return false;
            }
            if let Some((neg, t)) = test {
                let mark = env.len();
                let ok = matches(cx, t, at, env);
                if *neg {
                    env.truncate(mark);
                }
                if ok == *neg {
                    return false;
                }
            }
            if bound.is_none() {
                env.push((*name, Val::Node(at).one()));
            }
            true
        }
        Elem::Node(heads, items) => {
            let kind = cx.node(at).kind();
            if !head_ok(cx, heads, kind, env) {
                return false;
            }
            let mark = env.len();
            let (flat, seq): (SmallVec<[&Item; 4]>, SmallVec<[&Item; 4]>) =
                (items.iter()).partition(|it| matches!(it.elem, Elem::Tag(..) | Elem::Text(_)));
            let ok = flat
                .iter()
                .all(|it| matches(cx, &it.elem, at, env) != it.neg)
                && sequence(cx, &seq, at, env);
            if !ok {
                env.truncate(mark);
            }
            ok
        }
        Elem::Text(t) => text_ok(cx, t, Val::Node(at), env),
        Elem::Tag(k, v) => match (cx.node(at).tag(*k), v) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(x), Some(t)) => text_ok(cx, t, x, env),
        },
        Elem::Hole(x, _) => cx.eval(x, env).contains(&Val::Node(at)),
        Elem::Extend(..) => false,
    }
}

fn fits(cx: &mut Cx<'_>, it: &Item, k: Loc, env: &mut Env) -> bool {
    it.field.is_none_or(|f| f == cx.store.node(k).field()) && matches(cx, &it.elem, k, env)
}

fn kid(cx: &Cx<'_>, at: Loc, j: usize) -> Loc {
    Loc::new(
        at.tree as usize,
        cx.store.node(at).tree.nodes[at.node as usize].kids[j],
    )
}

fn span(cx: &Cx<'_>, it: &Item, at: Loc, pos: usize, env: &Env) -> std::ops::Range<usize> {
    let t = cx.store.node(at).tree;
    let kids = &t.nodes[at.node as usize].kids;
    let root = cx.program.root;
    let mut cur = match get(env, root).map(|v| v.as_slice()) {
        Some([Val::Node(l)]) if l.tree == at.tree && root_guard(&it.elem, root).is_some() => l.node,
        _ => return pos..kids.len(),
    };
    while cur != NONE && t.nodes[cur as usize].parent != at.node {
        cur = t.nodes[cur as usize].parent;
    }
    match kids.iter().position(|&k| k == cur) {
        Some(j) if j >= pos => j..j + 1,
        _ => 0..0,
    }
}

fn spread(cx: &mut Cx<'_>, it: &Item, at: Loc, scope: std::ops::Range<usize>, env: &mut Env) {
    let mark = env.len();
    let got: Vals = scope
        .filter_map(|j| {
            let k = kid(cx, at, j);
            let ok = fits(cx, it, k, env);
            env.truncate(mark);
            ok.then_some(Val::Node(k))
        })
        .collect();
    if let Elem::Capture(n, ..) = it.elem {
        env.push((n, got));
    }
}

fn sequence(cx: &mut Cx<'_>, items: &[&Item], at: Loc, env: &mut Env) -> bool {
    let len = cx.store.node(at).tree.nodes[at.node as usize].kids.len();
    let mut pos = 0;
    for (i, it) in items.iter().enumerate() {
        let mark = env.len();
        if it.neg {
            if span(cx, it, at, 0, env).any(|j| fits(cx, it, kid(cx, at, j), env)) {
                return false;
            }
            continue;
        }
        if it.quant == Quant::Star {
            let next = items[i + 1..]
                .iter()
                .find(|x| !x.neg && x.quant != Quant::Star);
            let end = next
                .and_then(|n| {
                    span(cx, n, at, pos, env).find(|&j| {
                        let m = fits(cx, n, kid(cx, at, j), env);
                        env.truncate(mark);
                        m
                    })
                })
                .unwrap_or(len);
            spread(cx, it, at, pos..end, env);
            pos = end;
            continue;
        }
        match span(cx, it, at, pos, env).find(|&j| fits(cx, it, kid(cx, at, j), env)) {
            Some(j) => pos = j + 1,
            None if it.quant == Quant::Opt => {
                if let Elem::Capture(n, ..) = it.elem {
                    env.push((n, Vals::new()));
                }
            }
            None => return false,
        }
    }
    true
}

fn root_guard(e: &Elem, root: u32) -> Option<(usize, Option<&Elem>)> {
    match e {
        Elem::Capture(n, t, _) if *n == root => {
            Some((0, t.as_ref().filter(|t| !t.0).map(|t| &*t.1)))
        }
        Elem::Capture(_, Some((_, t)), _) => root_guard(t, root),
        Elem::Alt(a) => a.iter().find_map(|x| root_guard(x, root)),
        Elem::Node(_, items) => items
            .iter()
            .filter(|i| !i.neg)
            .find_map(|i| root_guard(&i.elem, root))
            .map(|(d, g)| (d + 1, g)),
        _ => None,
    }
}

pub fn root_path(e: &Elem, root: u32) -> (usize, Option<Vec<u32>>) {
    let (depth, guard) = root_guard(e, root).unwrap_or((0, Some(e)));
    let kinds = match guard {
        Some(Elem::Node(heads, _)) => heads
            .iter()
            .map(|h| match h {
                Head::Kind(k) => Some(*k),
                _ => None,
            })
            .collect(),
        _ => None,
    };
    (depth, kinds)
}

#[derive(Clone, Copy)]
pub struct Build {
    pub ti: u32,
    pub at: u32,
}

fn tree<'c>(cx: &'c mut Cx<'_>, b: Build) -> &'c mut Tree {
    cx.store.tree_mut(b.ti)
}

fn base(cx: &mut Cx<'_>, b: Build) -> NodeSpec {
    tree(cx, b).nodes[b.at as usize].spec
}

pub fn build(cx: &mut Cx<'_>, b: Build, e: &Elem, env: &Env, out: &mut Vec<u32>) {
    match e {
        Elem::Node(heads, items) => {
            let kind = match heads.first() {
                Some(Head::Kind(k)) => *k,
                Some(Head::Hole(x)) => match cx.eval(x, env).first().copied() {
                    Some(x) => cx.symbol(x),
                    None => 0,
                },
                _ => 0,
            };
            let base = base(cx, b);
            let id = tree(cx, b).add(
                NONE,
                NodeSpec {
                    kind,
                    field: 0,
                    sym: 0,
                    synth: true,
                    named: true,
                    ..base
                },
            );
            fill(cx, b, id, items, env);
            out.push(id);
        }
        Elem::Alt(a) => {
            if let Some(x) = a.first() {
                build(cx, b, x, env, out)
            }
        }
        Elem::Capture(n, _, rk) => {
            for v in get(env, *n).cloned().unwrap_or_default() {
                place(cx, b, v, *rk, out);
            }
        }
        Elem::Hole(x, rk) => {
            for v in cx.eval(x, env) {
                place(cx, b, v, *rk, out);
            }
        }
        Elem::Extend(n, items) => {
            for v in get(env, *n).cloned().unwrap_or_default() {
                if let Some(l) = v.loc()
                    && l.tree == b.ti
                {
                    let spec = base(cx, b);
                    let holder = tree(cx, b).add(NONE, spec);
                    fill(cx, b, holder, items, env);
                    cx.staged.push((l, holder));
                    out.push(l.node);
                }
            }
        }
        Elem::Text(Text::Lit(s)) => {
            let base = base(cx, b);
            out.push(tree(cx, b).add(
                NONE,
                NodeSpec {
                    kind: *s,
                    sym: *s,
                    synth: true,
                    named: false,
                    field: 0,
                    ..base
                },
            ));
        }
        _ => {}
    }
}

fn place(cx: &mut Cx<'_>, b: Build, v: Val, rk: Option<u32>, out: &mut Vec<u32>) {
    let id = match v {
        Val::Node(l) if l.tree == b.ti => {
            let t = tree(cx, b);
            let mut up = t.nodes[l.node as usize].parent;
            let free = up == NONE && l.node != t.root;
            while up != b.at && up != NONE {
                up = t.nodes[up as usize].parent;
            }
            (up == b.at || free)
                .then_some(l.node)
                .unwrap_or_else(|| t.copy(l.node))
        }
        Val::Node(_) | Val::Type(_) | Val::Int(_) | Val::Sym(_) => {
            let s = cx.symbol(v);
            let base = base(cx, b);
            tree(cx, b).add(
                NONE,
                NodeSpec {
                    kind: s,
                    sym: s,
                    synth: true,
                    ..base
                },
            )
        }
        Val::Stop => return,
    };
    if let Some(k) = rk {
        let s = cx.symbol(Val::Node(Loc::new(b.ti as usize, id)));
        let spec = &mut tree(cx, b).nodes[id as usize].spec;
        spec.kind = k;
        spec.sym = s;
    }
    out.push(id);
}

fn fill(cx: &mut Cx<'_>, b: Build, id: u32, items: &[Item], env: &Env) {
    for it in items {
        match &it.elem {
            Elem::Text(t) => {
                let s = match t {
                    Text::Lit(s) => resolve(*s).to_owned(),
                    Text::Hole(x) => {
                        let vs = cx.eval(x, env);
                        text_of(cx, vs)
                    }
                    _ => continue,
                };
                let spec = &mut tree(cx, b).nodes[id as usize].spec;
                spec.sym = intern(&s);
                spec.synth = true;
            }
            Elem::Tag(k, v) => {
                let val = match v {
                    None => Val::sym("true"),
                    Some(Text::Lit(s)) => Val::Sym(*s),
                    Some(Text::Hole(x)) => match cx.eval(x, env).first().copied() {
                        Some(Val::Stop) | None => continue,
                        Some(v) => v,
                    },
                    Some(_) => continue,
                };
                tree(cx, b).set_tag(id, *k, val);
            }
            elem => {
                let mut kids = Vec::new();
                build(cx, b, elem, env, &mut kids);
                if it.quant == Quant::Opt
                    && let Elem::Node(_, inner) = elem
                    && !kids.is_empty()
                    && kids
                        .iter()
                        .all(|k| tree(cx, b).nodes[*k as usize].kids.is_empty())
                    && inner
                        .iter()
                        .any(|i| !matches!(i.elem, Elem::Text(_) | Elem::Tag(..)))
                {
                    continue;
                }
                kids.retain(|k| *k != id);
                let t = tree(cx, b);
                for &k in &kids {
                    if let Some(f) = it.field {
                        t.nodes[k as usize].spec.field = f;
                    }
                }
                t.adopt(id, t.nodes[id as usize].kids.len(), &kids);
            }
        }
    }
}

fn text_of(cx: &mut Cx<'_>, vs: Vals) -> String {
    vs.into_iter()
        .filter(|v| *v != Val::Stop)
        .map(|v| cx.text(v).into_owned())
        .collect::<Vec<_>>()
        .join("")
}
