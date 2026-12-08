use regex::Regex;

use crate::base::{Loc, TRUE, Val, Vals, intern, resolve};
use rustc_hash::FxHashMap;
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

fn find(cx: &mut Cx<'_>, it: &Item, at: Loc, from: u32, env: &mut Env, keep: bool) -> u32 {
    let t = cx.store.node(at).tree;
    let root = cx.program.root;
    let (mut k, end, anchored) = match get(env, root).map(|v| v.as_slice()) {
        Some([Val::Node(l)]) if l.tree == at.tree && root_guard(&it.elem, root).is_some() => {
            let mut cur = l.node;
            while cur != NONE && t.nodes[cur as usize].parent != at.node {
                cur = t.nodes[cur as usize].parent;
            }
            (
                cur,
                t.nodes.get(cur as usize).map_or(NONE, |n| n.next),
                true,
            )
        }
        _ => (from, NONE, false),
    };
    let memo =
        (!anchored && closed(&it.elem, env)).then_some((it as *const Item as usize, at.node, from));
    let misses = &cx.store.files[at.tree as usize].memo;
    if memo.is_some_and(|m| misses.contains_key(&m)) {
        cx.read(crate::store::Block::Tree(at.tree));
        return NONE;
    }
    let mark = env.len();
    while k != end {
        let ok = fits(cx, it, Loc::new(at.tree as usize, k), env)
            && (!anchored
                || cx
                    .store
                    .node(at)
                    .tree
                    .kids(at.node)
                    .skip_while(|&x| x != from)
                    .any(|x| x == k));
        if !keep || !ok {
            env.truncate(mark);
        }
        if ok {
            return k;
        }
        k = cx.store.node(at).tree.nodes[k as usize].next;
    }
    if let Some(m) = memo {
        cx.store.files[at.tree as usize].memo.insert(m, NONE);
    }
    NONE
}

fn closed(e: &Elem, env: &Env) -> bool {
    let head = |h: &Head| !matches!(h, Head::Hole(_) | Head::Not(_));
    match e {
        Elem::Node(hs, items) => hs.iter().all(head) && items.iter().all(|i| closed(&i.elem, env)),
        Elem::Alt(a) => a.iter().all(|x| closed(x, env)),
        Elem::Capture(n, t, _) => {
            get(env, *n).is_none() && t.as_ref().is_none_or(|t| closed(&t.1, env))
        }
        Elem::Tag(_, t) => !matches!(t, Some(Text::Hole(_))),
        Elem::Text(t) => !matches!(t, Text::Hole(_)),
        Elem::Any => true,
        Elem::Hole(..) | Elem::Extend(..) => false,
    }
}

fn sequence(cx: &mut Cx<'_>, items: &[&Item], at: Loc, env: &mut Env) -> bool {
    let first = cx.store.node(at).tree.nodes[at.node as usize].first;
    let mut pos = first;
    for (i, it) in items.iter().enumerate() {
        if it.neg {
            if find(cx, it, at, first, env, false) != NONE {
                return false;
            }
            continue;
        }
        if it.quant == Quant::Star {
            let end = (items[i + 1..].iter())
                .find(|x| !x.neg && x.quant != Quant::Star)
                .map_or(NONE, |n| find(cx, n, at, pos, env, false));
            let (mut got, mut k, mark) = (Vals::new(), pos, env.len());
            while k != end {
                let l = Loc::new(at.tree as usize, k);
                if fits(cx, it, l, env) {
                    got.push(Val::Node(l));
                }
                env.truncate(mark);
                k = cx.store.node(at).tree.nodes[k as usize].next;
            }
            if let Elem::Capture(n, ..) = it.elem {
                env.push((n, got));
            }
            pos = end;
            continue;
        }
        match find(cx, it, at, pos, env, true) {
            NONE if it.quant == Quant::Opt => {
                if let Elem::Capture(n, ..) = it.elem {
                    env.push((n, Vals::new()));
                }
            }
            NONE => return false,
            j => pos = cx.store.node(at).tree.nodes[j as usize].next,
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

pub fn root_path(e: &Elem, root: u32, data: &FxHashMap<u32, Vals>) -> (usize, Option<Vec<u32>>) {
    let (depth, guard) = root_guard(e, root).unwrap_or((0, Some(e)));
    (depth, guard.and_then(|g| kinds(g, data)))
}

fn kinds(e: &Elem, data: &FxHashMap<u32, Vals>) -> Option<Vec<u32>> {
    let all = |es: &mut dyn Iterator<Item = Option<Vec<u32>>>| es.collect::<Option<Vec<_>>>();
    match e {
        Elem::Capture(_, Some((false, t)), _) => kinds(t, data),
        Elem::Alt(a) => all(&mut a.iter().map(|x| kinds(x, data))).map(|k| k.concat()),
        Elem::Node(heads, _) => all(&mut heads.iter().map(|h| match h {
            Head::Kind(k) => Some(vec![*k]),
            Head::Hole(Expr::Call(c)) if c.f == intern("data") => match c.args.first() {
                Some(Expr::Lit(v)) if let Some(Val::Sym(name)) = v.first() => Some(
                    (data.get(name).into_iter().flatten())
                        .filter_map(|v| if let Val::Sym(k) = v { Some(*k) } else { None })
                        .collect(),
                ),
                _ => None,
            },
            _ => None,
        }))
        .map(|k| k.concat()),
        _ => None,
    }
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
    let spec = tree(cx, b).nodes[b.at as usize].spec;
    NodeSpec { flags: 0, ..spec }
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
                if let Some(l) = v.loc().filter(|l| l.tree == b.ti) {
                    let holder = (cx.holders.pop())
                        .unwrap_or_else(|| tree(cx, b).add(NONE, NodeSpec::default()));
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
            while up != b.at && up != NONE {
                up = t.nodes[up as usize].parent;
            }
            let loose = t.nodes[l.node as usize].parent == NONE && l.node != t.root;
            if up == b.at || loose {
                l.node
            } else {
                t.copy(l.node)
            }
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
                    None => TRUE,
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
                    && kids.iter().all(|k| tree(cx, b).is_leaf(*k))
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
                kids.iter().for_each(|&k| t.splice(k, id, NONE));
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
