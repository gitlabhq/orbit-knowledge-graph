use std::sync::Arc;

use regex::Regex;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::tree::{NAMED_FLAG, NONE, NodeSpec, SYNTH};
use crate::val::{Loc, TRUE, Val, Vals, intern, kind_bit, resolve};
use crate::vm::Cx;

#[derive(Debug, Clone)]
pub enum Expr {
    Var(u32),
    Lit(Vals),
    Term(Arc<Elem>),
    Call(Arc<Call>),
    Lambda(u32, Arc<Expr>),
    Or(Vec<Expr>),
}

#[derive(Debug, Clone, Default)]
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
    Data(u32),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

#[inline]
pub fn get(env: &Env, name: u32) -> Option<&Vals> {
    env.iter().rev().find(|e| e.0 == name).map(|e| &e.1)
}

fn text_ok(cx: &mut Cx<'_>, t: &Text, v: Val, env: &mut Env) -> bool {
    match t {
        Text::Lit(l) => resolve(*l) == cx.text(v),
        Text::Re(r) => r.is_match(&cx.text(v)),
        Text::Hole(e) => {
            let s = cx.symbol(v);
            cx.eval(e, env).iter().any(|x| cx.symbol(*x) == s)
        }
    }
}

fn head_ok(cx: &mut Cx<'_>, heads: &[Head], kind: u32, env: &mut Env) -> bool {
    heads.iter().any(|hd| match hd {
        Head::Any => true,
        Head::Kind(k) => kind == *k,
        Head::Hole(e) => cx.eval(e, env).contains(&Val::Sym(kind)),
        Head::Data(n) => cx.program.scopes[cx.scope]
            .data
            .get(n)
            .is_some_and(|v| v.contains(&Val::Sym(kind))),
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
                let (mark, ok) = (env.len(), matches(cx, t, at, env));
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
            let kind = cx.node_kind(at);
            if !head_ok(cx, heads, kind, env) {
                return false;
            }
            let mark = env.len();
            let (flat, seq): (SmallVec<[&Item; 4]>, SmallVec<[&Item; 4]>) = items
                .iter()
                .partition(|it| matches!(it.elem, Elem::Tag(..) | Elem::Text(_)));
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
        Elem::Tag(k, v) => match (cx.node_tag(at, *k), v) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(x), Some(t)) => text_ok(cx, t, x, env),
        },
        Elem::Hole(x, _) => cx.eval(x, env).contains(&Val::Node(at)),
        Elem::Extend(..) => false,
    }
}

fn fits(cx: &mut Cx<'_>, it: &Item, k: Loc, env: &mut Env) -> bool {
    it.field
        .is_none_or(|f| f == cx.tree(k.tree).nodes[k.node as usize].spec.field)
        && matches(cx, &it.elem, k, env)
}

fn find(cx: &mut Cx<'_>, it: &Item, at: Loc, from: u32, env: &mut Env, keep: bool) -> u32 {
    let root = cx.program.root;
    let (mut k, end, anchored) = match get(env, root).map(SmallVec::as_slice) {
        Some([Val::Node(l)]) if l.tree == at.tree && root_guard(&it.elem, root).is_some() => {
            let (t, mut cur) = (cx.tree(at.tree), l.node);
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
    let mark = env.len();
    while k != end {
        let ok = fits(cx, it, Loc::new(at.tree, k), env)
            && (!anchored
                || cx
                    .tree(at.tree)
                    .kids(at.node)
                    .skip_while(|&x| x != from)
                    .any(|x| x == k));
        if !keep || !ok {
            env.truncate(mark);
        }
        if ok {
            return k;
        }
        k = cx.tree(at.tree).nodes[k as usize].next;
    }
    NONE
}

fn sequence(cx: &mut Cx<'_>, items: &[&Item], at: Loc, env: &mut Env) -> bool {
    let first = cx.tree(at.tree).nodes[at.node as usize].first;
    let mut pos = first;
    for (i, it) in items.iter().enumerate() {
        if it.neg {
            if find(cx, it, at, first, env, false) != NONE {
                return false;
            }
            continue;
        }
        if it.quant == Quant::Star {
            let end = items[i + 1..]
                .iter()
                .find(|x| !x.neg && x.quant != Quant::Star)
                .map_or(NONE, |n| find(cx, n, at, pos, env, false));
            let (mut got, mut k, mark) = (Vals::new(), pos, env.len());
            while k != end {
                let l = Loc::new(at.tree, k);
                if fits(cx, it, l, env) {
                    got.push(Val::Node(l));
                }
                env.truncate(mark);
                k = cx.tree(at.tree).nodes[k as usize].next;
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
            j => pos = cx.tree(at.tree).nodes[j as usize].next,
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
    match e {
        Elem::Capture(_, Some((false, t)), _) => kinds(t, data),
        Elem::Alt(a) => a
            .iter()
            .map(|x| kinds(x, data))
            .collect::<Option<Vec<_>>>()
            .map(|k| k.concat()),
        Elem::Node(heads, _) => heads
            .iter()
            .map(|h| match h {
                Head::Kind(k) => Some(vec![*k]),
                Head::Data(n) => Some(
                    data.get(n)
                        .into_iter()
                        .flatten()
                        .filter_map(|v| if let Val::Sym(k) = v { Some(*k) } else { None })
                        .collect(),
                ),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .map(|k| k.concat()),
        _ => None,
    }
}

pub fn build(cx: &mut Cx<'_>, b: Loc, e: &Elem, env: &mut Env, out: &mut Vec<u32>) {
    match e {
        Elem::Node(heads, items) => {
            let kind = match heads.first() {
                Some(Head::Kind(k)) => *k,
                Some(Head::Hole(x)) => cx.eval(x, env).first().copied().map_or(0, |v| cx.symbol(v)),
                _ => 0,
            };
            let id = synth(cx, b, kind, 0, NAMED_FLAG | SYNTH);
            fill(cx, b, id, items, env);
            out.push(id);
        }
        Elem::Alt(a) => {
            if let Some(x) = a.first() {
                build(cx, b, x, env, out);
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
            let tag_only = items.iter().all(|it| matches!(it.elem, Elem::Tag(..)));
            for v in get(env, *n).cloned().unwrap_or_default() {
                let Some(l) = v.loc().filter(|l| l.tree == b.tree) else {
                    continue;
                };
                if tag_only {
                    for it in items {
                        if let Elem::Tag(k, tv) = &it.elem
                            && let Some(val) = eval_tag(cx, tv.as_ref(), env)
                        {
                            cx.s.staged_tags.push((l, *k, val));
                        }
                    }
                } else {
                    let holder = cx.s.holders.pop().unwrap_or_else(|| {
                        cx.local_tree_mut(b.tree).add(NONE, NodeSpec::default())
                    });
                    fill(cx, b, holder, items, env);
                    cx.s.staged.push((l, holder));
                }
                out.push(l.node);
            }
        }
        Elem::Text(Text::Lit(s)) => out.push(synth(cx, b, *s, *s, SYNTH)),
        _ => {}
    }
}

fn synth(cx: &mut Cx<'_>, b: Loc, kind: u32, sym: u32, flags: u32) -> u32 {
    let t = cx.local_tree_mut(b.tree);
    let base = t.nodes[b.node as usize].spec;
    t.add(
        NONE,
        NodeSpec {
            kind,
            sym,
            flags,
            field: 0,
            ..base
        },
    )
}

fn place(cx: &mut Cx<'_>, b: Loc, v: Val, rk: Option<u32>, out: &mut Vec<u32>) {
    let id = match v {
        Val::Node(l) if l.tree == b.tree => {
            let t = cx.local_tree_mut(b.tree);
            let mut up = t.nodes[l.node as usize].parent;
            while up != b.node && up != NONE {
                up = t.nodes[up as usize].parent;
            }
            let loose = t.nodes[l.node as usize].parent == NONE && l.node != t.root;
            if up == b.node || loose {
                l.node
            } else {
                t.copy(None, l.node, NONE, 0)
            }
        }
        Val::Stop => return,
        other => {
            let s = cx.symbol(other);
            let named = cx.local_tree_mut(b.tree).nodes[b.node as usize].spec.flags & NAMED_FLAG;
            synth(cx, b, s, s, named | SYNTH)
        }
    };
    if let Some(k) = rk {
        let s = cx.symbol(Val::Node(Loc::new(b.tree, id)));
        let t = cx.local_tree_mut(b.tree);
        t.invalidate_index();
        t.kind_mask |= kind_bit(k);
        (
            t.nodes[id as usize].spec.kind,
            t.nodes[id as usize].spec.sym,
        ) = (k, s);
        cx.mark_mutated();
    }
    out.push(id);
}

fn eval_tag(cx: &mut Cx<'_>, v: Option<&Text>, env: &mut Env) -> Option<Val> {
    match v {
        None => Some(TRUE),
        Some(Text::Lit(s)) => Some(Val::Sym(*s)),
        Some(Text::Hole(x)) => cx.eval(x, env).first().copied().filter(|&v| v != Val::Stop),
        _ => None,
    }
}

fn fill(cx: &mut Cx<'_>, b: Loc, id: u32, items: &[Item], env: &mut Env) {
    for it in items {
        match &it.elem {
            Elem::Text(t) => {
                let sym = match t {
                    Text::Lit(s) => *s,
                    Text::Hole(x) => {
                        let s: String = cx
                            .eval(x, env)
                            .into_iter()
                            .filter(|v| *v != Val::Stop)
                            .map(|v| cx.text(v).into_owned())
                            .collect();
                        intern(&s)
                    }
                    _ => continue,
                };
                let spec = &mut cx.local_tree_mut(b.tree).nodes[id as usize].spec;
                (spec.sym, spec.flags) = (sym, spec.flags | SYNTH);
            }
            Elem::Tag(k, v) => {
                if let Some(val) = eval_tag(cx, v.as_ref(), env) {
                    cx.local_tree_mut(b.tree).set_tag(id, *k, val);
                }
            }
            elem => {
                let mut kids = Vec::new();
                build(cx, b, elem, env, &mut kids);
                if it.quant == Quant::Opt
                    && let Elem::Node(_, inner) = elem
                    && !kids.is_empty()
                    && kids
                        .iter()
                        .all(|k| cx.local_tree_mut(b.tree).nodes[*k as usize].first == NONE)
                    && inner
                        .iter()
                        .any(|i| !matches!(i.elem, Elem::Text(_) | Elem::Tag(..)))
                {
                    continue;
                }
                kids.retain(|k| *k != id);
                let t = cx.local_tree_mut(b.tree);
                for &k in &kids {
                    if let Some(f) = it.field {
                        t.nodes[k as usize].spec.field = f;
                    }
                    t.splice(k, id, NONE);
                }
            }
        }
    }
}
