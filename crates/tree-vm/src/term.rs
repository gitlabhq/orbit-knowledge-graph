use regex::Regex;

use crate::base::{Loc, Val, Vals, intern, resolve};
use crate::eval::{Cx, Expr};
use crate::tree::{NONE, NodeSpec, Tree};

#[derive(Debug, Clone)]
pub enum Head {
    Any,
    Named,
    Var(u32),
    Kind(u32),
    Data(u32),
}

#[derive(Debug, Clone)]
pub enum Text {
    Lit(u32),
    Re(Regex),
    Data(u32),
    Var(u32),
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

pub type Env = Vec<(u32, Vals)>;

pub fn get(env: &Env, name: u32) -> Option<&Vals> {
    env.iter().rev().find(|e| e.0 == name).map(|e| &e.1)
}

fn text_ok(cx: &mut Cx<'_>, t: &Text, s: &str, env: &Env) -> bool {
    match t {
        Text::Lit(l) => resolve(*l) == s,
        Text::Re(r) => r.is_match(s),
        Text::Data(d) => cx.data(*d).iter().any(|x| resolve(*x) == s),
        Text::Var(v) => get(env, *v)
            .cloned()
            .is_some_and(|vs| vs.iter().any(|x| cx.text(*x) == s)),
        Text::Hole(e) => {
            let vs = cx.eval(e, env);
            vs.iter().any(|x| cx.text(*x) == s)
        }
    }
}

fn head_ok(cx: &mut Cx<'_>, heads: &[Head], kind: u32, named: bool, env: &Env) -> bool {
    heads.iter().any(|hd| match hd {
        Head::Any => true,
        Head::Named => named,
        Head::Kind(k) => kind == *k,
        Head::Data(d) => cx.data(*d).contains(&kind),
        Head::Var(v) => get(env, *v)
            .cloned()
            .is_some_and(|vs| vs.iter().any(|x| cx.text(*x) == resolve(kind))),
    })
}

pub fn matches(cx: &mut Cx<'_>, e: &Elem, at: Loc, env: &mut Env) -> bool {
    match e {
        Elem::Any => true,
        Elem::Alt(alts) => alts.iter().any(|a| {
            let mark = env.len();
            let ok = matches(cx, a, at, env);
            if !ok {
                env.truncate(mark);
            }
            ok
        }),
        Elem::Capture(name, test, _) => {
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
            if let Some(v) = get(env, *name) {
                return v.contains(&Val::Node(at));
            }
            env.push((*name, Val::Node(at).one()));
            true
        }
        Elem::Node(heads, items) => {
            let n = cx.node(at);
            let (kind, named) = (n.kind(), n.named());
            if !head_ok(cx, heads, kind, named, env) {
                return false;
            }
            let mark = env.len();
            let mut seq = Vec::new();
            for it in items {
                let ok = match (&it.elem, it.field) {
                    (Elem::Tag(k, v), _) => {
                        let tag = cx.store.node(at).tag(*k);
                        let has = match (tag, v) {
                            (None, _) => false,
                            (Some(_), None) => true,
                            (Some(x), Some(t)) => {
                                let s = cx.text(x);
                                text_ok(cx, t, &s, env)
                            }
                        };
                        has != it.neg
                    }
                    (Elem::Text(t), _) => {
                        let s = cx.node(at).text().to_owned();
                        text_ok(cx, t, &s, env) != it.neg
                    }
                    _ => {
                        seq.push(it);
                        true
                    }
                };
                if !ok {
                    env.truncate(mark);
                    return false;
                }
            }
            let kids: Vec<(Loc, u32)> = cx
                .node(at)
                .children()
                .map(|k| (k.loc(), k.field()))
                .collect();
            if !sequence(cx, &seq, &kids, env) {
                env.truncate(mark);
                return false;
            }
            true
        }
        Elem::Text(t) => {
            let s = cx.text(Val::Node(at));
            text_ok(cx, t, &s, env)
        }
        Elem::Tag(k, _) => cx.node(at).tag(*k).is_some(),
        Elem::Hole(x, _) => cx.eval(x, env).contains(&Val::Node(at)),
        Elem::Extend(..) => false,
    }
}

fn spread(cx: &mut Cx<'_>, it: &Item, scope: &[(Loc, u32)], env: &mut Env) {
    let (name, test) = match &it.elem {
        Elem::Capture(n, t, _) => (Some(*n), t.as_ref()),
        _ => (None, None),
    };
    let mut got = Vals::new();
    for &(k, f) in scope {
        if it.field.is_some_and(|x| x != f) {
            continue;
        }
        let ok = match test {
            None => true,
            Some((neg, t)) => {
                let mark = env.len();
                let ok = matches(cx, t, k, env);
                env.truncate(mark);
                ok != *neg
            }
        };
        if ok {
            got.push(Val::Node(k));
        }
    }
    if let Some(n) = name {
        env.push((n, got));
    }
}

fn sequence(cx: &mut Cx<'_>, items: &[&Item], kids: &[(Loc, u32)], env: &mut Env) -> bool {
    let fits = |it: &Item, k: (Loc, u32)| it.field.is_none_or(|f| f == k.1);
    let mut pos = 0;
    for (i, it) in items.iter().enumerate() {
        let mark = env.len();
        if it.neg {
            let any = kids
                .iter()
                .any(|&k| fits(it, k) && matches(cx, &it.elem, k.0, env));
            env.truncate(mark);
            if any {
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
                    (pos..kids.len()).find(|&j| {
                        let m = fits(n, kids[j]) && matches(cx, &n.elem, kids[j].0, env);
                        env.truncate(mark);
                        m
                    })
                })
                .unwrap_or(kids.len());
            spread(cx, it, &kids[pos..end], env);
            pos = end;
            continue;
        }
        match (pos..kids.len()).find(|&j| {
            let m = fits(it, kids[j]) && matches(cx, &it.elem, kids[j].0, env);
            if !m {
                env.truncate(mark);
            }
            m
        }) {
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

pub fn root_depth(e: &Elem, root: u32) -> Option<usize> {
    match e {
        Elem::Capture(n, _, _) if *n == root => Some(0),
        Elem::Capture(_, Some((_, t)), _) => root_depth(t, root),
        Elem::Alt(a) => a.iter().find_map(|x| root_depth(x, root)),
        Elem::Node(_, items) => items
            .iter()
            .find_map(|it| {
                if it.neg {
                    None
                } else {
                    root_depth(&it.elem, root)
                }
            })
            .map(|d| d + 1),
        _ => None,
    }
}

pub fn root_kinds(e: &Elem, root: u32) -> Option<Vec<u32>> {
    fn guard(e: &Elem, root: u32) -> Option<&Elem> {
        match e {
            Elem::Capture(n, Some((false, t)), _) if *n == root => Some(t),
            Elem::Capture(_, Some((_, t)), _) => guard(t, root),
            Elem::Node(_, items) => items
                .iter()
                .filter(|i| !i.neg)
                .find_map(|i| guard(&i.elem, root)),
            _ => None,
        }
    }
    let top = root_depth(e, root).is_none() && matches!(e, Elem::Node(..));
    match if top { Some(e) } else { guard(e, root) } {
        Some(Elem::Node(heads, _)) => heads
            .iter()
            .map(|h| match h {
                Head::Kind(k) => Some(*k),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

#[derive(Clone, Copy)]
pub struct Build {
    pub ti: u32,
    pub at: u32,
}

fn tree<'c>(cx: &'c mut Cx<'_>, b: Build) -> &'c mut Tree {
    &mut cx.store.files[b.ti as usize].tree
}

fn base(cx: &mut Cx<'_>, b: Build) -> NodeSpec {
    tree(cx, b).nodes[b.at as usize].spec
}

pub fn build(cx: &mut Cx<'_>, b: Build, e: &Elem, env: &Env, out: &mut Vec<u32>) {
    match e {
        Elem::Node(heads, items) => {
            let kind = match heads.first() {
                Some(Head::Kind(k)) => *k,
                Some(Head::Var(v)) => match get(env, *v).and_then(|x| x.first().copied()) {
                    Some(x) => intern(&cx.text(x)),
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
                if let Val::Node(l) = v {
                    if l.tree == b.ti {
                        let spec = base(cx, b);
                        let holder = tree(cx, b).add(NONE, spec);
                        fill(cx, b, holder, items, env);
                        cx.staged.push((l, holder));
                        out.push(l.node);
                    }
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
            let mut up = l.node;
            while up != b.at && up != NONE {
                up = t.nodes[up as usize].parent;
            }
            if up == b.at { l.node } else { t.copy(l.node) }
        }
        Val::Node(_) | Val::Type(_) | Val::Int(_) | Val::Sym(_) => {
            let s = intern(&cx.text(v));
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
        let s = intern(&cx.text(Val::Node(Loc {
            tree: b.ti,
            node: id,
        })));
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
                    Text::Var(v) => text_of(cx, get(env, *v).cloned().unwrap_or_default()),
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
                    Some(Text::Var(x)) => match get(env, *x).and_then(|vs| vs.first().copied()) {
                        Some(v) => v,
                        None => continue,
                    },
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
                    && kids.iter().all(|k| {
                        tree(cx, b).nodes[*k as usize].kids.is_empty()
                            && matches!(elem, Elem::Node(..))
                    })
                    && !kids.is_empty()
                {
                    if let Elem::Node(_, inner) = elem {
                        if inner
                            .iter()
                            .any(|i| !matches!(i.elem, Elem::Text(_) | Elem::Tag(..)))
                        {
                            continue;
                        }
                    }
                }
                for k in kids {
                    if k == id {
                        continue;
                    }
                    tree(cx, b).detach(k);
                    tree(cx, b).nodes[k as usize].parent = id;
                    if let Some(f) = it.field {
                        tree(cx, b).nodes[k as usize].spec.field = f;
                    }
                    tree(cx, b).nodes[id as usize].kids.push(k);
                }
            }
        }
    }
}

fn text_of(cx: &mut Cx<'_>, vs: Vals) -> String {
    vs.into_iter()
        .filter(|v| *v != Val::Stop)
        .map(|v| cx.text(v))
        .collect::<Vec<_>>()
        .join("")
}
