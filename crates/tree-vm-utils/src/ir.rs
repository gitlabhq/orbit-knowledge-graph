use std::sync::Arc;

use rustc_hash::FxHashMap;
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::{Val, Vals};
use tree_vm_next::program::{Phase, Quant};

pub(crate) const MULTI_PROLOGUE_LEN: u32 = 4;

#[derive(Debug, Clone)]
pub enum Expr {
    Var(Sym),
    Data(Sym),
    Lit(Vals),
    None,
    Term(Arc<Elem>),
    Pat { elem: Arc<Elem>, bind_root: bool },
    Call(Arc<Call>),
    Lambda(Vec<Sym>, Arc<Expr>),
    Or(Vec<Expr>),
    If(Box<Expr>, Box<Expr>, Box<Expr>),
    With(Box<Expr>, Option<Sym>, Box<Expr>),
}

#[derive(Debug, Clone, Default)]
pub struct Call {
    pub f: Sym,
    pub args: Vec<Expr>,
    pub named: Vec<(Sym, Expr)>,
}

#[derive(Debug, Clone)]
pub enum Head {
    Any,
    Kind(Sym),
    Hole(Expr),
    Data(Sym),
    Not(Vec<Head>),
}

#[derive(Debug, Clone)]
pub enum Text {
    Lit(Sym),
    Regex(Sym),
    Hole(Expr),
}

#[derive(Debug, Clone)]
pub enum Elem {
    Node(Vec<Head>, Vec<Item>),
    Alt(Vec<Elem>),
    Any,
    Capture(Sym, Option<(bool, Box<Elem>)>, Option<Sym>),
    Hole(Expr, Option<Sym>),
    Extend(Sym, Vec<Item>),
    Tag(Sym, Option<Text>),
    Text(Text),
}

#[derive(Debug, Clone)]
pub struct Item {
    pub neg: bool,
    pub field: Option<Sym>,
    pub elem: Elem,
    pub quant: Quant,
}

#[derive(Debug, Clone)]
pub enum Body {
    Expr(Expr),
    Cases(Vec<Case>),
}

#[derive(Debug, Clone)]
pub struct Case {
    pub term: Elem,
    pub body: Expr,
}

#[derive(Debug, Clone)]
pub struct Define {
    pub name_sym: Sym,
    pub params: Vec<Sym>,
    pub body: Body,
}

#[derive(Default, Clone)]
pub struct Scope {
    pub names: FxHashMap<Sym, u32>,
    pub data: FxHashMap<Sym, Vals>,
    pub sees: Vec<u32>,
}

#[derive(Clone)]
pub struct RawPass {
    pub name: String,
    pub repeat: bool,
    pub mounted: bool,
    pub bottom_up: bool,
    pub groups: Vec<Arc<Vec<Case>>>,
    pub by_kind: FxHashMap<Sym, Vec<(u16, u16)>>,
    pub any_kind: Vec<(u16, u16)>,
    pub kind_mask: u32,
}

pub struct FrontendPlan {
    pub long_strings: Vec<(Sym, Box<str>)>,
    pub bits: Arc<[Sym]>,
    pub scope_kinds: Vec<Sym>,
    pub defines: Vec<Define>,
    pub scopes: Vec<Scope>,
    pub root: Sym,
    pub phases: Vec<Phase>,
    pub passes: Vec<Vec<Vec<RawPass>>>,
    pub scope_names: Vec<String>,
    pub variants: FxHashMap<u32, Vec<Vec<Elem>>>,
    pub program_hash: [u8; 16],
}

pub fn root_guard(elem: &Elem, root: Sym) -> Option<(usize, Option<&Elem>)> {
    match elem {
        Elem::Capture(n, t, _) if *n == root => {
            Some((0, t.as_ref().filter(|(neg, _)| !*neg).map(|(_, i)| &**i)))
        }
        Elem::Capture(_, Some((_, i)), _) => root_guard(i, root),
        Elem::Alt(alts) => alts.iter().find_map(|a| root_guard(a, root)),
        Elem::Node(_, items) => items
            .iter()
            .filter(|i| !i.neg)
            .find_map(|i| root_guard(&i.elem, root))
            .map(|(d, g)| (d + 1, g)),
        _ => None,
    }
}

pub fn root_path(elem: &Elem, root: Sym, data: &FxHashMap<Sym, Vals>) -> (usize, Option<Vec<Sym>>) {
    let (depth, guard) = root_guard(elem, root).unwrap_or((0, Some(elem)));
    (depth, guard.and_then(|inner| kinds(inner, data)))
}

fn kinds(elem: &Elem, data: &FxHashMap<Sym, Vals>) -> Option<Vec<Sym>> {
    match elem {
        Elem::Capture(_, Some((false, i)), _) => kinds(i, data),
        Elem::Alt(alts) => alts
            .iter()
            .map(|a| kinds(a, data))
            .collect::<Option<Vec<_>>>()
            .map(|l| l.concat()),
        Elem::Node(heads, _) => heads
            .iter()
            .map(|h| match h {
                Head::Kind(k) => Some(vec![*k]),
                Head::Data(n) => Some(
                    data.get(n)
                        .into_iter()
                        .flatten()
                        .filter_map(|v| match *v {
                            Val::Str(k) => Some(k),
                            _ => None,
                        })
                        .collect(),
                ),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .map(|l| l.concat()),
        _ => None,
    }
}

pub fn collect_captures(elem: &Elem, out: &mut Vec<Sym>) {
    match elem {
        Elem::Capture(n, t, _) => {
            if !out.contains(n) {
                out.push(*n);
            }
            if let Some((_, i)) = t {
                collect_captures(i, out);
            }
        }
        Elem::Alt(alts) => alts.iter().for_each(|a| collect_captures(a, out)),
        Elem::Node(_, items) | Elem::Extend(_, items) => {
            items.iter().for_each(|i| collect_captures(&i.elem, out))
        }
        _ => {}
    }
}

pub fn free_expr(expr: &Expr, root: Sym, bound: &[Sym], outer: &[Sym], out: &mut Vec<Sym>) {
    match expr {
        Expr::Var(v) if !bound.contains(v) && outer.contains(v) && !out.contains(v) => out.push(*v),
        Expr::Or(alts) => alts
            .iter()
            .for_each(|a| free_expr(a, root, bound, outer, out)),
        Expr::If(c, t, e) => [c, t, e]
            .into_iter()
            .for_each(|x| free_expr(x, root, bound, outer, out)),
        Expr::With(v, p, b) => {
            free_expr(v, root, bound, outer, out);
            let mut next = bound.to_vec();
            next.extend(*p);
            free_expr(b, root, &next, outer, out);
        }
        Expr::Lambda(ps, b) => {
            let mut next = bound.to_vec();
            next.extend_from_slice(ps);
            free_expr(b, root, &next, outer, out);
        }
        Expr::Term(e) => free_elem(e, root, bound, outer, out),
        Expr::Pat { elem, bind_root } => {
            let mut next = bound.to_vec();
            if *bind_root {
                next.push(root);
                collect_captures(elem, &mut next);
            }
            free_elem(elem, root, &next, outer, out);
        }
        Expr::Call(c) => {
            c.args
                .iter()
                .for_each(|a| free_expr(a, root, bound, outer, out));
            c.named
                .iter()
                .for_each(|(_, v)| free_expr(v, root, bound, outer, out));
        }
        _ => {}
    }
}

pub fn free_elem(elem: &Elem, root: Sym, bound: &[Sym], outer: &[Sym], out: &mut Vec<Sym>) {
    fn head(h: &Head, root: Sym, b: &[Sym], o: &[Sym], out: &mut Vec<Sym>) {
        match h {
            Head::Hole(e) => free_expr(e, root, b, o, out),
            Head::Not(xs) => xs.iter().for_each(|x| head(x, root, b, o, out)),
            _ => {}
        }
    }
    match elem {
        Elem::Alt(alts) => alts
            .iter()
            .for_each(|a| free_elem(a, root, bound, outer, out)),
        Elem::Capture(n, t, _) => {
            if !bound.contains(n) && outer.contains(n) && !out.contains(n) {
                out.push(*n);
            }
            if let Some((_, i)) = t {
                free_elem(i, root, bound, outer, out);
            }
        }
        Elem::Extend(n, items) => {
            if !bound.contains(n) && outer.contains(n) && !out.contains(n) {
                out.push(*n);
            }
            items
                .iter()
                .for_each(|i| free_elem(&i.elem, root, bound, outer, out));
        }
        Elem::Hole(e, _) | Elem::Text(Text::Hole(e)) | Elem::Tag(_, Some(Text::Hole(e))) => {
            free_expr(e, root, bound, outer, out)
        }
        Elem::Node(heads, items) => {
            heads.iter().for_each(|h| head(h, root, bound, outer, out));
            items
                .iter()
                .for_each(|i| free_elem(&i.elem, root, bound, outer, out));
        }
        _ => {}
    }
}
