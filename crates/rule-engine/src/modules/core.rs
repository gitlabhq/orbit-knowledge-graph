//! The rules' common vocabulary: set operations, tree navigation, the graph
//! and declared indexes, and the writes a rule makes. Literal arguments
//! (edge kinds, index, row shape and template ids) arrive as numbers.

use crate::function;
use crate::tree::{Edge, EdgeKind};
use crate::{Cx, Distinct, Edit, Function, Id, Loc, Module, SETS, Tag, Val, Vals, WHOLE, one};

pub struct Core;

#[derive(Default)]
pub struct State;

impl Module for Core {
    const NAME: &'static str = "core";
    const KINDS: &'static [&'static str] = &["mount"];
    type State = State;

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }
}

static FUNCTIONS: &[Function<Core>] = &[
    function!(Inline, "minus", [set, set], |cx, a| {
        let drop: Distinct = cx.each(&a[1]).copied().collect();
        set(cx.each(&a[0]).copied().filter(|v| !drop.contains(v)))
    }),
    function!(Inline, "unique", [set], |_, a| match a[0].as_slice() {
        [v] => one(*v),
        _ => Vals::new(),
    }),
    function!(Inline, "instances", [set], |cx, a| {
        set(cx
            .each(&a[0])
            .copied()
            .filter(|v| matches!(v, Val::Type(_))))
    }),
    function!(Inline, "nodes", [set], |cx, a| set(cx
        .nodes(&a[0])
        .map(Val::Node))),
    function!(Inline, "list", [set], |cx, a| one(Val::List(
        cx.symbols().lists.intern(&a[0])
    ))),
    function!(Inline, "last", [set], |_, a| {
        a[0].last().map_or_else(Vals::new, |&v| one(v))
    }),
    function!(Inline, "aligned", [set, set], |cx, a| {
        let mut out = Distinct::default();
        for at in cx.nodes(&a[1]) {
            let node = cx.jump(at);
            let Some(parent) = node.parent() else {
                continue;
            };
            let ordinal = parent
                .children()
                .filter(|sibling| sibling.kind() == node.kind())
                .position(|sibling| sibling.index() == node.index());
            if let Some(counterpart) = ordinal.and_then(|n| cx.nodes(&a[0]).nth(n)) {
                out.push(Val::Node(counterpart));
            }
        }
        out.into_vals()
    }),
    function!(Inline, "root", [set], |cx, a| {
        set(cx
            .nodes(&a[0])
            .map(|at| Val::Node(cx.jump(at).host_root().into())))
    }),
    function!(Inline, "scope", [set], |cx, a| {
        let mut out = Distinct::default();
        for at in cx.nodes(&a[0]) {
            out.push(Val::Node(cx.scope_above(at).unwrap_or(at)));
        }
        out.into_vals()
    }),
    function!(Inline, "enclose", [set], |cx, a| {
        let mut out = Distinct::default();
        for at in cx.nodes(&a[0]) {
            let mut next = cx.scope_above(at);
            while let Some(scope) = next {
                out.push(Val::Node(scope));
                next = cx.scope_above(scope);
            }
        }
        out.into_vals()
    }),
    function!(Inline, "ancestors", [set], |cx, a| {
        cx.nodes(&a[0])
            .flat_map(|at| cx.jump(at).ancestors().map(|c| Val::Node(c.into())))
            .collect()
    }),
    function!(Inline, "follow", [set, edge, edge_key], |cx, a| {
        let kind = edge_kind(&a[1]);
        let key = (number(&a[2]) as u8).checked_sub(1);
        let mut out = Distinct::default();
        for at in cx.nodes(&a[0]) {
            cx.each(cx.edge_targets(kind, key, at))
                .for_each(|to| out.push(Val::Node(to)));
        }
        out.into_vals()
    }),
    function!(Inline, "select", [region, pattern, set], |cx, a| select(
        cx, a
    )),
    function!(Pure, "leads", [region, pattern, set], |cx, a| leads(cx, a)),
    function!(Effect, "edge", [edge, set, set, rest], |cx, a| {
        let kind = edge_kind(&a[0]);
        let attrs: Vec<(usize, u32)> = cx
            .symbols()
            .edge_attributes()
            .iter()
            .zip(&a[3..])
            .enumerate()
            .filter_map(|(slot, (attribute, vals))| {
                let value = match (attribute.node, vals.first()) {
                    (true, Some(v)) => v.loc()?.node.get(),
                    (false, Some(&Val::Sym(sym))) => sym,
                    _ => return None,
                };
                Some((slot, value))
            })
            .collect();
        for from in cx.nodes(&a[1]) {
            for to in cx.nodes(&a[2]) {
                let edge = Edge::new(from.ti, from.node, to.ti, to.node, kind);
                cx.emit(
                    attrs
                        .iter()
                        .fold(edge, |edge, &(slot, value)| edge.with_attr(slot, value)),
                );
            }
        }
        Vals::new()
    }),
    function!(Effect, "set_tag", [one, one, set, set], |cx, a| {
        let (key, on) = (number(&a[0]), number(&a[1]) as u16);
        if let Some(val) = first_sym(cx, &a[3]) {
            for at in cx.nodes(&a[2]) {
                cx.edit(Edit::Tag(Tag {
                    at: at.node,
                    key,
                    on,
                    val,
                }));
            }
        }
        Vals::new()
    }),
    function!(Effect, "parse", [set, set], |cx, a| {
        if let Some(frontend) = first_sym(cx, &a[1]) {
            for at in cx.nodes(&a[0]) {
                cx.edit(Edit::Parse {
                    at: at.node,
                    frontend,
                });
            }
        }
        Vals::new()
    }),
    function!(Effect, "build", [one, set, rest], |cx, a| {
        if let Some(at) = a[1].first().and_then(|v| v.loc()) {
            let syms = a[2..].iter().map(|v| first_sym(cx, v)).collect();
            cx.edit(Edit::Build {
                template: number(&a[0]) as u16,
                at: at.node,
                syms,
            });
        }
        Vals::new()
    }),
];

/// The matches of index `a[2]` for keys `a[3]`: owned by a node of `a[0]`,
/// under one, or in the trees of a set the walk reads, as region `a[1]` says.
fn select(cx: &mut Cx<'_, '_, Core>, a: &[Vals]) -> Vals {
    let (region, id) = (number(&a[1]), Id::new(number(&a[2])));
    let (mut out, mut scanned) = (Distinct::default(), 0);
    if let Some(set) = region.checked_sub(SETS) {
        for &k in cx.each(&a[3]) {
            let Some(key) = cx.text(k) else { continue };
            let found = cx.set_index(Id::new(set), id).and_then(|f| f.get(&key));
            scanned += found.map_or(0, Vec::len);
            for &found in cx.each(found.into_iter().flatten()) {
                out.push(Val::Node(found));
            }
        }
        return selected(cx, id, scanned, out);
    }
    for at in cx.nodes(&a[0]) {
        let Some((top, piece)) = cx.piece(at.ti, id) else {
            break;
        };
        let whole = region == UNDER;
        let anchor = match whole {
            true => (WHOLE, Id::new(WHOLE)),
            false => (at.ti.get() - top.get(), at.node),
        };
        for &k in cx.each(&a[3]) {
            let Some(key) = cx.text(k) else { continue };
            let found = piece.get(&(anchor, key));
            scanned += found.map_or(0, Vec::len);
            for &(pos, node) in cx.each(found.into_iter().flatten()) {
                let loc = Loc {
                    ti: Id::new(top.get() + pos),
                    node,
                };
                let inside = !whole
                    || (at.ti == top && at.node == Id::new(0))
                    || cx.jump(loc).ancestors().any(|a| Loc::from(a) == at);
                if inside {
                    out.push(Val::Node(loc));
                }
            }
        }
    }
    selected(cx, id, scanned, out)
}

fn selected(
    cx: &mut Cx<'_, '_, Core>,
    index: Id<crate::expr::IndexSpec>,
    scanned: usize,
    out: Distinct,
) -> Vals {
    let vals = out.into_vals();
    cx.observe_select(index, scanned as u32, vals.len() as u32);
    vals
}

/// For each key `t`, the `p` of every set index key `p/t`.
fn leads(cx: &mut Cx<'_, '_, Core>, a: &[Vals]) -> Vals {
    let (region, id) = (number(&a[1]), Id::new(number(&a[2])));
    let mut out = Distinct::default();
    let Some(set) = region.checked_sub(SETS) else {
        return out.into_vals();
    };
    for &k in cx.each(&a[3]) {
        let Some(tail) = cx.text(k) else { continue };
        let found = cx.tails(Id::new(set), id).and_then(|t| t.get(&tail));
        for &lead in found.into_iter().flatten() {
            out.push(Val::Sym(lead));
        }
    }
    out.into_vals()
}

const UNDER: u32 = 1;

fn set(vals: impl IntoIterator<Item = Val>) -> Vals {
    vals.into_iter().collect::<Distinct>().into_vals()
}

fn number(vals: &Vals) -> u32 {
    match vals.first() {
        Some(&Val::Sym(n)) => n,
        Some(&Val::Kind(k)) => u32::from(k),
        _ => 0,
    }
}

fn edge_kind(vals: &Vals) -> EdgeKind {
    EdgeKind(number(vals) as u16)
}

/// The first symbol of a set: a symbol, or a node's own text.
fn first_sym(cx: &Cx<'_, '_, Core>, vals: &Vals) -> Option<u32> {
    vals.iter().find_map(|&v| match v {
        Val::Sym(_) | Val::Node(_) => cx.text(v),
        _ => None,
    })
}
