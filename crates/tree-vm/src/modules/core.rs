use crate::base::id::Id;
use crate::exec::res::{Of, WHOLE};
use crate::function;
use crate::program::host::SETS;
use crate::tree::edit::Edit;
use crate::tree::edit::Tag;
use crate::tree::value::Distinct;
use crate::tree::value::Loc;
use crate::tree::value::Val;
use crate::tree::value::Vals;
use crate::tree::{Edge, EdgeKind};
use crate::tree::{split, tree_id};
use crate::vm::cx::Cx;
use crate::vm::cx::Function;
use crate::vm::cx::Module;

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
    function!(reads [tree], writes [], cache off, "minus", [set, set], |cx, a| {
        let drop: Distinct = cx.each(&a[1]).copied().collect();
        set(cx.each(&a[0]).copied().filter(|v| !drop.contains(v)))
    }),
    function!(reads [tree], writes [], cache off, "unique", [set], |_, a| match a[0].as_slice() {
        [v] => v.one(),
        _ => Vals::new(),
    }),
    function!(reads [tree], writes [], cache off, "instances", [set], |cx, a| {
        set(cx
            .each(&a[0])
            .copied()
            .filter(|v| matches!(v, Val::Type(_))))
    }),
    function!(reads [tree], writes [], cache off, "nodes", [set], |cx, a| set(cx
        .nodes(&a[0])
        .map(Val::Node))),
    function!(reads [tree], writes [], cache off, "list", [set], |cx, a| Val::one(Val::List(
        cx.vm.symbols().intern_list(&a[0])
    ))),
    function!(reads [tree], writes [], cache off, "entry", [set, set], |cx, a| {
        let keys: Vec<u32> = cx.each(&a[0]).filter_map(|&k| cx.vm.text(k)).collect();
        let symbols = cx.vm.symbols();
        set(keys.iter().flat_map(|&k| {
            a[1].iter().map(move |&v| Val::List(symbols.intern_list(&[Val::Sym(k), v])))
        }))
    }),
    function!(reads [tree], writes [], cache off, "get", [set, set], |cx, a| {
        let keys: Distinct = cx.each(&a[1]).filter_map(|&k| cx.vm.text(k).map(Val::Sym)).collect();
        set(entries(cx, &a[0]).filter(|(k, _)| keys.contains(k)).map(|(_, v)| v))
    }),
    function!(reads [tree], writes [], cache off, "values", [set], |cx, a| set(
        entries(cx, &a[0]).map(|(_, v)| v)
    )),
    function!(reads [tree], writes [], cache off, "restrict", [set, set], |cx, a| {
        let keep: Distinct = cx.each(&a[1]).copied().collect();
        set(cx.each(&a[0]).copied().filter(|&e| entry_of(cx, e).is_some_and(|(_, v)| keep.contains(&v))))
    }),
    function!(reads [tree], writes [], cache off, "prefer", [set, set], |cx, a| {
        let taken: Distinct = entries(cx, &a[0]).map(|(k, _)| k).collect();
        let rest = cx.each(&a[1]).copied().filter(|&e| entry_of(cx, e).is_some_and(|(k, _)| !taken.contains(&k)));
        set(a[0].iter().copied().chain(rest.collect::<Vec<_>>()))
    }),
    function!(reads [tree], writes [], cache off, "single", [set], |cx, a| {
        let mut count = rustc_hash::FxHashMap::<Val, usize>::default();
        for (k, _) in entries(cx, &a[0]) {
            *count.entry(k).or_default() += 1;
        }
        set(cx.each(&a[0]).copied().filter(|&e| entry_of(cx, e).is_some_and(|(k, _)| count[&k] == 1)))
    }),
    function!(reads [tree], writes [], cache off, "last", [set], |_, a| {
        a[0].last().map_or_else(Vals::new, |&v| v.one())
    }),
    function!(reads [tree], writes [], cache off, "aligned", [set, set], |cx, a| {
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
    function!(reads [tree], writes [], cache off, "root", [set], |cx, a| {
        set(cx
            .nodes(&a[0])
            .map(|at| Val::Node(cx.jump(at).host_root().into())))
    }),
    function!(reads [tree], writes [], cache off, "scope", [set], |cx, a| {
        let mut out = Distinct::default();
        for at in cx.nodes(&a[0]) {
            out.push(Val::Node(scope_of(cx, at).unwrap_or(at)));
        }
        out.into_vals()
    }),
    function!(reads [tree], writes [], cache off, "enclose", [set], |cx, a| {
        let mut out = Distinct::default();
        for at in cx.nodes(&a[0]) {
            let mut next = scope_of(cx, at);
            while let Some(scope) = next {
                out.push(Val::Node(scope));
                next = scope_of(cx, scope);
            }
        }
        out.into_vals()
    }),
    function!(reads [tree], writes [], cache off, "ancestors", [set], |cx, a| {
        cx.nodes(&a[0])
            .flat_map(|at| cx.jump(at).ancestors().map(|c| Val::Node(c.into())))
            .collect()
    }),
    function!(reads [tree], writes [], cache off, "follow", [set, edge, edge_key], |cx, a| {
        let kind = edge_kind(&a[1]);
        let key = (number(&a[2]) as u8).checked_sub(1);
        let mut out = Distinct::default();
        for at in cx.nodes(&a[0]) {
            let targets = cx.vm.follow(kind, key, at);
            cx.each(targets).for_each(|to| out.push(Val::Node(to)));
        }
        out.into_vals()
    }),
    function!(reads [tree], writes [], cache off, "select", [region, pattern, set], |cx, a| select(
        cx, a
    )),
    function!(reads [tree], writes [out], cache off, "edge", [edge, set, set, rest], |cx, a| {
        let kind = edge_kind(&a[0]);
        let attrs: Vec<(usize, u32)> = cx
            .vocab()
            .declared
            .edge_attributes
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
                cx.emit_edge(
                    attrs
                        .iter()
                        .fold(edge, |edge, &(slot, value)| edge.with_attr(slot, value)),
                );
            }
        }
        Vals::new()
    }),
    function!(reads [tree], writes [out], cache off, "set_tag", [one, one, set, set], |cx, a| {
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
    function!(reads [tree], writes [out], cache off, "parse", [set, set], |cx, a| {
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
    function!(reads [tree], writes [out], cache off, "build", [one, set, rest], |cx, a| {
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

fn select(cx: &mut Cx<'_, '_, Core>, a: &[Vals]) -> Vals {
    let (region, id) = (number(&a[1]), number(&a[2]));
    let mut out = Distinct::default();
    if let Some(set) = region.checked_sub(SETS) {
        let Some(entries) = cx.vm.entries(Of::Set(set), id) else {
            return out.into_vals();
        };
        let entries = entries.get().expect("built");
        for &k in cx.each(&a[3]) {
            let Some(key) = cx.vm.text(k) else { continue };
            for &found in cx.each(entries.get(&(WHOLE, key)).into_iter().flatten()) {
                out.push(Val::Node(found));
            }
        }
        return out.into_vals();
    }
    let whole = region == UNDER;
    for at in cx.nodes(&a[0]).collect::<Vec<_>>() {
        let s = split(at.ti).0;
        let Some(entries) = cx.vm.entries(Of::Slot(s), id) else {
            break;
        };
        let entries = entries.get().expect("built");
        let anchor = if whole { WHOLE } else { at };
        let root = at.ti == tree_id(s, 0) && at.node == Id::new(0);
        for &k in cx.each(&a[3]) {
            let Some(key) = cx.vm.text(k) else { continue };
            for &loc in cx.each(entries.get(&(anchor, key)).into_iter().flatten()) {
                if !whole || root || cx.jump(loc).ancestors().any(|a| Loc::from(a) == at) {
                    out.push(Val::Node(loc));
                }
            }
        }
    }
    out.into_vals()
}

fn entry_of(cx: &Cx<'_, '_, Core>, v: Val) -> Option<(Val, Val)> {
    let Val::List(id) = v else { return None };
    match *cx.vm.symbols().list(id) {
        [k @ Val::Sym(_), v] => Some((k, v)),
        _ => None,
    }
}

fn entries<'a>(cx: &'a Cx<'_, '_, Core>, vals: &'a Vals) -> impl Iterator<Item = (Val, Val)> + 'a {
    cx.each(vals).filter_map(|&v| entry_of(cx, v))
}

fn scope_of(cx: &mut Cx<'_, '_, Core>, at: Loc) -> Option<Loc> {
    let (c, shape) = (cx.jump(at), cx.vm.inst.shape);
    let enclosing = &cx.vm.view.engine.image.runtime.enclosing;
    cx.vm.inst.scopes.above(c, enclosing, shape)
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

fn first_sym(cx: &Cx<'_, '_, Core>, vals: &Vals) -> Option<u32> {
    vals.iter().find_map(|&v| match v {
        Val::Sym(_) | Val::Node(_) => cx.vm.text(v),
        _ => None,
    })
}
