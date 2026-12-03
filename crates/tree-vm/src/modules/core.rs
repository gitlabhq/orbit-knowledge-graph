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
        let mut map = Pairs::new();
        for &k in cx.each(&a[0]) {
            if let Some(k) = cx.vm.text(k) {
                map.entry(k).or_default().extend(a[1].iter().copied());
            }
        }
        make(cx, map)
    }),
    function!(reads [tree], writes [], cache off, "get", [set, set], |cx, a| {
        let keys: Vec<u32> = cx.each(&a[1]).filter_map(|&k| cx.vm.text(k)).collect();
        let mut out = Distinct::default();
        for map in maps(cx, &a[0]) {
            for &k in &keys {
                let from = map.partition_point(|&(at, _)| at < k);
                let to = from + map[from..].partition_point(|&(at, _)| at == k);
                out.extend(map[from..to].iter().map(|&(_, v)| v));
            }
        }
        out.into_vals()
    }),
    function!(reads [tree], writes [], cache off, "values", [set], |cx, a| {
        let mut out = Distinct::default();
        for map in maps(cx, &a[0]) {
            out.extend(map.iter().map(|&(_, v)| v));
        }
        out.into_vals()
    }),
    function!(reads [tree], writes [], cache off, "restrict", [set, set], |cx, a| {
        let keep: Distinct = cx.each(&a[1]).copied().collect();
        let mut map = merged(cx, &a[0]);
        map.values_mut().for_each(|vals| vals.retain(|v| keep.contains(v)));
        map.retain(|_, vals| !vals.is_empty());
        make(cx, map)
    }),
    function!(reads [tree], writes [], cache off, "prefer", [set, set], |cx, a| {
        let mut map = merged(cx, &a[0]);
        for (k, vals) in merged(cx, &a[1]) {
            map.entry(k).or_insert(vals);
        }
        make(cx, map)
    }),
    function!(reads [tree], writes [], cache off, "merge", [set], |cx, a| {
        let map = merged(cx, &a[0]);
        make(cx, map)
    }),
    function!(reads [tree], writes [], cache off, "single", [set], |cx, a| {
        let mut map = merged(cx, &a[0]);
        map.retain(|_, vals| vals.len() == 1);
        make(cx, map)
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
        let mut attrs: Vec<(usize, Vec<u32>)> = Vec::new();
        for (slot, (attribute, vals)) in (cx.vocab().declared.edge_attributes.iter())
            .zip(&a[3..])
            .enumerate()
        {
            let values: Vec<u32> = match attribute.node {
                true => vals.first().and_then(|v| v.loc()).map(|l| l.node.get()).into_iter().collect(),
                false => vals.iter().filter_map(|&v| match v {
                    Val::Sym(sym) => Some(sym),
                    _ => None,
                }).collect(),
            };
            if !values.is_empty() {
                attrs.push((slot, values));
            }
        }
        for from in cx.nodes(&a[1]) {
            for to in cx.nodes(&a[2]) {
                let mut edges = vec![Edge::new(from.ti, from.node, to.ti, to.node, kind)];
                for (slot, values) in &attrs {
                    edges = edges
                        .iter()
                        .flat_map(|e| values.iter().map(|&v| e.with_attr(*slot, v)))
                        .collect();
                }
                edges.into_iter().for_each(|e| cx.emit_edge(e));
            }
        }
        Vals::new()
    }),
    function!(reads [tree], writes [], cache off, "table", [set, edge, set], |cx, a| {
        let kind = edge_kind(&a[1]);
        let declared = &cx.vocab().declared;
        let slot = (a[2].first().and_then(|&v| cx.vm.text(v)))
            .and_then(|sym| declared.edge_attribute(cx.vocab().text(sym)));
        let Some(slot) = slot else { return Vals::new() };
        let mut map = Pairs::new();
        for at in cx.nodes(&a[0]).collect::<Vec<_>>() {
            for e in cx.vm.edges_from(kind, at) {
                if let Some(key) = e.attr(slot) {
                    let into = map.entry(key).or_default();
                    let to = Val::Node(e.to_loc());
                    if !into.contains(&to) {
                        into.push(to);
                    }
                }
            }
        }
        make(cx, map)
    }),
    function!(reads [tree], writes [], cache off, "keys", [set], |cx, a| {
        set(maps(cx, &a[0]).into_iter().flatten().map(|(k, _)| Val::Sym(k)))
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

type Pairs = std::collections::BTreeMap<u32, Vec<Val>>;

/// Each map in `vals` as its (key, value) pairs, sorted by key.
fn maps(cx: &Cx<'_, '_, Core>, vals: &Vals) -> Vec<Vec<(u32, Val)>> {
    let symbols = cx.vm.symbols();
    cx.each(vals)
        .filter_map(|&v| match v {
            Val::Map(id) => Some(
                symbols
                    .list(id)
                    .chunks(2)
                    .filter_map(|p| match *p {
                        [Val::Sym(k), v] => Some((k, v)),
                        _ => None,
                    })
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

fn merged(cx: &Cx<'_, '_, Core>, vals: &Vals) -> Pairs {
    let mut out = Pairs::new();
    let mut seen = rustc_hash::FxHashSet::default();
    for map in maps(cx, vals) {
        for (k, v) in map {
            if seen.insert((k, v)) {
                out.entry(k).or_default().push(v);
            }
        }
    }
    out
}

/// One map value, or nothing for an empty map.
fn make(cx: &Cx<'_, '_, Core>, map: Pairs) -> Vals {
    if map.is_empty() {
        return Vals::new();
    }
    let flat: Vec<Val> = map
        .into_iter()
        .flat_map(|(k, vals)| set(vals).into_iter().flat_map(move |v| [Val::Sym(k), v]))
        .collect();
    Val::Map(cx.vm.symbols().intern_list(&flat)).one()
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
