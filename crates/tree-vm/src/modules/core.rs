use crate::function;
use crate::tree::edit::Edit;
use crate::tree::edit::Tag;
use crate::tree::value::Val;
use crate::tree::value::Vals;
use crate::tree::{Edge, EdgeKind};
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
    function!(reads [tree], writes [out], cache off, "edge", [edge, set, set, rest], |cx, a| {
        let kind = edge_kind(&a[0]);
        let mut attrs: Vec<(usize, Vec<u32>)> = Vec::new();
        for (slot, (attribute, vals)) in (cx.vocab().declared.edge_attributes.iter())
            .zip(&a[3..])
            .enumerate()
        {
            let values: Vec<u32> = match attribute.node {
                true => vals.first().and_then(|v| v.loc()).map(|l| l.node.get()).into_iter().collect(),
                false => vals.iter().filter(|v| matches!(v, Val::Sym(_) | Val::Int(_))).filter_map(|&v| cx.vm.text(v)).collect(),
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
    function!(reads [tree], writes [out], cache off, "emit", [set], |cx, a| {
        cx.emit(&a[0]);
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
            let nodes = (a[2..].iter())
                .map(|v| v.iter().filter_map(|v| v.loc()).map(|l| l.node).collect())
                .collect();
            cx.edit(Edit::Build {
                template: number(&a[0]) as u16,
                at: at.node,
                syms,
                nodes,
            });
        }
        Vals::new()
    }),
];

fn number(vals: &Vals) -> u32 {
    match vals.first() {
        Some(&Val::Int(n)) => n,
        Some(&Val::Kind(k)) => u32::from(k),
        _ => 0,
    }
}

fn edge_kind(vals: &Vals) -> EdgeKind {
    EdgeKind(number(vals) as u16)
}

fn first_sym(cx: &Cx<'_, '_, Core>, vals: &Vals) -> Option<u32> {
    vals.iter().find_map(|&v| match v {
        Val::Sym(_) | Val::Int(_) | Val::Node(_) => cx.vm.text(v),
        _ => None,
    })
}
