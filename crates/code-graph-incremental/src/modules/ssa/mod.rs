pub mod graph;
#[macro_use]
mod roles;
mod names;
mod values;
mod walk;

use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

pub use graph::{BlockId, SsaEngine, Value};
use names::Names;
use tree_vm::Function;
use tree_vm::ext::function;
use tree_vm::ext::{Cx, Module, Vals};
use tree_vm::{Node, Val};
use values::Values;
use walk::Walk;

pub struct Ssa;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Key {
    Name(u32),
    Declaration(u32, u32),
    Field(u32, u32),
}

enum Frame {
    Scope {
        wildcards: usize,
        resume: Option<BlockId>,
    },
    Branch {
        node: Option<u32>,
        pre: BlockId,
        sink: Option<u32>,
        exits: SmallVec<[BlockId; 4]>,
    },
    Loop {
        header: BlockId,
        phis: Vec<(u32, Value)>,
    },
}

type Read = SmallVec<[Value; 2]>;

type Undo = Vec<(u32, Option<(u32, usize)>)>;

roles!(Kinds: u16 {
    source_file, phi, declaration, def, rhs, member, defname, binding, qualifier, alias, ssa_branch, import_type, call, ssa_arm, import, ssa_loop, ssa_hint, object, ivar, side_effect, scope, obj, name, lambda, impl_block, decorator, callee, args, trait_type, supertype, struct_type, source_path, interface, enum_type, dispatch, destructure, config_field, class, arr });
roles!(Tags: u32 { scoped, hoisted, lifted, implicit_self, type_only, weak, outer });

impl Kinds {
    fn class_like(self) -> [u16; 6] {
        [
            self.class,
            self.struct_type,
            self.impl_block,
            self.interface,
            self.trait_type,
            self.enum_type,
        ]
    }
}

#[derive(Default)]
pub struct State {
    k: Kinds,
    t: Tags,
    graph: SsaEngine,
    cur: BlockId,
    frames: Vec<Frame>,
    scopes: Vec<(u32, Undo)>,
    visible: FxHashMap<u32, (u32, usize)>,
    statics: FxHashMap<u32, Value>,
    keys: FxHashMap<Key, u32>,
    fields: FxHashMap<u32, FxHashMap<u32, u32>>,
    wildcard: u32,
    wildcards: Arc<Vec<u32>>,
    bound: FxHashSet<u32>,
    walking: bool,
    walked: bool,
    reads: FxHashMap<u32, Read>,
    seen: FxHashMap<u32, Vals>,
    read_outside: FxHashSet<u32>,
    wild_at: FxHashMap<u32, Arc<Vec<u32>>>,
    chains: FxHashMap<u32, u32>,
}

impl State {
    fn resolve(&self, read: &[Value]) -> Vec<Value> {
        read.iter()
            .map(|value| self.graph.resolve_value(value))
            .find(|found| !found.is_empty())
            .unwrap_or_default()
    }
}

impl Module for Ssa {
    const NAME: &'static str = "ssa";
    type State = State;

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }

    const KINDS: &'static [&'static str] = Kinds::NAMES;
    const TAGS: &'static [&'static str] = Tags::NAMES;
    const DEFS: &'static [&'static str] = &["value_of", "valued", "source"];

    fn start<'t>(cx: &mut Cx<'_, 't, Self>, root: Node<'t>) {
        let wildcard = cx.vocab().sym("*");
        let label = root.sym();
        let (k, t) = (Kinds::bound(cx.declared().0), Tags::bound(cx.declared().1));
        let s = cx.write();
        s.k = k;
        s.t = t;
        s.cur = s.graph.block([]);
        s.wildcard = wildcard;
        s.scopes = vec![(label, Vec::new())];
        for scope in top_level(root, k.source_file) {
            cx.predeclare(scope);
        }
    }

    fn finish(_: &mut Cx<'_, '_, Self>) {}
}

static FUNCTIONS: &[Function<Ssa>] = &[
    function!(reads [tree, state], writes [], cache on, "flow", [one], |cx, a| {
        let c = node(cx, a, 0);
        if c.sym_opt().is_none() {
            return Vals::new();
        }
        let id = cx.groups().id(c);
        if let Some(seen) = cx.settled().seen.get(&id) {
            return seen.clone();
        }
        let s = cx.settled();
        if let Some(found) = s.reads.get(&id).map(|read| s.resolve(read)) {
            return cx.vals(&found);
        }
        match cx.state().walking {
            true => {
                let read = cx.read(c);
                let found = cx.state().resolve(&read);
                cx.vals(&found)
            }
            false => {
                cx.walked();
                cx.state().seen.get(&id).cloned().unwrap_or_default()
            }
        }
    }),
    function!(reads [tree, state], writes [], cache on, "slot", [one], |cx, a| {
        cx.walked();
        let c = node(cx, a, 0);
        let k = cx.state().k;
        let slot = match c.is(k.binding) {
            true => cx.target(c),
            false => cx.field_slot(c),
        };
        slot.map_or_else(Vals::new, |slot| Val::Sym(slot).one())
    }),
    function!(reads [tree, state], writes [], cache off, "wildcards", [one], |cx, a| {
        cx.walked();
        let call = cx.groups().id(node(cx, a, 0));
        let found = cx.state().wild_at.get(&call).cloned().unwrap_or_default();
        Val::of(found.iter().map(|&node| cx.groups().loc(node)))
    }),
];

pub(super) trait Flow<'t> {
    fn vals(&self, values: &[Value]) -> Vals;
    fn fork(&mut self, node: Option<Node<'t>>, sink: Option<Node<'t>>);
    fn yields(&mut self, values: &[Val], from: Option<Node<'t>>);
    fn join(&mut self);
    fn loop_header(&mut self, c: Node<'t>);
    fn leave(&mut self);
    fn phi_keys(&mut self, node: Option<u32>, sink: Option<u32>) -> Vec<u32>;
}

impl<'t> Flow<'t> for Cx<'_, 't, Ssa> {
    fn vals(&self, values: &[Value]) -> Vals {
        values
            .iter()
            .filter_map(|value| match *value {
                Value::LocalDef(n) | Value::ImportRef(n) | Value::Call(n) => {
                    Some(Val::Node(self.groups().loc(n)))
                }
                Value::Type(n) => Some(Val::Type(self.groups().loc(n))),
                Value::Opaque => Some(Val::Opaque),
                _ => None,
            })
            .collect()
    }

    fn fork(&mut self, node: Option<Node<'t>>, sink: Option<Node<'t>>) {
        let k = self.state().k;
        let id = sink.map(|c| self.groups().id(c));
        let node = node.map(|c| self.groups().id(c));
        let s = self.write();
        let sink = match sink {
            Some(c) if c.is(k.binding) => id,
            Some(c) if c.is(k.ssa_branch) => s
                .frames
                .iter()
                .rev()
                .find_map(|f| match f {
                    Frame::Branch { sink, .. } => Some(*sink),
                    _ => None,
                })
                .flatten(),
            _ => None,
        };
        let pre = s.cur;
        s.cur = s.graph.block([pre]);
        s.frames.push(Frame::Branch {
            node,
            pre,
            sink,
            exits: SmallVec::new(),
        });
    }

    fn yields(&mut self, values: &[Val], from: Option<Node<'t>>) {
        let sink = self.state().frames.iter().rev().find_map(|f| match f {
            Frame::Branch { sink, .. } => Some(*sink),
            _ => None,
        });
        if let Some(Some(sink)) = sink {
            self.bind(self.jump(self.groups().loc(sink)), values, from);
        }
    }

    fn join(&mut self) {
        let s = self.write();
        let cur = s.cur;
        if let Some(Frame::Branch { pre, exits, .. }) = s.frames.last_mut() {
            exits.push(cur);
            let pre = *pre;
            s.cur = s.graph.block([pre]);
        }
    }

    fn loop_header(&mut self, c: Node<'t>) {
        let keys = self.phi_keys(Some(self.groups().id(c)), None);
        let s = self.write();
        let pre = s.cur;
        let header = s.graph.block([pre]);
        let phis = keys
            .into_iter()
            .map(|key| {
                let phi = s.graph.read(key, pre);
                let phi = s.graph.phi([phi]);
                s.graph.write(key, header, phi.clone());
                (key, phi)
            })
            .collect();
        s.cur = s.graph.block([header]);
        s.frames.push(Frame::Loop { header, phis });
    }

    fn phi_keys(&mut self, node: Option<u32>, sink: Option<u32>) -> Vec<u32> {
        let k = self.state().k;
        let phis = node.into_iter().flat_map(|n| {
            let c = self.jump(self.groups().loc(n));
            c.children().filter(|p| p.is(k.phi))
        });
        let sink = sink.map(|n| self.jump(self.groups().loc(n)));
        let targets: Vec<Node<'t>> = phis.chain(sink).collect();
        let mut keys: Vec<u32> = targets.into_iter().filter_map(|t| self.target(t)).collect();
        let mut at = 0;
        while let Some(&key) = keys.get(at) {
            at += 1;
            let fields = self.state().fields.get(&key).cloned().unwrap_or_default();
            for slot in fields.into_values() {
                if !keys.contains(&slot) {
                    keys.push(slot);
                }
            }
        }
        keys
    }

    fn leave(&mut self) {
        let frame = self.write().frames.pop();
        if let Some(Frame::Branch {
            node,
            pre,
            sink,
            exits,
        }) = frame
        {
            if exits.is_empty() {
                self.write().cur = pre;
                return;
            }
            let keys = self.phi_keys(node, sink);
            let s = self.write();
            let preds: SmallVec<[BlockId; 4]> = exits
                .into_iter()
                .chain(sink.is_none().then_some(pre))
                .collect();
            let join = s.graph.block(preds.iter().copied());
            for key in keys {
                let operands: SmallVec<[Value; 4]> =
                    preds.iter().map(|&p| s.graph.read(key, p)).collect();
                if operands.iter().any(|v| *v != operands[0]) {
                    let phi = s.graph.phi(operands);
                    s.graph.write(key, join, phi);
                }
            }
            s.cur = join;
            return;
        }
        let s = self.write();
        match frame {
            Some(Frame::Scope { wildcards, resume }) => {
                let (_, undo) = s.scopes.pop().unwrap_or_default();
                for (name, previous) in undo.into_iter().rev() {
                    match previous {
                        Some(previous) => s.visible.insert(name, previous),
                        None => s.visible.remove(&name),
                    };
                }
                if s.wildcards.len() > wildcards {
                    Arc::make_mut(&mut s.wildcards).truncate(wildcards);
                }
                if let Some(block) = resume {
                    s.cur = block;
                }
            }
            Some(Frame::Loop { header, phis }) => {
                let exit = s.cur;
                s.graph.add_pred(header, exit);
                for (key, phi) in phis {
                    let back = s.graph.read(key, exit);
                    s.graph.add_operand(&phi, back);
                }
                s.cur = s.graph.block([header]);
            }
            Some(Frame::Branch { .. }) | None => {}
        }
    }
}

fn is_class(k: Kinds, c: Node<'_>) -> bool {
    let class_like = k.class_like();
    c.children()
        .any(|n| class_like.iter().any(|&kind| n.is(kind)))
}

fn tail_child(k: Kinds, node: Node<'_>) -> Option<Node<'_>> {
    node.children()
        .filter(|c| c.named() && !c.is(k.side_effect) && !c.is(k.phi))
        .last()
        .filter(|c| !(node.labelled() && c.lifted()))
}

fn node<'t, M: Module>(cx: &Cx<'_, 't, M>, args: &[Vals], at: usize) -> Node<'t> {
    cx.jump(args[at][0].loc().expect("this argument is a node"))
}

fn top_level(root: Node<'_>, source_file: u16) -> impl Iterator<Item = Node<'_>> {
    std::iter::once(root).chain(root.children().filter(move |c| c.is(source_file)))
}
