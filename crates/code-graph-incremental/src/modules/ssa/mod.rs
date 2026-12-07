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
        pre: BlockId,
        sink: Option<u32>,
        exits: SmallVec<[BlockId; 4]>,
    },
    Loop(BlockId),
}

#[derive(Clone)]
enum Pending {
    Callee(Value, Option<Arc<Vec<u32>>>),
    Receiver(Value, Vec<Value>),
}

type Undo = Vec<(u32, Option<(u32, usize)>)>;

roles!(Kinds: u16 {
    source_file, declaration, def, rhs, member, defname, binding, qualifier, alias, ssa_branch, import_type, call, ssa_arm, import, ssa_loop, ssa_hint, object, ivar, side_effect, scope, obj, name, lambda, impl_block, decorator, callee, args, trait_type, supertype, struct_type, source_path, interface, enum_type, dispatch, destructure, config_field, class, arr });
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
    loops: Vec<(BlockId, u32, u32)>,
    loop_ends: FxHashMap<u32, u32>,
    assigned: FxHashMap<u32, Vec<u32>>,
    wildcard: u32,
    wildcards: Arc<Vec<u32>>,
    pending: FxHashMap<u32, Pending>,
    bound: FxHashSet<u32>,
    walking: bool,
    walked: bool,
    seen: FxHashMap<u32, Vals>,
    read_outside: FxHashSet<u32>,
    late: FxHashMap<u32, Vals>,
    wild_at: FxHashMap<u32, Arc<Vec<u32>>>,
    chains: FxHashMap<u32, u32>,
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
        s.cur = s.graph.add_block();
        s.graph.seal_block(s.cur);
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
        match cx.state().walking {
            true => cx.read(c),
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
    function!(reads [tree, state], writes [], cache on, "pending", [one], |cx, a| {
        cx.walked();
        let call = cx.groups().id(node(cx, a, 0));
        match cx.state().pending.get(&call) {
            Some(Pending::Callee(..)) => a[0].clone(),
            _ => Vals::new(),
        }
    }),
    function!(reads [tree, state], writes [], cache on, "deferred", [one], |cx, a| {
        cx.walked();
        let call = cx.groups().id(node(cx, a, 0));
        cx.state().late.get(&call).cloned().unwrap_or_default()
    }),
    function!(reads [tree, state], writes [], cache on, "wildcards", [one], |cx, a| {
        cx.walked();
        let call = cx.groups().id(node(cx, a, 0));
        let found = cx.state().wild_at.get(&call).cloned().unwrap_or_default();
        Val::of(found.iter().map(|&node| cx.groups().loc(node)))
    }),
];

pub(super) trait Flow<'t> {
    fn vals(&self, values: &[Value]) -> Vals;
    fn fork(&mut self, sink: Option<Node<'t>>);
    fn yields(&mut self, values: &[Val], from: Option<Node<'t>>);
    fn join(&mut self);
    fn loop_header(&mut self, c: Node<'t>);
    fn leave(&mut self);
    fn defer(&mut self, call: Node<'t>);
    fn deferred(&mut self, call: Node<'t>) -> Vals;
    fn pending(&mut self, callee: Node<'t>) -> Option<Value>;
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

    fn fork(&mut self, sink: Option<Node<'t>>) {
        let k = self.state().k;
        let id = sink.map(|c| self.groups().id(c));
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
        s.cur = s.graph.add_sealed_successor(pre);
        s.frames.push(Frame::Branch {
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
            s.cur = s.graph.add_sealed_successor(pre);
        }
    }

    fn loop_header(&mut self, c: Node<'t>) {
        if self.state().loop_ends.is_empty() {
            let (ends, assigned) = loop_spans(self.state().k, self.root().host_root(), |c| {
                self.groups().id(c)
            });
            let s = self.write();
            (s.loop_ends, s.assigned) = (ends, assigned);
        }
        let id = self.groups().id(c);
        let s = self.write();
        let end = s.loop_ends[&id];
        s.loops.push((s.cur, id, end));
        let (header, body) = s.graph.begin_loop(s.cur);
        s.cur = body;
        s.frames.push(Frame::Loop(header));
    }

    fn leave(&mut self) {
        let s = self.write();
        match s.frames.pop() {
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
            Some(Frame::Branch { pre, sink, exits }) => {
                s.cur = match exits.is_empty() {
                    true => pre,
                    false => {
                        let exits = exits.into_iter().chain(sink.is_none().then_some(pre));
                        s.graph.add_sealed_join(exits)
                    }
                };
            }
            Some(Frame::Loop(header)) => {
                s.loops.pop();
                s.cur = s.graph.finish_loop(header, s.cur);
            }
            None => {}
        }
    }

    fn defer(&mut self, call: Node<'t>) {
        let k = self.state().k;
        let Some(callee) = call.child(k.callee) else {
            return;
        };
        if let Some(value) = self.pending(callee) {
            let named = callee.sym_opt().is_some()
                && !callee.has(k.member)
                && !callee.has(k.ivar)
                && is_name_text(self.vocab().text(callee.sym()));
            let fallback = named.then(|| Arc::clone(&self.state().wildcards));
            let id = self.groups().id(call);
            let s = self.write();
            s.pending.insert(id, Pending::Callee(value, fallback));
            return;
        }
        let Some(object) = callee.child(k.member).and_then(|m| m.child(k.object)) else {
            return;
        };
        let leaf = !self.state().loops.is_empty() && object.children().next().is_none();
        if let Some(phi) = leaf.then(|| self.read_phi(object.sym())).flatten() {
            let seen = self.lookup(object.sym());
            let id = self.groups().id(call);
            let s = self.write();
            s.pending.insert(id, Pending::Receiver(phi, seen));
        }
    }

    fn deferred(&mut self, call: Node<'t>) -> Vals {
        let id = self.groups().id(call);
        let Some(pending) = self.state().pending.get(&id).cloned() else {
            return Vals::new();
        };
        let found = match pending {
            Pending::Callee(value, fallback) => {
                let mut found = self.state().graph.resolve_value(&value);
                if found.is_empty() {
                    let wildcards = fallback.iter().flat_map(|w| w.iter());
                    found.extend(wildcards.map(|&w| Value::ImportRef(w)));
                }
                found
            }
            Pending::Receiver(value, seen) => {
                let mut found = self.state().graph.resolve_value(&value);
                found.retain(|value| !seen.contains(value));
                found
            }
        };
        self.vals(&found)
    }

    fn pending(&mut self, callee: Node<'t>) -> Option<Value> {
        if let Some(slot) = self.field_slot(callee) {
            return Some(self.read_value(slot));
        }
        callee.sym_opt().and_then(|sym| self.read_phi(sym))
    }
}

fn loop_spans<'t>(
    k: Kinds,
    root: Node<'t>,
    id: impl Fn(Node<'t>) -> u32,
) -> (FxHashMap<u32, u32>, FxHashMap<u32, Vec<u32>>) {
    let (mut ends, mut assigned) = (FxHashMap::default(), FxHashMap::<u32, Vec<u32>>::default());
    let mut stack = vec![(root, false)];
    let mut last = id(root);
    while let Some((node, leaving)) = stack.pop() {
        if leaving {
            ends.insert(id(node), last + 1);
            continue;
        }
        last = id(node);
        if node.is(k.import) || node.is(k.import_type) {
            for name in node.subtree() {
                assigned.entry(name.sym()).or_default().push(last);
            }
            continue;
        }
        let assigns = [k.binding, k.defname, k.alias, k.ssa_hint]
            .into_iter()
            .any(|kind| node.is(kind));
        if assigns || node.has(k.declaration) {
            assigned.entry(node.sym()).or_default().push(last);
        }
        if node.is(k.ssa_loop) {
            stack.push((node, true));
        }
        stack.extend(node.children_rev().map(|child| (child, false)));
    }
    (ends, assigned)
}

fn is_name_text(text: &str) -> bool {
    !text.is_empty()
        && !text
            .chars()
            .any(|c| c.is_whitespace() || "()[]{}<>*&,;'\"=+/%^|~".contains(c))
}

fn is_class(k: Kinds, c: Node<'_>) -> bool {
    let class_like = k.class_like();
    c.children()
        .any(|n| class_like.iter().any(|&kind| n.is(kind)))
}

fn tail_child(k: Kinds, node: Node<'_>) -> Option<Node<'_>> {
    node.children()
        .filter(|c| c.named() && !c.is(k.side_effect))
        .last()
        .filter(|c| !(node.labelled() && c.lifted()))
}

fn node<'t, M: Module>(cx: &Cx<'_, 't, M>, args: &[Vals], at: usize) -> Node<'t> {
    cx.jump(args[at][0].loc().expect("this argument is a node"))
}

fn top_level(root: Node<'_>, source_file: u16) -> impl Iterator<Item = Node<'_>> {
    std::iter::once(root).chain(root.children().filter(move |c| c.is(source_file)))
}
