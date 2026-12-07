pub mod graph;
#[macro_use]
mod roles;
mod names;
mod values;
mod walk;

use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use graph::PhiId;
pub use graph::{BlockId, SsaEngine, Value};
use tree_vm::Function;
use tree_vm::Node;
use tree_vm::Static;
use tree_vm::ext::function;
use tree_vm::ext::{Cx, EdgeKind, GroupIds, Loc, Module, Vals};

/// Builds a file's SSA in one call and writes what it found as edges: each read site and each
/// assignment to the nodes whose value it takes (`holds`) or that make it opaque (`opaques`), each
/// joined `__phi` to its operands, each call to the wildcard imports it sees (`wildcards`),
/// and each read site with no binding in the file to itself (`frees`).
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
    source_file, phi, declaration, def, rhs, member, defname, binding, qualifier, alias, ssa_branch, import_type, call, ssa_arm, import, ssa_loop, ssa_hint, object, ivar, side_effect, scope, obj, name, lambda, impl_block, decorator, callee, args, trait_type, supertype, struct_type, source_path, interface, enum_type, dispatch, destructure, config_field, class, arr, ssa_return });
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

/// The working state of one build. It lives for one call and is gone when the edges are out.
struct Build<'c, 'r, 't> {
    cx: &'c Cx<'r, 't, Ssa>,
    ids: GroupIds,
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
    read_outside: FxHashSet<u32>,
    unbound: FxHashSet<u32>,
    chains: FxHashMap<u32, u32>,
    reads: Vec<(u32, Read)>,
    wild_at: Vec<(u32, Arc<Vec<u32>>)>,
    named: FxHashMap<PhiId, u32>,
}

#[derive(Clone, Copy)]
enum Fact {
    Flow,
    Unknown,
    Wildcard,
    Free,
}

impl Module for Ssa {
    const NAME: &'static str = "ssa";

    fn functions() -> &'static [Function<Self>] {
        FUNCTIONS
    }

    const KINDS: &'static [&'static str] = Kinds::NAMES;
    const TAGS: &'static [&'static str] = Tags::NAMES;
}

static FUNCTIONS: &[Function<Ssa>] = &[function!(
    reads[tree],
    writes[out],
    "build",
    [one, edge, edge, edge, edge],
    |cx, a| {
        let Some(at) = a[0].first().and_then(|v| v.loc()) else {
            return Vals::new();
        };
        let root = cx.jump(at);
        if Loc::from(root) != Loc::from(root.host_root()) {
            return Vals::new();
        }
        let kinds = cx.statics()[1..].iter().map(|s| match s {
            Static::Edge(kind) => *kind,
            _ => unreachable!("edge kind arguments"),
        });
        let kinds: Vec<EdgeKind> = kinds.collect();
        let facts = Build::new(cx, root).run();
        let ids = cx.groups();
        for (fact, from, to) in facts {
            cx.link(kinds[fact as usize], ids.loc(from), ids.loc(to));
        }
        Vals::new()
    }
)];

impl<'c, 'r, 't> Build<'c, 'r, 't> {
    fn new(cx: &'c Cx<'r, 't, Ssa>, root: Node<'t>) -> Self {
        let (k, t) = (Kinds::bound(cx.declared().0), Tags::bound(cx.declared().1));
        let mut graph = SsaEngine::default();
        let cur = graph.block([]);
        let mut build = Self {
            cx,
            ids: cx.groups(),
            k,
            t,
            graph,
            cur,
            frames: Vec::new(),
            scopes: vec![(root.sym(), Vec::new())],
            visible: FxHashMap::default(),
            statics: FxHashMap::default(),
            keys: FxHashMap::default(),
            fields: FxHashMap::default(),
            wildcard: cx.vocab().sym("*"),
            wildcards: Arc::default(),
            bound: FxHashSet::default(),
            read_outside: FxHashSet::default(),
            unbound: FxHashSet::default(),
            chains: FxHashMap::default(),
            reads: Vec::new(),
            wild_at: Vec::new(),
            named: FxHashMap::default(),
        };
        for scope in std::iter::once(root).chain(root.children().filter(|c| c.is(k.source_file))) {
            build.predeclare(scope);
        }
        build
    }

    fn id(&self, c: Node<'t>) -> u32 {
        self.ids.id(c)
    }

    fn at(&self, id: u32) -> Node<'t> {
        self.cx.jump(self.ids.loc(id))
    }

    fn run(mut self) -> Vec<(Fact, u32, u32)> {
        self.walk();
        let mut facts = Vec::new();
        let named = std::mem::take(&mut self.named);
        let fact = |value: Value| match value {
            Value::Of(n) => Some((Fact::Flow, n)),
            Value::Opaque(n) => Some((Fact::Unknown, n)),
            Value::Phi(phi) => named.get(&phi).map(|&n| (Fact::Flow, n)),
            Value::Undefined => None,
        };
        let leaves = |value: Value| self.graph.leaves(value, |p| named.contains_key(&p));
        for (site, read) in &self.reads {
            let found = read.iter().map(|&v| leaves(v)).find(|l| !l.is_empty());
            if found.is_none() && self.unbound.contains(site) {
                facts.push((Fact::Free, *site, *site));
            }
            for (kind, to) in found.into_iter().flatten().filter_map(fact) {
                facts.push((kind, *site, to));
            }
        }
        for (&phi, &node) in &named {
            for &operand in self.graph.operands(phi) {
                let values = leaves(operand)
                    .into_iter()
                    .filter(|&v| v != Value::Phi(phi));
                for (kind, to) in values.filter_map(fact) {
                    facts.push((kind, node, to));
                }
            }
        }
        for (call, imports) in &self.wild_at {
            facts.extend(imports.iter().map(|&name| (Fact::Wildcard, *call, name)));
        }
        facts.sort_unstable_by_key(|&(kind, from, to)| (kind as u8, from, to));
        facts.dedup_by_key(|&mut (kind, from, to)| (kind as u8, from, to));
        facts
    }

    fn fork(&mut self, node: Option<Node<'t>>, sink: Option<Node<'t>>) {
        let k = self.k;
        let id = sink.map(|c| self.id(c));
        let node = node.map(|c| self.id(c));
        let sink = match sink {
            Some(c) if c.is(k.binding) => id,
            Some(c) if c.is(k.ssa_branch) => self.branch_sink(),
            _ => None,
        };
        let pre = self.cur;
        self.cur = self.graph.block([pre]);
        self.frames.push(Frame::Branch {
            node,
            pre,
            sink,
            exits: SmallVec::new(),
        });
    }

    fn branch_sink(&self) -> Option<u32> {
        self.frames
            .iter()
            .rev()
            .find_map(|f| match f {
                Frame::Branch { sink, .. } => Some(*sink),
                _ => None,
            })
            .flatten()
    }

    fn yields(&mut self, arm: Node<'t>, from: Option<Node<'t>>) {
        if let Some(sink) = self.branch_sink() {
            let sink = self.at(sink);
            let value = Value::Of(self.id(arm));
            self.bind(sink, &[value], from);
        }
    }

    fn join(&mut self) {
        let cur = self.cur;
        if let Some(Frame::Branch { pre, exits, .. }) = self.frames.last_mut() {
            exits.push(cur);
            let pre = *pre;
            self.cur = self.graph.block([pre]);
        }
    }

    fn loop_header(&mut self, c: Node<'t>) {
        let keys = self.phi_keys(Some(self.id(c)), None);
        let pre = self.cur;
        let header = self.graph.block([pre]);
        let phis = keys
            .into_iter()
            .map(|(key, node)| {
                let phi = self.graph.read(key, pre);
                let phi = self.graph.phi([phi]);
                self.name_phi(phi, node);
                self.graph.write(key, header, phi);
                (key, phi)
            })
            .collect();
        self.cur = self.graph.block([header]);
        self.frames.push(Frame::Loop { header, phis });
    }

    fn name_phi(&mut self, phi: Value, node: Option<u32>) {
        if let (Value::Phi(phi), Some(node)) = (phi, node) {
            self.named.insert(phi, node);
        }
    }

    /// The keys a join merges, each with the `__phi` node that names it, if any.
    fn phi_keys(&mut self, node: Option<u32>, sink: Option<u32>) -> Vec<(u32, Option<u32>)> {
        let k = self.k;
        let phis: Vec<Node<'t>> = node
            .map(|n| self.at(n).children().filter(|p| p.is(k.phi)).collect())
            .unwrap_or_default();
        let mut keys: Vec<(u32, Option<u32>)> = Vec::new();
        for p in phis {
            if let Some(key) = self.target(p) {
                keys.push((key, Some(self.id(p))));
            }
        }
        if let Some(key) = sink.and_then(|n| self.target(self.at(n))) {
            keys.push((key, None));
        }
        let mut at = 0;
        while let Some(&(key, _)) = keys.get(at) {
            at += 1;
            let fields = self.fields.get(&key).cloned().unwrap_or_default();
            for slot in fields.into_values() {
                if !keys.iter().any(|&(k, _)| k == slot) {
                    keys.push((slot, None));
                }
            }
        }
        keys
    }

    fn leave(&mut self) {
        match self.frames.pop() {
            Some(Frame::Branch {
                node,
                pre,
                sink,
                exits,
            }) => {
                if exits.is_empty() {
                    self.cur = pre;
                    return;
                }
                let keys = self.phi_keys(node, sink);
                let preds: SmallVec<[BlockId; 4]> = exits
                    .into_iter()
                    .chain(sink.is_none().then_some(pre))
                    .collect();
                let join = self.graph.block(preds.iter().copied());
                for (key, named) in keys {
                    let operands: SmallVec<[Value; 4]> =
                        preds.iter().map(|&p| self.graph.read(key, p)).collect();
                    if operands.iter().any(|v| *v != operands[0]) {
                        let phi = self.graph.phi(operands);
                        self.name_phi(phi, named);
                        self.graph.write(key, join, phi);
                    }
                }
                self.cur = join;
            }
            Some(Frame::Scope { wildcards, resume }) => {
                let (_, undo) = self.scopes.pop().unwrap_or_default();
                for (name, previous) in undo.into_iter().rev() {
                    match previous {
                        Some(previous) => self.visible.insert(name, previous),
                        None => self.visible.remove(&name),
                    };
                }
                if self.wildcards.len() > wildcards {
                    Arc::make_mut(&mut self.wildcards).truncate(wildcards);
                }
                if let Some(block) = resume {
                    self.cur = block;
                }
            }
            Some(Frame::Loop { header, phis }) => {
                let exit = self.cur;
                self.graph.add_pred(header, exit);
                for (key, phi) in phis {
                    let back = self.graph.read(key, exit);
                    self.graph.add_operand(phi, back);
                }
                self.cur = self.graph.block([header]);
            }
            None => {}
        }
    }

    /// The node an assignment from `rhs` takes its value and fields from: the record it builds,
    /// or the tail expression.
    fn source(&mut self, rhs: Node<'t>) -> Node<'t> {
        let k = self.k;
        let tail = self.tail(rhs);
        if tail.is(k.obj) {
            return tail;
        }
        if let Some(obj) = tail.child(k.obj) {
            return obj;
        }
        match (tail.child(k.callee), tail.child(k.args)) {
            (Some(callee), Some(args)) if self.names_class(callee) => args,
            _ => tail,
        }
    }

    fn tail(&self, node: Node<'t>) -> Node<'t> {
        let k = self.k;
        let stops = [
            k.call,
            k.member,
            k.ivar,
            k.obj,
            k.arr,
            k.lambda,
            k.ssa_branch,
            k.ssa_return,
        ];
        if stops.iter().any(|&kind| node.is(kind)) {
            return node;
        }
        tail_child(k, node).map_or(node, |c| self.tail(c))
    }

    fn ends_flow(&self, arm: Node<'t>) -> bool {
        let k = self.k;
        let tail = self.tail(arm);
        tail.is(k.ssa_return) || (tail.is(k.ssa_branch) && !tail.has(k.ssa_arm))
    }

    fn names_class(&mut self, callee: Node<'t>) -> bool {
        let k = self.k;
        if callee.sym() == 0 || callee.has(k.member) || callee.has(k.ivar) {
            return false;
        }
        let binding = self.binding(callee.sym());
        let value = self.graph.read(binding, self.cur);
        (self.graph.leaves(value, |_| false).into_iter()).any(|v| match v {
            Value::Of(n) => is_class(k, self.at(n)),
            _ => false,
        })
    }
}

fn is_class(k: Kinds, c: Node<'_>) -> bool {
    c.is(k.def) && {
        let class_like = k.class_like();
        c.children()
            .any(|n| class_like.iter().any(|&kind| n.is(kind)))
    }
}

fn tail_child(k: Kinds, node: Node<'_>) -> Option<Node<'_>> {
    node.children()
        .filter(|c| c.named() && !c.is(k.side_effect) && !c.is(k.phi))
        .last()
        .filter(|c| !(node.labelled() && c.lifted()))
}
