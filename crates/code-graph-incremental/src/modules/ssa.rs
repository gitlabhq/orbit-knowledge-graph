use std::cell::OnceCell;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::{SmallVec, smallvec};
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::{Loc, Val, Vals, kind_bit, preorder};
use tree_vm_next::modules::Module;
use tree_vm_next::session::{DepKey, Session};
use tree_vm_next::tree::{ColdData, NAMED_FLAG, NONE, Node, SYNTH, Tree};
use tree_vm_next::vm::{Args, Native, View, Writes};

#[derive(Clone, Copy)]
struct NodeRef<'a> {
    tree: &'a Tree,
    session: &'a Session,
    cold: &'a OnceCell<Arc<ColdData>>,
    id: u32,
    ti: u32,
}

impl<'a> NodeRef<'a> {
    #[inline]
    fn data(&self) -> &'a Node {
        &self.tree.nodes[self.id as usize]
    }

    #[inline]
    fn kind(&self) -> Sym {
        self.tree.kind(self.id)
    }

    fn sym(&self) -> Sym {
        self.sym_opt().unwrap_or(Sym::EMPTY)
    }

    fn sym_opt(&self) -> Option<Sym> {
        let data = self.data();
        if data.sym != 0 {
            return Some(self.tree.sym(self.id));
        }
        if data.flags & SYNTH != 0 || self.tree.has_kids(self.id) {
            return None;
        }
        let text = self.source_text();
        (!text.is_empty()).then(|| Sym::from_str(text))
    }

    fn cold(&self) -> &'a ColdData {
        self.tree
            .cold
            .as_ref()
            .unwrap_or_else(|| self.cold.get_or_init(|| self.session.cold(self.ti)))
    }

    fn source_text(&self) -> &'a str {
        self.cold().source_text(self.id)
    }

    #[inline]
    fn at(&self, id: u32) -> NodeRef<'a> {
        NodeRef { id, ..*self }
    }

    fn parent(&self) -> Option<NodeRef<'a>> {
        let parent = self.data().parent;
        (parent != NONE).then(|| self.at(parent))
    }

    fn tag(&self, key: Sym) -> Option<Val> {
        self.tree.tag(self.id, key)
    }

    fn child(&self, kind: Sym) -> Option<NodeRef<'a>> {
        self.children().find(|kid| kid.kind() == kind)
    }

    fn child_sym(&self, kind: Sym) -> Option<Sym> {
        self.child(kind).and_then(|kid| kid.sym_opt())
    }

    #[inline]
    fn is(&self, kind: Sym) -> bool {
        self.kind() == kind
    }

    fn has(&self, kind: Sym) -> bool {
        self.child(kind).is_some()
    }

    fn has_tag(&self, key: Sym) -> bool {
        self.tag(key).is_some()
    }

    fn children(self) -> impl Iterator<Item = NodeRef<'a>> + 'a {
        self.tree.kids(self.id).map(move |kid| self.at(kid))
    }

    fn children_of(self, kind: Sym) -> impl Iterator<Item = NodeRef<'a>> + 'a {
        self.children().filter(move |kid| kid.kind() == kind)
    }

    fn preorder(self, open: impl Fn(NodeRef<'a>) -> bool) -> Vec<NodeRef<'a>> {
        preorder(self, |node, stack| {
            if node.id == self.id || open(node) {
                stack.extend(node.children());
            }
        })
    }
}

pub struct Ssa;

impl Module for Ssa {
    fn name(&self) -> &'static str {
        "ssa"
    }

    fn functions(&self) -> Vec<(&'static str, Native)> {
        vec![
            ("ssa_lookup", ssa_lookup),
            ("ssa_phi_prev", ssa_phi_prev),
            ("ssa_before", ssa_before),
        ]
    }
}

macro_rules! roles {
    ($($field:ident = $name:literal),* $(,)?) => {
        #[derive(Clone, Copy)]
        struct Roles { $($field: Sym,)* }
        impl Roles {
            const CONST: Self = Self { $($field: Sym::inline($name),)* };
        }
    };
}

roles! {
    source_file = "__source_file", declaration = "__declaration", def = "__def", rhs = "__rhs",
    member = "__member", defname = "__defname", binding = "__binding", qualifier = "__qualifier",
    alias = "__alias", ssa_branch = "__ssa_branch", import_type = "__import_type", call = "__call",
    ssa_arm = "__ssa_arm", import = "__import", ssa_loop = "__ssa_loop", ssa_hint = "__ssa_hint",
    object = "__object", ivar = "__ivar", side_effect = "__side_effect", scope = "__scope",
    obj = "__obj", name = "__name", lambda = "__lambda", impl_block = "__impl",
    decorator = "__decorator", callee = "__callee", args = "__args", trait_type = "__trait",
    supertype = "__supertype", struct_type = "__struct", source_path = "__source_path",
    interface = "__interface", enum_type = "__enum", destructure = "__destructure",
    config_field = "__field", class = "__class", arr = "__arr", ssa_return = "__ssa_return",
    ssa_typed = "__ssa_typed", str_lit = "__str", num_lit = "__num", bool_lit = "__bool",
    scoped = "scoped", hoisted = "hoisted", lifted = "lifted", labelled = "labelled",
    type_only = "type_only", weak = "weak", outer = "outer", opaque = "opaque",
    members_only = "members_only",
    ssa_phi = "__ssa_phi", ssa_free = "__ssa_free", star = "*",
}

impl Roles {
    fn class_like(self) -> [Sym; 6] {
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

const SSA_FREE: u32 = u32::MAX;
const SSA_PHI: u32 = u32::MAX - 1;
const SSA_OPAQUE: u32 = u32::MAX - 2;

#[inline]
fn decode_ssa_val(tree: u32, raw: u32) -> Val {
    match raw {
        SSA_FREE => Val::Str(Roles::CONST.ssa_free),
        SSA_PHI => Val::Str(Roles::CONST.ssa_phi),
        SSA_OPAQUE => Val::Str(Roles::CONST.opaque),
        node => Val::Node(Loc::new(tree, node)),
    }
}

struct FileSsa {
    read_sites: Box<[(u32, u32)]>,
    read_vals: Box<[u32]>,
    phi_prev: Box<[(u32, u32)]>,
    wildcard_runs: Box<[(u32, u32, u32)]>,
    wildcard_sets: Box<[Box<[u32]>]>,
}

impl FileSsa {
    fn approx_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + std::mem::size_of_val(&*self.read_sites)
            + std::mem::size_of_val(&*self.read_vals)
            + std::mem::size_of_val(&*self.phi_prev)
            + std::mem::size_of_val(&*self.wildcard_runs)
            + self
                .wildcard_sets
                .iter()
                .map(|s| 16 + s.len() * 4)
                .sum::<usize>()
            + 64
    }
}

fn sorted_find<T>(slice: &[(u32, T)], key: u32) -> Option<usize> {
    slice.binary_search_by_key(&key, |&(k, _)| k).ok()
}

fn load_file(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Option<(Loc, Arc<FileSsa>)> {
    if !writes.tick(1) {
        return None;
    }
    let site = args.arg(0).first().copied().and_then(Val::loc)?;
    writes.read_key(DepKey::Tree(site.tree));
    let tree_ver = view.dep_version(writes, DepKey::Tree(site.tree));
    let key = (u64::from(site.tree) << 32) | u64::from(tree_ver);
    let hot = view.session.store.hot();
    let ssa = if let Some(hit) = hot.get::<FileSsa>(0, key) {
        hit
    } else {
        let session = view.session;
        let tree = view.tree(writes, site.tree);
        let cold = OnceCell::new();
        let root = NodeRef {
            tree,
            session,
            cold: &cold,
            ti: site.tree,
            id: tree.root,
        };
        let built = Arc::new(Builder::new(root, session).run());
        hot.insert(0, key, Arc::clone(&built), built.approx_bytes());
        built
    };
    Some((site, ssa))
}

fn ssa_lookup(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    load_file(view, writes, args)
        .and_then(|(site, ssa)| {
            let pos = sorted_find(&ssa.read_sites, site.node)?;
            let start = pos.checked_sub(1).map_or(0, |p| ssa.read_sites[p].1) as usize;
            Some(
                ssa.read_vals[start..ssa.read_sites[pos].1 as usize]
                    .iter()
                    .map(|&raw| decode_ssa_val(site.tree, raw))
                    .collect(),
            )
        })
        .unwrap_or_default()
}

fn ssa_phi_prev(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    load_file(view, writes, args)
        .and_then(|(site, ssa)| {
            let prev = ssa.phi_prev[sorted_find(&ssa.phi_prev, site.node)?].1;
            Some(Val::Node(Loc::new(site.tree, prev)).one())
        })
        .unwrap_or_default()
}

fn ssa_before(view: &View<'_>, writes: &mut Writes, args: &Args<'_>) -> Vals {
    load_file(view, writes, args)
        .and_then(|(site, ssa)| {
            let idx = ssa
                .wildcard_runs
                .partition_point(|&(start, _, _)| start <= site.node);
            let &(_, end, set) = ssa.wildcard_runs.get(idx.checked_sub(1)?)?;
            if site.node >= end {
                return None;
            }
            Some(
                ssa.wildcard_sets[(set - 1) as usize]
                    .iter()
                    .map(|&id| Val::Node(Loc::new(site.tree, id)))
                    .collect(),
            )
        })
        .unwrap_or_default()
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
struct BlockId(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct PhiId(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Value {
    Of(u32),
    Opaque(u32),
    Phi(PhiId),
    Undefined,
}

#[derive(Default)]
struct PhiData {
    operands: SmallVec<[Value; 2]>,
    users: SmallVec<[PhiId; 2]>,
    redirect: Option<Value>,
}

#[derive(Default)]
struct BraunGraph {
    preds: Vec<SmallVec<[BlockId; 2]>>,
    sealed: Vec<bool>,
    incomplete: Vec<SmallVec<[(u32, PhiId); 2]>>,
    defs: FxHashMap<(u32, BlockId), Value>,
    phis: Vec<PhiData>,
}

impl BraunGraph {
    fn block(&mut self, preds: impl IntoIterator<Item = BlockId>, sealed: bool) -> BlockId {
        let id = BlockId(self.preds.len() as u32);
        self.preds.push(preds.into_iter().collect());
        self.sealed.push(sealed);
        self.incomplete.push(SmallVec::new());
        id
    }

    fn resolve(&mut self, mut val: Value) -> Value {
        let mut path: SmallVec<[PhiId; 8]> = SmallVec::new();
        while let Value::Phi(phi) = val {
            match self.phis[phi.0 as usize].redirect {
                Some(next) if next != val => {
                    path.push(phi);
                    val = next;
                }
                _ => break,
            }
        }
        for phi in path {
            self.phis[phi.0 as usize].redirect = Some(val);
        }
        val
    }

    fn push_operand(&mut self, phi: PhiId, raw: Value) {
        let op = self.resolve(raw);
        if let Value::Phi(op_phi) = op
            && op_phi != phi
        {
            self.phis[op_phi.0 as usize].users.push(phi);
        }
        self.phis[phi.0 as usize].operands.push(op);
    }

    fn new_phi(&mut self, operands: &[Value]) -> PhiId {
        let id = PhiId(self.phis.len() as u32);
        self.phis.push(PhiData::default());
        for &op in operands {
            self.push_operand(id, op);
        }
        id
    }

    fn read(&mut self, var: u32, start: BlockId) -> Value {
        if let Some(&val) = self.defs.get(&(var, start)) {
            return self.resolve(val);
        }
        let mut work: Vec<(BlockId, PhiId, usize)> = Vec::new();
        let mut trail: Vec<BlockId> = Vec::new();
        let mut cur = start;
        loop {
            let mark = trail.len();
            let mut resolved = loop {
                if let Some(&val) = self.defs.get(&(var, cur)) {
                    break self.resolve(val);
                }
                if !self.sealed[cur.0 as usize] {
                    let phi = self.new_phi(&[]);
                    self.incomplete[cur.0 as usize].push((var, phi));
                    let val = Value::Phi(phi);
                    self.defs.insert((var, cur), val);
                    break val;
                }
                match self.preds[cur.0 as usize].as_slice() {
                    [] => break Value::Undefined,
                    &[pred] => {
                        trail.push(cur);
                        cur = pred;
                    }
                    _ => {
                        let phi = self.new_phi(&[]);
                        self.defs.insert((var, cur), Value::Phi(phi));
                        let first = self.preds[cur.0 as usize][0];
                        work.push((cur, phi, 0));
                        cur = first;
                    }
                }
            };
            for b in trail.drain(mark..).step_by(16) {
                self.defs.insert((var, b), resolved);
            }

            loop {
                let Some((block, phi, idx)) = work.pop() else {
                    self.defs.insert((var, start), resolved);
                    return resolved;
                };
                self.push_operand(phi, resolved);
                let next = idx + 1;
                if next < self.preds[block.0 as usize].len() {
                    work.push((block, phi, next));
                    cur = self.preds[block.0 as usize][next];
                    break;
                }
                resolved = self.try_remove_trivial_phi(phi);
                self.defs.insert((var, block), resolved);
            }
        }
    }

    fn try_remove_trivial_phi(&mut self, root: PhiId) -> Value {
        let mut queue = SmallVec::<[PhiId; 8]>::from_slice(&[root]);
        let mut root_result = Value::Phi(root);
        while let Some(phi) = queue.pop() {
            if self.phis[phi.0 as usize].redirect.is_some() {
                continue;
            }
            let self_val = Value::Phi(phi);
            let mut same: Option<Value> = None;
            let mut trivial = true;
            for i in 0..self.phis[phi.0 as usize].operands.len() {
                let op = self.resolve(self.phis[phi.0 as usize].operands[i]);
                self.phis[phi.0 as usize].operands[i] = op;
                if op == self_val || Some(op) == same {
                    continue;
                }
                if same.is_some() {
                    trivial = false;
                    break;
                }
                same = Some(op);
            }
            if !trivial {
                continue;
            }
            let replacement = same.unwrap_or(Value::Undefined);
            self.phis[phi.0 as usize].redirect = Some(replacement);
            if phi == root {
                root_result = replacement;
            }
            for user in std::mem::take(&mut self.phis[phi.0 as usize].users) {
                if user != phi && self.phis[user.0 as usize].redirect.is_none() {
                    queue.push(user);
                }
            }
        }
        self.resolve(root_result)
    }

    fn seal_block(&mut self, block: BlockId) {
        let incomplete = std::mem::take(&mut self.incomplete[block.0 as usize]);
        let preds = self.preds[block.0 as usize].clone();
        for (var, phi) in incomplete {
            for &pred in &preds {
                let op = self.read(var, pred);
                self.push_operand(phi, op);
            }
            let resolved = self.try_remove_trivial_phi(phi);
            self.defs.insert((var, block), resolved);
        }
        self.sealed[block.0 as usize] = true;
    }

    fn leaves(&mut self, value: Value, kept: &impl Fn(PhiId) -> bool) -> SmallVec<[Value; 4]> {
        let start = self.resolve(value);
        match start {
            Value::Undefined => return SmallVec::new(),
            Value::Of(_) | Value::Opaque(_) => return smallvec![start],
            Value::Phi(phi) if kept(phi) => return smallvec![start],
            Value::Phi(_) => {}
        }
        let mut pending = SmallVec::<[Value; 8]>::from_slice(&[start]);
        let mut visited = FxHashSet::default();
        let mut out = SmallVec::new();
        while let Some(v) = pending.pop() {
            let v = self.resolve(v);
            if !visited.insert(v) {
                continue;
            }
            match v {
                Value::Phi(phi) if !kept(phi) => {
                    pending.extend(self.phis[phi.0 as usize].operands.iter().rev().copied());
                }
                Value::Undefined => {}
                _ => out.push(v),
            }
        }
        out
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Key {
    Name(Sym),
    Declaration(u32, Sym),
    Field(u32, Sym),
}

#[derive(Clone, Copy)]
enum VarDef {
    None,
    One(BlockId, Value),
    Many,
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
        writes: u32,
    },
    Loop {
        header: BlockId,
        writes: u32,
    },
}

enum Act {
    Leave,
    Fork(Option<u32>),
    LoopHeader,
    Bind { target: u32, rhs: Option<u32> },
    Declare(u32),
    Arm(u32),
    CaptureBinding(u32),
    HideBinding(u32),
    RestoreBinding(u32),
    SetAnnotation(bool),
}

enum Step {
    Visit(u32),
    Do(Act),
}

type Read = SmallVec<[Value; 2]>;
type Undo = Vec<(Sym, Option<(u32, usize)>)>;
type Fields = FxHashMap<Sym, u32>;

struct Builder<'t> {
    root: NodeRef<'t>,
    session: &'t Session,
    r: Roles,
    ssa_return_type: Sym,
    in_annotation: bool,
    graph: BraunGraph,
    cur: BlockId,
    open_loops: usize,
    writes: u32,
    frames: Vec<Frame>,
    scopes: Vec<(Sym, Undo)>,
    member_scopes: Vec<usize>,
    hidden: Vec<Value>,
    visible: FxHashMap<Sym, (u32, usize)>,
    statics: FxHashMap<u32, Value>,
    keys: FxHashMap<Key, u32>,
    var_defs: Vec<VarDef>,
    fields: FxHashMap<u32, Fields>,
    wildcards: Vec<u32>,
    wildcard_runs: Vec<(u32, u32, u32)>,
    wildcard_sets: Vec<Box<[u32]>>,
    wildcard_dirty: bool,
    bound: FxHashSet<u32>,
    read_outside: FxHashSet<u32>,
    unbound: FxHashSet<u32>,
    chains: FxHashMap<u32, u32>,
    reads: Vec<(u32, Read)>,
}

impl<'t> Builder<'t> {
    fn new(root: NodeRef<'t>, session: &'t Session) -> Self {
        let r = Roles::CONST;
        let mut graph = BraunGraph::default();
        let cur = graph.block([], true);
        let mut b = Self {
            root,
            session,
            r,
            ssa_return_type: session.intern("__ssa_return_type"),
            in_annotation: false,
            graph,
            cur,
            open_loops: 0,
            writes: 0,
            frames: Vec::new(),
            scopes: vec![(root.sym(), Vec::new())],
            member_scopes: Vec::new(),
            hidden: Vec::new(),
            visible: FxHashMap::default(),
            statics: FxHashMap::default(),
            keys: FxHashMap::default(),
            var_defs: Vec::new(),
            fields: FxHashMap::default(),
            wildcards: Vec::new(),
            wildcard_runs: Vec::new(),
            wildcard_sets: Vec::new(),
            wildcard_dirty: false,
            bound: FxHashSet::default(),
            read_outside: FxHashSet::default(),
            unbound: FxHashSet::default(),
            chains: FxHashMap::default(),
            reads: Vec::new(),
        };
        for scope in std::iter::once(root).chain(root.children_of(r.source_file)) {
            b.predeclare(scope);
        }
        b
    }

    #[inline]
    fn write_def(&mut self, var: u32, block: BlockId, val: Value) {
        let idx = var as usize;
        if idx >= self.var_defs.len() {
            self.var_defs.resize(idx + 1, VarDef::None);
        }
        self.var_defs[idx] = match self.var_defs[idx] {
            VarDef::None => VarDef::One(block, val),
            VarDef::One(b, _) if b == block => VarDef::One(block, val),
            _ => VarDef::Many,
        };
        self.writes = self.writes.wrapping_add(1);
        self.graph.defs.insert((var, block), val);
    }

    #[inline]
    fn read_def(&mut self, var: u32, block: BlockId) -> Value {
        if self.open_loops == 0 {
            match self
                .var_defs
                .get(var as usize)
                .copied()
                .unwrap_or(VarDef::None)
            {
                VarDef::None => return Value::Undefined,
                VarDef::One(b, val) if b == BlockId(0) || b == block => {
                    return self.graph.resolve(val);
                }
                VarDef::One(_, _) if block == BlockId(0) => return Value::Undefined,
                _ => {}
            }
        }
        self.graph.read(var, block)
    }

    fn is_call_binding(&self, id: u32) -> bool {
        let r = self.r;
        let node = self.root.at(id);
        node.is(r.binding)
            && !node.has(r.ssa_typed)
            && !node.has(r.qualifier)
            && node
                .child(r.rhs)
                .is_some_and(|rhs| self.tail(rhs).is(r.call))
    }

    fn run(mut self) -> FileSsa {
        self.walk();

        let r = self.r;
        let mut phi_head: FxHashMap<PhiId, u32> = FxHashMap::default();
        let mut phi_prev: FxHashMap<u32, u32> = FxHashMap::default();
        for idx in 0..self.graph.phis.len() {
            let phi = PhiId(idx as u32);
            if self.graph.phis[idx].redirect.is_some() || self.graph.phis[idx].operands.len() != 2 {
                continue;
            }
            let a = self.graph.resolve(self.graph.phis[idx].operands[0]);
            let b = self.graph.resolve(self.graph.phis[idx].operands[1]);
            let pair = match (a, b) {
                (Value::Of(head), other) if self.is_call_binding(head) => Some((head, other)),
                (other, Value::Of(head)) if self.is_call_binding(head) => Some((head, other)),
                _ => None,
            };
            if let Some((head, other)) = pair
                && let Some(prev) = match other {
                    Value::Phi(p) => phi_head.get(&p).copied(),
                    Value::Of(base) if self.is_call_binding(base) => Some(
                        self.root
                            .at(base)
                            .child(r.rhs)
                            .map_or(base, |rhs| self.tail(rhs).id),
                    ),
                    _ => None,
                }
            {
                phi_head.insert(phi, head);
                phi_prev.insert(head, prev);
            }
        }

        let is_kept = |p: PhiId| phi_head.contains_key(&p);
        let raw_reads = std::mem::take(&mut self.reads);
        let mut entries: Vec<(u32, SmallVec<[u32; 2]>)> = Vec::with_capacity(raw_reads.len());
        for (site, read) in raw_reads {
            let found = read
                .into_iter()
                .map(|v| self.graph.leaves(v, &is_kept))
                .find(|leaves| !leaves.is_empty());
            let Some(leaves) = found else {
                if self.unbound.contains(&site) {
                    entries.push((site, smallvec![SSA_FREE]));
                }
                continue;
            };
            if let [Value::Phi(phi)] = leaves.as_slice()
                && let Some(&head) = phi_head.get(phi)
            {
                entries.push((site, smallvec![SSA_PHI, head]));
                continue;
            }
            let mut vals: SmallVec<[u32; 2]> = SmallVec::new();
            for leaf in leaves {
                let val = match leaf {
                    Value::Of(n) => n,
                    Value::Opaque(_) => SSA_OPAQUE,
                    Value::Phi(phi) => match phi_head.get(&phi) {
                        Some(&head) => head,
                        None => continue,
                    },
                    Value::Undefined => continue,
                };
                if !vals.contains(&val) {
                    vals.push(val);
                }
            }
            if !vals.is_empty() {
                entries.push((site, vals));
            }
        }
        entries.sort_by_key(|&(site, _)| site);
        let (mut read_sites, mut read_vals) = (
            Vec::with_capacity(entries.len()),
            Vec::with_capacity(entries.len()),
        );
        for pos in 0..entries.len() {
            if entries
                .get(pos + 1)
                .is_some_and(|&(s, _)| s == entries[pos].0)
            {
                continue;
            }
            read_vals.extend_from_slice(&entries[pos].1);
            read_sites.push((entries[pos].0, read_vals.len() as u32));
        }
        let mut phi_prev: Vec<_> = phi_prev.into_iter().collect();
        phi_prev.sort_unstable_by_key(|&(k, _)| k);
        self.wildcard_runs
            .sort_unstable_by_key(|&(start, _, _)| start);
        let mut wildcard_runs: Vec<(u32, u32, u32)> = Vec::with_capacity(self.wildcard_runs.len());
        for run in self.wildcard_runs {
            match wildcard_runs.last_mut() {
                Some(last) if last.1 == run.0 && last.2 == run.2 => last.1 = run.1,
                _ => wildcard_runs.push(run),
            }
        }

        FileSsa {
            read_sites: read_sites.into_boxed_slice(),
            read_vals: read_vals.into_boxed_slice(),
            phi_prev: phi_prev.into_boxed_slice(),
            wildcard_runs: wildcard_runs.into_boxed_slice(),
            wildcard_sets: self.wildcard_sets.into_boxed_slice(),
        }
    }

    fn walk(&mut self) {
        let r = self.r;
        let mut stack: Vec<Step> = self.root.children().map(|c| Step::Visit(c.id)).collect();
        stack.reverse();
        while let Some(step) = stack.pop() {
            let is_chain = matches!(step, Step::Visit(n) if {
                let c = self.root.at(n);
                c.is(r.member) || c.is(r.object)
            });
            if !is_chain && !self.chains.is_empty() {
                self.chains.clear();
            }
            match step {
                Step::Visit(id) => self.visit(self.root.at(id), &mut stack),
                Step::Do(act) => self.act(act),
            }
        }
    }

    fn act(&mut self, act: Act) {
        match act {
            Act::Leave => self.leave(),
            Act::Fork(sink) => self.fork(sink.map(|id| self.root.at(id))),
            Act::LoopHeader => {
                let header = self.graph.block([self.cur], false);
                self.cur = self.graph.block([header], true);
                self.open_loops += 1;
                self.frames.push(Frame::Loop {
                    header,
                    writes: self.writes,
                });
            }
            Act::Bind { target, rhs } => {
                let target = self.root.at(target);
                let from = rhs.map(|id| self.source(self.root.at(id)));
                self.bind(target, &[Value::Of(target.id)], from);
            }
            Act::Declare(target) => self.bind(self.root.at(target), &[], None),
            Act::Arm(arm_id) => {
                let arm = self.root.at(arm_id);
                let alive = !self.ends_flow(arm);
                if alive && let Some(sink_id) = self.branch_sink() {
                    let from = self.source(arm);
                    self.bind(self.root.at(sink_id), &[Value::Of(arm.id)], Some(from));
                }
                let cur = self.cur;
                if let Some(Frame::Branch { pre, exits, .. }) = self.frames.last_mut() {
                    if alive {
                        exits.push(cur);
                    }
                    let pre = *pre;
                    self.cur = self.graph.block([pre], true);
                }
            }
            Act::CaptureBinding(lhs) => {
                let old = self.read_def(lhs, self.cur);
                self.hidden.push(old);
            }
            Act::HideBinding(lhs) => {
                let assigned = self.read_def(lhs, self.cur);
                if let Some(old) = self.hidden.pop() {
                    self.hidden.push(assigned);
                    self.write_def(lhs, self.cur, old);
                }
            }
            Act::RestoreBinding(lhs) => {
                if let Some(assigned) = self.hidden.pop() {
                    self.write_def(lhs, self.cur, assigned);
                }
            }
            Act::SetAnnotation(flag) => self.in_annotation = flag,
        }
    }

    #[inline]
    fn annotation_at(&self, node: NodeRef<'t>, cur: bool) -> bool {
        !node.is(self.r.def) && (node.is(self.r.ssa_typed) || node.is(self.ssa_return_type) || cur)
    }

    fn record_subtree(
        &mut self,
        roots: impl Iterator<Item = NodeRef<'t>>,
        skip: Option<&FxHashSet<u32>>,
        outside: bool,
    ) {
        let saved = self.in_annotation;
        let mut work: Vec<_> = roots.map(|n| (n, saved)).collect();
        while let Some((n, ann)) = work.pop() {
            let cur = self.annotation_at(n, ann);
            self.in_annotation = cur;
            self.record(n, !outside);
            if outside {
                self.read_outside.insert(n.id);
            }
            let at = work.len();
            work.extend(
                n.children()
                    .filter(|ch| skip.is_none_or(|s| !s.contains(&ch.id)))
                    .map(|ch| (ch, cur)),
            );
            work[at..].reverse();
        }
        self.in_annotation = saved;
    }

    fn record(&mut self, node: NodeRef<'t>, track_wildcards: bool) {
        let r = self.r;
        let spec = node.data();
        let kind = node.kind();
        let recordable = if spec.sym != 0 {
            kind != r.str_lit && kind != r.num_lit && kind != r.bool_lit && kind != r.source_path
        } else if spec.flags & SYNTH == 0
            && spec.flags & NAMED_FLAG != 0
            && node.children().next().is_none()
        {
            let text = node.source_text();
            !text.is_empty()
                && text.len() <= 128
                && !text.bytes().any(|b| {
                    b <= b' '
                        || matches!(
                            b,
                            b'"' | b'\''
                                | b'`'
                                | b'{'
                                | b'}'
                                | b'('
                                | b')'
                                | b'['
                                | b']'
                                | b';'
                                | b','
                                | b'/'
                                | b'\\'
                                | b'<'
                                | b'>'
                        )
                })
        } else {
            false
        };
        if recordable && !self.read_outside.contains(&node.id) {
            let found = self.read(node);
            self.reads.push((node.id, found));
        }
        if track_wildcards && !self.wildcards.is_empty() {
            if self.wildcard_dirty {
                self.wildcard_sets
                    .push(self.wildcards.clone().into_boxed_slice());
                self.wildcard_dirty = false;
            }
            let set = self.wildcard_sets.len() as u32;
            match self.wildcard_runs.last_mut() {
                Some(last) if last.1 == node.id && last.2 == set => last.1 = node.id + 1,
                _ => self.wildcard_runs.push((node.id, node.id + 1, set)),
            }
        }
    }

    fn bind_child_imports(&mut self, parent: NodeRef<'t>) {
        let r = self.r;
        for imp in parent
            .children()
            .filter(|i| i.is(r.import) || i.is(r.import_type))
        {
            self.bind_import(imp, !imp.has_tag(r.weak));
        }
    }

    fn visit(&mut self, node: NodeRef<'t>, stack: &mut Vec<Step>) {
        let r = self.r;
        let prev_ann = self.in_annotation;
        self.in_annotation = self.annotation_at(node, prev_ann);
        self.record(node, true);

        if node.is(r.import) || node.is(r.import_type) {
            self.bind_import(node, !node.has_tag(r.weak));
            self.in_annotation = prev_ann;
            return;
        }

        let mut exits: SmallVec<[Act; 2]> = SmallVec::new();
        if self.in_annotation != prev_ann {
            exits.push(Act::SetAnnotation(prev_ann));
        }
        let mut custom_steps: Option<Vec<Step>> = None;

        if node.is(r.call) {
            self.bind_child_imports(node);
        }

        if node.is(r.def) {
            let named = node.child_sym(r.defname).is_some();
            if named {
                for st in node.children_of(r.supertype) {
                    self.bind_child_imports(st);
                }
                let scoped = node.has_tag(r.scoped);
                let outers: SmallVec<[NodeRef<'t>; 4]> = node
                    .children()
                    .filter(|o| {
                        o.is(r.supertype) || o.has_tag(r.outer) || (!scoped && o.is(r.decorator))
                    })
                    .collect();
                self.record_subtree(outers.into_iter().rev(), None, true);
                self.declare_def(node);
            }
            let parent = self.cur;
            self.cur = self.graph.block([parent], true);
            self.enter_scope(node, Some(parent));
            exits.push(Act::Leave);
        } else if node.is(r.binding) {
            custom_steps = self.binding_order(node, &mut exits);
        } else if node.is(r.scope) {
            self.enter_scope(node, None);
            exits.push(Act::Leave);
        } else if node.is(r.lambda) {
            self.fork(None);
            exits.push(Act::Leave);
        } else if node.is(r.ssa_branch) {
            let arms: SmallVec<[u32; 4]> = node.children_of(r.ssa_arm).map(|a| a.id).collect();
            if !arms.is_empty() {
                let sink = match node.parent() {
                    Some(p) if p.is(r.rhs) => p.parent().filter(|b| b.is(r.binding)).map(|b| b.id),
                    Some(p) if p.is(r.ssa_arm) && p.children().all(|n| n.is(r.ssa_branch)) => {
                        Some(node.id)
                    }
                    _ => None,
                };
                let mut steps: Vec<Step> = node
                    .children()
                    .filter(|n| !n.is(r.ssa_arm))
                    .map(|n| Step::Visit(n.id))
                    .collect();
                steps.push(Step::Do(Act::Fork(sink)));
                steps.extend(arms.into_iter().map(Step::Visit));
                custom_steps = Some(steps);
                exits.push(Act::Leave);
            }
        } else if node.is(r.ssa_arm) && node.parent().is_some_and(|p| p.is(r.ssa_branch)) {
            exits.push(Act::Arm(node.id));
        } else if node.is(r.ssa_loop) {
            let lifted = node.children().find(|b| {
                b.is(r.binding) && b.has(r.declaration) && !b.has(r.rhs) && !b.has_tag(r.lifted)
            });
            match lifted {
                Some(b) => {
                    let mut steps = Vec::new();
                    for child in node.children() {
                        if child.id == b.id {
                            steps.push(Step::Do(Act::LoopHeader));
                        }
                        steps.push(Step::Visit(child.id));
                    }
                    custom_steps = Some(steps);
                }
                None => self.act(Act::LoopHeader),
            }
            exits.push(Act::Leave);
        }

        if let Some(steps) = &custom_steps {
            let planned: FxHashSet<u32> = steps
                .iter()
                .filter_map(|s| match *s {
                    Step::Visit(id) => Some(id),
                    Step::Do(_) => None,
                })
                .collect();
            let skipped: SmallVec<[NodeRef<'t>; 4]> = node
                .children()
                .filter(|n| !planned.contains(&n.id))
                .collect();
            self.record_subtree(skipped.into_iter(), Some(&planned), false);
        }

        stack.extend(exits.into_iter().rev().map(Step::Do));
        match custom_steps {
            Some(steps) => stack.extend(steps.into_iter().rev()),
            None => {
                let at = stack.len();
                stack.extend(node.children().map(|n| Step::Visit(n.id)));
                stack[at..].reverse();
            }
        }
    }

    fn binding_order(
        &mut self,
        node: NodeRef<'t>,
        exits: &mut SmallVec<[Act; 2]>,
    ) -> Option<Vec<Step>> {
        let r = self.r;
        let skip = Some(Vec::new());
        let parent = node.parent();
        let me = Value::Of(node.id);

        if node.has(r.qualifier) {
            self.bind(node, &[me], None);
            return skip;
        }
        if node.sym_opt().is_none()
            && parent.is_some_and(|p| p.is(r.def) && r.class_like().iter().any(|&k| p.has(k)))
        {
            return skip;
        }
        if parent.is_some_and(|p| p.is(r.destructure)) {
            if node.sym_opt().is_some() {
                let from = node.child(r.rhs).map(|rhs| self.source(rhs));
                self.bind(node, &[me], from);
            }
            return skip;
        }
        if parent.is_some_and(|p| p.is(r.ssa_loop)) && !node.has(r.rhs) {
            let calls: Vec<Value> = parent
                .and_then(|p| p.child(r.arr))
                .map(|arr| arr.children_of(r.call).map(|c| Value::Of(c.id)).collect())
                .unwrap_or_default();
            if !calls.is_empty() {
                self.bind(node, &calls, None);
                return skip;
            }
            if node.child_sym(r.declaration).is_some() && self.target(node).is_some() {
                self.bind(node, &[Value::Opaque(node.id)], None);
                return skip;
            }
        }
        let lhs = self.target(node)?;
        if !node.has(r.rhs) && node.child_sym(r.declaration).is_some() {
            return skip;
        }
        let leading: Vec<u32> = node.children_of(r.call).map(|n| n.id).collect();
        let rhs = node.child(r.rhs);
        let branch_pos =
            rhs.and_then(|rhs_node| rhs_node.children().position(|b| b.is(r.ssa_branch)));
        match (rhs, branch_pos) {
            (Some(rhs_node), Some(pos)) => {
                let siblings: Vec<u32> = rhs_node.children().map(|n| n.id).collect();
                let before = &siblings[..pos];
                let branch_id = siblings[pos];
                let after = &siblings[pos + 1..];
                let mut steps = Vec::with_capacity(siblings.len() + leading.len() + 3);
                steps.extend(before.iter().map(|&id| Step::Visit(id)));
                if !after.is_empty() {
                    steps.push(Step::Do(Act::CaptureBinding(lhs)));
                }
                steps.push(Step::Visit(branch_id));
                if !after.is_empty() {
                    steps.push(Step::Do(Act::HideBinding(lhs)));
                    steps.extend(after.iter().map(|&id| Step::Visit(id)));
                    steps.push(Step::Do(Act::RestoreBinding(lhs)));
                }
                steps.extend(leading.into_iter().map(Step::Visit));
                exits.push(Act::Declare(node.id));
                Some(steps)
            }
            _ => {
                let mut steps: Vec<Step> = rhs
                    .map(|n| n.children().map(|c| Step::Visit(c.id)).collect())
                    .unwrap_or_default();
                steps.extend(leading.into_iter().map(Step::Visit));
                exits.push(Act::Bind {
                    target: node.id,
                    rhs: rhs.map(|n| n.id),
                });
                Some(steps)
            }
        }
    }

    fn fork(&mut self, sink: Option<NodeRef<'t>>) {
        let r = self.r;
        let sink = match sink {
            Some(c) if c.is(r.binding) => Some(c.id),
            Some(c) if c.is(r.ssa_branch) => self.branch_sink(),
            _ => None,
        };
        let pre = self.cur;
        self.cur = self.graph.block([pre], true);
        self.frames.push(Frame::Branch {
            pre,
            sink,
            exits: SmallVec::new(),
            writes: self.writes,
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

    fn leave(&mut self) {
        match self.frames.pop() {
            Some(Frame::Branch {
                pre,
                sink,
                exits,
                writes,
            }) => {
                if exits.is_empty() || self.writes == writes {
                    self.cur = pre;
                    return;
                }
                let preds: SmallVec<[BlockId; 4]> = exits
                    .into_iter()
                    .chain(sink.is_none().then_some(pre))
                    .collect();
                self.cur = self.graph.block(preds, true);
            }
            Some(Frame::Scope { wildcards, resume }) => {
                let undo = self.scopes.pop().unwrap_or_default().1;
                self.member_scopes.pop_if(|at| *at == self.scopes.len());
                for (name, previous) in undo.into_iter().rev() {
                    match previous {
                        Some(prev) => self.visible.insert(name, prev),
                        None => self.visible.remove(&name),
                    };
                }
                if self.wildcards.len() != wildcards {
                    self.wildcards.truncate(wildcards);
                    self.wildcard_dirty = true;
                }
                if let Some(block) = resume {
                    self.cur = block;
                }
            }
            Some(Frame::Loop { header, writes }) => {
                let loop_pre = self.graph.preds[header.0 as usize][0];
                self.graph.preds[header.0 as usize].push(self.cur);
                self.graph.seal_block(header);
                self.open_loops -= 1;
                self.cur = if self.writes == writes {
                    loop_pre
                } else {
                    self.graph.block([header], true)
                };
            }
            None => {}
        }
    }

    fn key(&mut self, key: Key) -> u32 {
        if key == Key::Name(Sym::EMPTY) {
            return 0;
        }
        let next = self.keys.len() as u32 + 1;
        *self.keys.entry(key).or_insert(next)
    }

    fn visible_binding(&self, name: Sym) -> Option<(u32, usize)> {
        let current = self.scopes.len().saturating_sub(1);
        let mut hit = self.visible.get(&name).copied();
        while let Some((_, depth)) = hit
            && depth < current
            && self.member_scopes.contains(&depth)
        {
            hit = self.scopes[depth]
                .1
                .iter()
                .find(|&&(bound, prev)| bound == name && prev.is_none_or(|(_, d)| d < depth))
                .and_then(|&(_, previous)| previous);
        }
        hit
    }

    fn binding(&mut self, name: Sym) -> u32 {
        match self.visible_binding(name) {
            Some((binding, _)) => binding,
            None => self.key(Key::Name(name)),
        }
    }

    fn bind_name(&mut self, name: Sym, binding: u32) {
        let depth = self.scopes.len() - 1;
        let previous = self.visible.insert(name, (binding, depth));
        if previous.is_none_or(|(key, at)| at != depth || self.statics.contains_key(&key)) {
            self.scopes[depth].1.push((name, previous));
        }
    }

    fn declare(&mut self, node: NodeRef<'_>, name: Sym) -> u32 {
        let binding = match node.child_sym(self.r.declaration) {
            Some(_) => self.binding(name),
            None => self.key(Key::Declaration(node.id, name)),
        };
        self.bind_name(name, binding);
        binding
    }

    fn define(&mut self, node: NodeRef<'_>, name: Sym, value: Value) {
        let binding = self.declare(node, name);
        self.write_def(binding, self.cur, value);
        self.statics.insert(binding, value);
    }

    fn lookup_static(&self, name: Sym) -> Option<Value> {
        let &(binding, depth) = self.visible.get(&name)?;
        if let Some(&value) = self.statics.get(&binding) {
            return Some(value);
        }
        self.scopes[..=depth]
            .iter()
            .rev()
            .flat_map(|(_, undo)| undo.iter().rev())
            .filter(|(n, _)| *n == name)
            .map(|(_, prev)| *prev)
            .take_while(Option::is_some)
            .find_map(|prev| self.statics.get(&prev?.0).copied())
    }

    fn bound_at(&self, name: Sym, at: usize) -> Option<u32> {
        let hit = self.scopes[at + 1..]
            .iter()
            .flat_map(|(_, undo)| undo)
            .find_map(|&(n, prev)| (n == name).then_some(prev));
        hit.unwrap_or_else(|| self.visible.get(&name).copied())
            .filter(|&(_, depth)| depth == at)
            .map(|(binding, _)| binding)
    }

    fn enter_scope(&mut self, scope: NodeRef<'t>, resume: Option<BlockId>) {
        let r = self.r;
        let label = scope
            .tag(r.scoped)
            .map(|v| match v {
                Val::Str(s) => s,
                _ => Sym::EMPTY,
            })
            .unwrap_or_else(|| scope.sym());
        self.frames.push(Frame::Scope {
            wildcards: self.wildcards.len(),
            resume,
        });
        if scope.has_tag(r.members_only) {
            self.member_scopes.push(self.scopes.len());
        }
        self.scopes.push((label, Vec::new()));
        if scope.has_tag(r.hoisted) {
            self.predeclare(scope);
        }
        if label.is_empty()
            || self
                .root
                .tree
                .subtree_mask
                .get(scope.id as usize)
                .is_some_and(|&m| m & kind_bit(r.declaration) == 0)
        {
            return;
        }
        let boundary = move |n: NodeRef<'_>| {
            n.is(r.def) || n.is(r.lambda) || (n.is(r.scope) && n.sym() == label)
        };
        let mut decls: Vec<_> = scope
            .preorder(|n| !boundary(n))
            .into_iter()
            .skip(1)
            .filter(|n| n.child_sym(r.declaration) == Some(label))
            .collect();
        decls.sort_by_key(|n| !n.has(r.alias));
        for decl in decls {
            let name = decl.child_sym(r.defname).unwrap_or_else(|| decl.sym());
            let key = self.key(Key::Declaration(decl.id, name));
            let unbound = self.key(Key::Name(name));
            let depth = self.scopes.len() - 1;
            if self.visible.get(&name).is_some_and(|&(_, at)| at == depth) {
                continue;
            }
            if let Some(owner) = decl.child_sym(r.alias) {
                let at = self.scopes[..depth]
                    .iter()
                    .rposition(|(l, _)| *l == owner)
                    .unwrap_or(0);
                let bound = self.bound_at(name, at).unwrap_or(unbound);
                self.bind_name(name, bound);
                continue;
            }
            self.bind_name(name, key);
            self.write_def(key, self.cur, Value::Opaque(decl.id));
        }
    }

    fn predeclare(&mut self, scope: NodeRef<'t>) {
        let r = self.r;
        for def in scope
            .children()
            .filter(|d| d.is(r.def) && !d.has(r.declaration))
        {
            self.declare_def(def);
        }
    }

    fn declare_def(&mut self, def: NodeRef<'t>) {
        let r = self.r;
        let Some(name) = def.child_sym(r.defname) else {
            return;
        };
        for sym in std::iter::once(name).chain(def.children_of(r.alias).map(|a| a.sym())) {
            let merged = sym == name && def.has(r.impl_block) && !self.lookup(name).is_empty();
            if !merged {
                self.define(def, sym, Value::Of(def.id));
            }
        }
    }

    fn bind_import(&mut self, import: NodeRef<'t>, shadows: bool) {
        let r = self.r;
        if !self.bound.insert(import.id) {
            return;
        }
        let module = self.inline_module(import);
        for name in import.children_of(r.name) {
            let local = name
                .child_sym(r.alias)
                .or_else(|| name.child_sym(r.ssa_hint))
                .unwrap_or_else(|| name.sym());
            if import.is(r.import_type) || name.has_tag(r.type_only) {
                let binding = self.declare(name, local);
                self.write_def(binding, self.cur, Value::Opaque(name.id));
                continue;
            }
            if module.is_some_and(|m| self.bind_from_def(m, name, local)) {
                continue;
            }
            if !shadows && !self.lookup(local).is_empty() {
                continue;
            }
            if local == r.star {
                self.wildcards.push(name.id);
                self.wildcard_dirty = true;
            }
            let value = self.joined_import(local, Value::Of(name.id));
            self.define(name, local, value);
            let binding = self.binding(local);
            for alias in [r.alias, r.ssa_hint]
                .into_iter()
                .filter_map(|k| name.child_sym(k))
            {
                self.bind_name(alias, binding);
            }
        }
    }

    fn joined_import(&mut self, local: Sym, value: Value) -> Value {
        let r = self.r;
        let depth = self.scopes.len() - 1;
        let Some(&(binding, at)) = self.visible.get(&local) else {
            return value;
        };
        let prior = self.lookup(local);
        let joins = |n: NodeRef<'t>| n.is(r.name) || (n.is(r.def) && n.has(r.impl_block));
        if at != depth || prior.is_empty() || !prior.iter().all(|&n| joins(self.root.at(n))) {
            return value;
        }
        let prev = self.read_def(binding, self.cur);
        Value::Phi(self.graph.new_phi(&[prev, value]))
    }

    fn inline_module(&mut self, import: NodeRef<'t>) -> Option<NodeRef<'t>> {
        let r = self.r;
        let path = import
            .child_sym(r.source_path)
            .map(|sym| self.session.resolve(sym));
        let mut segs = path
            .as_deref()
            .unwrap_or("")
            .split('/')
            .filter(|s| !s.is_empty());
        let Some(first) = segs.next() else {
            return Some(self.root);
        };
        let mut module = self
            .lookup(Sym::from_str(first))
            .into_iter()
            .map(|n| self.root.at(n))
            .find(|n| n.is(r.def))?;
        for seg in segs {
            let sym = Sym::from_str(seg);
            module = module
                .children_of(r.def)
                .find(|d| d.child_sym(r.defname) == Some(sym))?;
        }
        Some(module)
    }

    fn bind_from_def(&mut self, module: NodeRef<'t>, name: NodeRef<'t>, local: Sym) -> bool {
        let r = self.r;
        let targets: Vec<(Sym, u32)> = if name.sym() == r.star {
            module
                .children_of(r.def)
                .filter_map(|d| Some((d.child_sym(r.defname)?, d.id)))
                .collect()
        } else {
            module
                .children_of(r.def)
                .find(|d| d.child_sym(r.defname) == Some(name.sym()))
                .map(|d| (local, d.id))
                .into_iter()
                .collect()
        };
        for &(bind_as, def) in &targets {
            self.define(name, bind_as, Value::Of(def));
        }
        !targets.is_empty()
    }

    fn lookup(&mut self, name: Sym) -> SmallVec<[u32; 4]> {
        let binding = self.binding(name);
        let read = [
            self.read_def(binding, self.cur),
            self.read_def(binding, BlockId(0)),
        ];
        let found = read
            .into_iter()
            .map(|v| self.graph.leaves(v, &|_| false))
            .find(|l| !l.is_empty())
            .unwrap_or_default();
        found
            .into_iter()
            .filter_map(|v| match v {
                Value::Of(n) => Some(n),
                _ => None,
            })
            .collect()
    }

    fn read(&mut self, node: NodeRef<'t>) -> Read {
        let r = self.r;
        if node.has(r.qualifier) {
            return self.lookup_static(node.sym()).into_iter().collect();
        }
        let callee = node.parent().filter(|p| node.is(r.ivar) && p.is(r.callee));
        if let Some((root, field)) = self.member_binding(callee.unwrap_or(node))
            && let Some(&slot) = self.fields.get(&root).and_then(|f| f.get(&field))
        {
            let val = match self.read_def(slot, self.cur) {
                Value::Undefined => Value::Opaque(node.id),
                v => v,
            };
            return smallvec![val];
        }
        if node.is(r.member) || callee.is_some() {
            return Read::new();
        }
        let sym = node.sym();
        let hit = if self.in_annotation {
            self.visible.get(&sym).copied()
        } else {
            self.visible_binding(sym)
        };
        let binding = match hit {
            Some((b, _)) => b,
            None => {
                self.unbound.insert(node.id);
                self.key(Key::Name(sym))
            }
        };
        smallvec![
            self.read_def(binding, self.cur),
            self.read_def(binding, BlockId(0))
        ]
    }

    fn member_of(&self, node: NodeRef<'t>) -> Option<NodeRef<'t>> {
        let r = self.r;
        node.is(r.member)
            .then_some(node)
            .or_else(|| node.child(r.member))
            .or_else(|| node.child(r.ivar))
    }

    fn member_binding(&mut self, node: NodeRef<'t>) -> Option<(u32, Sym)> {
        let member = self.member_of(node)?;
        let object = member
            .child(self.r.object)
            .filter(|o| !o.has(self.r.qualifier))?;
        let root = self.object_binding(object);
        (root != 0 && !self.statics.contains_key(&root)).then_some((root, member.sym()))
    }

    fn object_binding(&mut self, object: NodeRef<'t>) -> u32 {
        let mut path = SmallVec::<[(u32, Sym); 4]>::new();
        let mut at = object;
        let mut root = loop {
            if !at.sym().is_empty() {
                break self.binding(at.sym());
            }
            if let Some(&known) = self.chains.get(&at.id) {
                break known;
            }
            let Some((inner, below)) = self.member_of(at).and_then(|m| {
                Some((
                    m,
                    m.child(self.r.object)
                        .filter(|o| !o.has(self.r.qualifier))?,
                ))
            }) else {
                break 0;
            };
            path.push((at.id, inner.sym()));
            at = below;
        };
        while let Some((node_id, field)) = path.pop() {
            root = if root == 0 || self.statics.contains_key(&root) {
                0
            } else {
                self.fields
                    .get(&root)
                    .and_then(|f| f.get(&field))
                    .copied()
                    .unwrap_or(0)
            };
            self.chains.insert(node_id, root);
        }
        root
    }

    fn target(&mut self, node: NodeRef<'t>) -> Option<u32> {
        let r = self.r;
        let field = self.member_binding(node).map(|(root, field)| {
            let key = self.key(Key::Field(root, field));
            *self
                .fields
                .entry(root)
                .or_default()
                .entry(field)
                .or_insert(key)
        });
        let declares = node.has(r.declaration) && node.child_sym(r.declaration).is_none();
        let lhs = match (declares || node.has(r.qualifier), field) {
            (true, _) => self.key(Key::Declaration(node.id, node.sym())),
            (false, Some(f)) => f,
            (false, None) => self.binding(node.sym()),
        };
        (lhs != 0 && !(node.has(r.ivar) && field.is_none())).then_some(lhs)
    }

    fn bind(&mut self, target: NodeRef<'t>, values: &[Value], from: Option<NodeRef<'t>>) {
        let r = self.r;
        let Some(lhs) = self.target(target) else {
            return;
        };
        if !values.is_empty()
            && self.cur == BlockId(0)
            && self.graph.defs.contains_key(&(lhs, self.cur))
        {
            self.cur = self.graph.block([self.cur], true);
        }
        match values {
            [] => {}
            [value] => self.write_def(lhs, self.cur, *value),
            _ => {
                let phi = Value::Phi(self.graph.new_phi(values));
                self.write_def(lhs, self.cur, phi);
            }
        }
        if target.has(r.qualifier)
            && let [value] = values
        {
            self.statics.insert(lhs, *value);
        }
        if let Some(from) = from {
            self.bind_fields(lhs, from);
        }
        let declares = target.has(r.declaration) && target.child_sym(r.declaration).is_none();
        if declares || target.has(r.qualifier) {
            self.bind_name(target.sym(), lhs);
        }
    }

    fn bind_fields(&mut self, lhs: u32, from: NodeRef<'t>) {
        let r = self.r;
        let sources: Fields = if from.is(r.obj) || from.is(r.args) {
            from.children_of(r.config_field)
                .map(|f| {
                    let src = f.child_sym(r.binding).or_else(|| f.child_sym(r.rhs));
                    (f.sym(), self.binding(src.unwrap_or(Sym::EMPTY)))
                })
                .collect()
        } else {
            let source = match self
                .member_binding(from)
                .and_then(|(rt, fl)| self.fields.get(&rt)?.get(&fl).copied())
            {
                Some(slot) => slot,
                None if from.children().next().is_none() => self.binding(from.sym()),
                None => 0,
            };
            if source != lhs
                && self.reaches_field(source, lhs)
                && let Some(shared) = self.fields.get(&source).cloned()
            {
                self.fields.insert(lhs, shared);
                return;
            }
            self.fields.get(&source).cloned().unwrap_or_default()
        };

        let mut copies: SmallVec<[(u32, Fields); 4]> = smallvec![(lhs, sources)];
        let mut field_updates = SmallVec::<[(u32, Fields); 4]>::new();
        let mut value_updates = SmallVec::<[(u32, Value); 8]>::new();
        let mut copied = FxHashMap::default();
        let mut reset = FxHashSet::default();
        let mut aliases = SmallVec::<[(u32, u32); 4]>::new();

        while let Some((target, sources)) = copies.pop() {
            if sources.is_empty() && !self.fields.contains_key(&target) {
                continue;
            }
            let mut fields = self.fields.get(&target).cloned().unwrap_or_default();
            for &field in sources.keys() {
                if let Entry::Vacant(slot) = fields.entry(field) {
                    slot.insert(self.key(Key::Field(target, field)));
                }
            }
            for (&field, &slot) in &fields {
                let source = sources.get(&field).copied().unwrap_or(0);
                if slot == source {
                    continue;
                }
                let val = match self.read_def(source, self.cur) {
                    Value::Undefined => Value::Opaque(from.id),
                    v => v,
                };
                value_updates.push((slot, val));
                if source == 0 {
                    if self.fields.contains_key(&slot) && reset.insert(slot) {
                        copies.push((slot, Fields::default()));
                    }
                } else if self.fields.contains_key(&source) || self.fields.contains_key(&slot) {
                    match copied.entry(source) {
                        Entry::Occupied(first) => aliases.push((slot, *first.get())),
                        Entry::Vacant(entry) => {
                            entry.insert(slot);
                            copies.push((
                                slot,
                                self.fields.get(&source).cloned().unwrap_or_default(),
                            ));
                        }
                    }
                }
            }
            field_updates.push((target, fields));
        }

        self.fields.extend(field_updates);
        for (target, first) in aliases {
            if target != first
                && let Some(shared) = self.fields.get(&first).cloned()
            {
                self.fields.insert(target, shared);
            }
        }
        for (target, value) in value_updates {
            self.write_def(target, self.cur, value);
        }
    }

    fn reaches_field(&self, from: u32, to: u32) -> bool {
        let (mut seen, mut stack) = (FxHashSet::default(), vec![from]);
        while let Some(binding) = stack.pop() {
            if binding == to {
                return true;
            }
            if seen.insert(binding) {
                stack.extend(
                    self.fields
                        .get(&binding)
                        .into_iter()
                        .flat_map(|f| f.values()),
                );
            }
        }
        false
    }

    fn source(&mut self, rhs: NodeRef<'t>) -> NodeRef<'t> {
        let r = self.r;
        let tail = self.tail(rhs);
        if tail.is(r.obj) {
            return tail;
        }
        if let Some(obj) = tail.child(r.obj) {
            return obj;
        }
        match (tail.child(r.callee), tail.child(r.args)) {
            (Some(callee), Some(args)) if self.names_class(callee) => args,
            _ => tail,
        }
    }

    fn tail(&self, mut node: NodeRef<'t>) -> NodeRef<'t> {
        let r = self.r;
        while ![
            r.call,
            r.member,
            r.ivar,
            r.obj,
            r.arr,
            r.lambda,
            r.ssa_branch,
            r.ssa_return,
        ]
        .contains(&node.kind())
        {
            let next = node
                .children()
                .filter(|c| c.data().flags & NAMED_FLAG != 0 && !c.is(r.side_effect))
                .last()
                .filter(|c| !(node.has_tag(r.labelled) && c.has_tag(r.lifted)));
            match next {
                Some(child) => node = child,
                None => break,
            }
        }
        node
    }

    fn ends_flow(&self, arm: NodeRef<'t>) -> bool {
        let tail = self.tail(arm);
        tail.is(self.r.ssa_return) || (tail.is(self.r.ssa_branch) && !tail.has(self.r.ssa_arm))
    }

    fn names_class(&mut self, callee: NodeRef<'t>) -> bool {
        let r = self.r;
        if callee.sym().is_empty() || callee.has(r.member) || callee.has(r.ivar) {
            return false;
        }
        let binding = self.binding(callee.sym());
        let value = self.read_def(binding, self.cur);
        let class_like = r.class_like();
        self.graph
            .leaves(value, &|_| false)
            .into_iter()
            .any(|v| match v {
                Value::Of(n) => {
                    let def = self.root.at(n);
                    def.is(r.def) && def.children().any(|c| class_like.contains(&c.kind()))
                }
                _ => false,
            })
    }
}
