use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

pub use crate::base::arena::NONE;
use crate::base::arena::{cap_bytes, map_spill_bytes};
use crate::base::symbols::{LABELLED, MOUNT_ROOT, NAMED, ROOT, SymbolTable};
use crate::base::val::{Loc, TRUE, Val, kind_bit, preorder};

pub const NAMED_FLAG: u32 = 1;
pub const MOUNTED_FLAG: u32 = 1 << 30;
pub const SYNTH: u32 = 1 << 31;
const TAG_BITS: u32 = !(NAMED_FLAG | MOUNTED_FLAG | SYNTH);

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct NodeSpec {
    pub kind: u32,
    pub field: u32,
    pub sym: u32,
    pub start: u32,
    pub end: u32,
    pub flags: u32,
}

#[derive(Clone, Copy, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct NodeData {
    pub spec: NodeSpec,
    pub parent: u32,
    pub first: u32,
    pub next: u32,
    pub prev: u32,
}

#[derive(Clone, Debug, Default)]
pub struct Tree {
    pub name: String,
    pub source: Arc<[u8]>,
    pub lines: Vec<u32>,
    pub trim: bool,
    pub root: u32,
    pub nodes: Vec<NodeData>,
    pub tags: FxHashMap<u32, SmallVec<[(u32, Val); 1]>>,
    pub mounts: Vec<(u32, u32)>,
    pub free: Vec<u32>,
    pub born: Vec<u64>,
    pub bits: Arc<[u32]>,
    pub kind_mask: u64,
    pub subtree_mask: Vec<u64>,
    pub owner: Vec<u32>,
}

impl Tree {
    pub fn new(cap: usize, root: NodeSpec, name: &str) -> Self {
        let mut tree = Self {
            name: name.to_owned(),
            nodes: Vec::with_capacity(cap),
            ..Default::default()
        };
        tree.add(NONE, root);
        tree
    }

    pub fn invalidate_cache(&mut self) {
        self.subtree_mask.clear();
        self.owner.clear();
    }

    pub fn mounted(&self, node: u32) -> bool {
        self.nodes[node as usize].spec.flags & MOUNTED_FLAG != 0
    }

    fn bit(&self, tag_sym: u32) -> u32 {
        self.bits
            .iter()
            .position(|&bit_sym| bit_sym == tag_sym)
            .map_or(0, |pos| 2 << pos)
    }

    pub fn add(&mut self, parent: u32, spec: NodeSpec) -> u32 {
        self.invalidate_cache();
        self.kind_mask |= kind_bit(spec.kind);
        let id = self.free.pop().unwrap_or(self.nodes.len() as u32);
        if let Some(word) = self.born.get_mut(id as usize / 64) {
            *word |= 1 << (id % 64);
        }
        let data = NodeData {
            spec,
            parent: NONE,
            first: NONE,
            next: NONE,
            prev: id,
        };
        match self.nodes.get_mut(id as usize) {
            Some(slot) => *slot = data,
            None => self.nodes.push(data),
        }
        self.splice(id, parent, NONE);
        id
    }

    pub fn kids(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        let ok = |kid: u32| (kid != NONE).then_some(kid);
        std::iter::successors(ok(self.nodes[node as usize].first), move |&kid| {
            ok(self.nodes[kid as usize].next)
        })
    }

    pub fn ancestors(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        let ok = |cur: u32| (cur != NONE).then_some(cur);
        std::iter::successors(ok(node), move |&cur| ok(self.nodes[cur as usize].parent))
    }

    pub fn set_tag(&mut self, node: u32, key: u32, val: Val) {
        let bit = self.bit(key);
        if val == TRUE && bit != 0 && (bit & (MOUNTED_FLAG | SYNTH)) == 0 {
            self.nodes[node as usize].spec.flags |= bit;
            return;
        }
        let tags = self.tags.entry(node).or_default();
        match tags.iter_mut().find(|entry| entry.0 == key) {
            Some(entry) => entry.1 = val,
            None => tags.push((key, val)),
        }
    }

    pub fn replace(&mut self, old: u32, new: &[u32]) {
        self.invalidate_cache();
        let parent = self.nodes[old as usize].parent;
        let field = self.nodes[old as usize].spec.field;
        for &node in new {
            self.nodes[node as usize].spec.field = field;
            self.splice(node, parent, if parent == NONE { NONE } else { old });
        }
        if let ([one], NONE) = (new, parent) {
            self.root = *one;
            self.nodes[*one as usize].spec.flags |= self.nodes[old as usize].spec.flags & TAG_BITS;
            for (key, val) in self.tags.remove(&old).into_iter().flatten() {
                if self.tag(*one, key).is_none() {
                    self.set_tag(*one, key, val);
                }
            }
        }
        self.splice(old, NONE, NONE);
        for dead in self.order(old) {
            self.tags.remove(&dead);
            self.free.push(dead);
        }
    }

    pub fn splice(&mut self, node: u32, parent: u32, before: u32) {
        self.invalidate_cache();
        let NodeData {
            parent: old_parent,
            next,
            prev,
            ..
        } = self.nodes[node as usize];
        if old_parent != NONE {
            if self.nodes[old_parent as usize].first == node {
                self.nodes[old_parent as usize].first = next;
            } else {
                self.nodes[prev as usize].next = next;
            }
            let after = if next == NONE {
                self.nodes[old_parent as usize].first
            } else {
                next
            };
            if after != NONE {
                self.nodes[after as usize].prev = prev;
            }
        }
        let first = if parent == NONE {
            NONE
        } else {
            self.nodes[parent as usize].first
        };
        let at = if before == NONE { first } else { before };
        let new_prev = if at == NONE {
            node
        } else {
            self.nodes[at as usize].prev
        };
        self.nodes[node as usize] = NodeData {
            parent,
            next: before,
            prev: new_prev,
            ..self.nodes[node as usize]
        };
        if at == NONE {
            if parent != NONE {
                self.nodes[parent as usize].first = node;
            }
            return;
        }
        self.nodes[at as usize].prev = node;
        if first == before {
            self.nodes[parent as usize].first = node;
        } else {
            self.nodes[new_prev as usize].next = node;
        }
    }

    fn kid(&self, node: u32, down: bool) -> Option<u32> {
        let mut kids = self.kids(node).filter(|&kid| !self.mounted(kid));
        if down { kids.next() } else { kids.last() }
    }

    pub fn begin(&self, mut node: u32, down: bool) -> u32 {
        while !down && let Some(kid) = self.kid(node, false) {
            node = kid;
        }
        node
    }

    pub fn step(&self, mut node: u32, start: u32, down: bool) -> u32 {
        if down && let Some(kid) = self.kid(node, true) {
            return kid;
        }
        while node != start && self.nodes[node as usize].parent != NONE {
            let parent = self.nodes[node as usize].parent;
            let mut sibling = node;
            loop {
                sibling = match self.nodes[sibling as usize] {
                    NodeData { next, .. } if down => next,
                    _ if sibling == self.nodes[parent as usize].first => NONE,
                    NodeData { prev, .. } => prev,
                };
                if sibling == NONE || !self.mounted(sibling) {
                    break;
                }
            }
            match (sibling, down) {
                (NONE, true) => node = parent,
                (NONE, false) => return parent,
                (sib, true) => return sib,
                (sib, false) => return self.begin(sib, false),
            }
        }
        NONE
    }

    pub fn order(&self, start: u32) -> Vec<u32> {
        std::iter::successors(Some(start), |&node| {
            let next = self.step(node, start, true);
            (next != NONE).then_some(next)
        })
        .filter(|&node| node != start || !self.mounted(node))
        .collect()
    }

    pub fn copy(&mut self, src: Option<&Tree>, node: u32, parent: u32, shift: u32) -> u32 {
        let source = src.unwrap_or(self);
        let parts: Vec<_> = source
            .order(node)
            .into_iter()
            .map(|id| (id, source.nodes[id as usize], source.tags.get(&id).cloned()))
            .collect();
        let mut remap = FxHashMap::default();
        for (old_id, mut data, tags) in parts {
            data.spec.start += shift;
            data.spec.end += shift;
            let target_parent = remap.get(&data.parent).copied().unwrap_or(parent);
            let copied_id = self.add(target_parent, data.spec);
            if let Some(tag_list) = tags {
                self.tags.insert(copied_id, tag_list);
            }
            remap.insert(old_id, copied_id);
        }
        remap[&node]
    }

    pub fn graft(&mut self, seat: u32, kind: u32, sub: &Tree, scope: u32) {
        let seat_spec = self.nodes[seat as usize].spec;
        let mount_node = self.add(
            seat,
            NodeSpec {
                kind,
                field: 0,
                sym: 0,
                flags: (seat_spec.flags & NAMED_FLAG) | SYNTH | MOUNTED_FLAG,
                ..seat_spec
            },
        );
        self.set_tag(mount_node, MOUNT_ROOT, TRUE);
        let root_copy = self.copy(Some(sub), sub.root, mount_node, seat_spec.start);
        self.set_tag(root_copy, ROOT, TRUE);
        self.mounts.push((mount_node, scope));
    }

    pub fn freeze(&mut self, scope_kinds: &[u32]) {
        self.born = Vec::new();
        if !self.subtree_mask.is_empty() || self.nodes.is_empty() {
            return;
        }
        let len = self.nodes.len();
        let mut owner = vec![self.root; len];
        let mut mask = vec![0u64; len];
        let mut order = Vec::with_capacity(len);
        let mut stack = vec![(self.root, self.root)];
        while let Some((node, current_owner)) = stack.pop() {
            let kind = self.nodes[node as usize].spec.kind;
            let next_owner = if scope_kinds.contains(&kind) {
                node
            } else {
                current_owner
            };
            owner[node as usize] = next_owner;
            mask[node as usize] = kind_bit(kind);
            order.push(node);
            stack.extend(self.kids(node).map(|kid| (kid, next_owner)));
        }
        for &node in order.iter().rev() {
            let parent = self.nodes[node as usize].parent;
            if parent != NONE {
                mask[parent as usize] |= mask[node as usize];
            }
        }
        self.kind_mask = mask[self.root as usize];
        self.subtree_mask = mask;
        self.owner = owner;
    }

    pub fn compact(&mut self, tree_id: u32, scope_kinds: &[u32]) {
        if self.nodes.is_empty() || self.free.is_empty() {
            return self.freeze(scope_kinds);
        }
        let live_nodes = preorder(self.root, |node, stack| stack.extend(self.kids(node)));
        let mut remap = vec![NONE; self.nodes.len()];
        for (new_idx, &old_idx) in live_nodes.iter().enumerate() {
            remap[old_idx as usize] = new_idx as u32;
        }
        let map_id = |id: u32| if id == NONE { NONE } else { remap[id as usize] };
        let has_dangling_tag = self.tags.values().flatten().any(|(_, val)| {
            val.loc()
                .is_some_and(|loc| loc.tree == tree_id && map_id(loc.node) == NONE)
        });
        if has_dangling_tag {
            return self.freeze(scope_kinds);
        }
        self.nodes = live_nodes
            .iter()
            .map(|&old| {
                let data = self.nodes[old as usize];
                NodeData {
                    spec: data.spec,
                    parent: map_id(data.parent),
                    first: map_id(data.first),
                    next: map_id(data.next),
                    prev: map_id(data.prev),
                }
            })
            .collect();
        self.tags = self
            .tags
            .drain()
            .filter_map(|(old, list)| {
                let new_id = remap[old as usize];
                (new_id != NONE).then(|| {
                    let mapped_list = list
                        .into_iter()
                        .map(|(key, val)| {
                            let mapped = val.map_loc(|loc| {
                                if loc.tree == tree_id {
                                    Loc::new(tree_id, map_id(loc.node))
                                } else {
                                    loc
                                }
                            });
                            (key, mapped)
                        })
                        .collect();
                    (new_id, mapped_list)
                })
            })
            .collect();
        for mount in &mut self.mounts {
            mount.0 = map_id(mount.0);
        }
        self.root = map_id(self.root);
        self.free.clear();
        self.born.clear();
        self.invalidate_cache();
        self.freeze(scope_kinds);
    }

    pub fn text<'a>(&'a self, id: u32, symbols: &'a SymbolTable) -> &'a str {
        let spec = &self.nodes[id as usize].spec;
        if spec.sym != 0 || spec.flags & SYNTH != 0 {
            return symbols.resolve(spec.sym);
        }
        let slice = self
            .source
            .get(spec.start as usize..spec.end as usize)
            .unwrap_or_default();
        std::str::from_utf8(slice).unwrap_or("")
    }

    pub fn tag(&self, id: u32, key: u32) -> Option<Val> {
        let spec = &self.nodes[id as usize].spec;
        let bit = self.bit(key);
        match key {
            NAMED => (spec.flags & NAMED_FLAG != 0).then_some(TRUE),
            LABELLED => (spec.flags & SYNTH != 0 && spec.sym != 0).then_some(TRUE),
            _ if bit != 0 && (bit & (MOUNTED_FLAG | SYNTH)) == 0 => {
                (spec.flags & bit != 0).then_some(TRUE)
            }
            _ => self
                .tags
                .get(&id)?
                .iter()
                .find(|entry| entry.0 == key)
                .map(|entry| entry.1),
        }
    }

    pub fn bytes(&self) -> (usize, usize) {
        let nodes = cap_bytes(&self.nodes)
            + cap_bytes(&self.lines)
            + cap_bytes(&self.mounts)
            + cap_bytes(&self.free)
            + cap_bytes(&self.born)
            + cap_bytes(&self.subtree_mask)
            + cap_bytes(&self.owner)
            + self.source.len()
            + self.name.capacity();
        (nodes, map_spill_bytes(&self.tags))
    }

    pub fn position(&self, offset: u32, is_end: bool) -> [i64; 2] {
        let at = match self.source.get(..offset as usize).unwrap_or_default() {
            _ if !(is_end && self.trim) => offset,
            [.., b'\r', b'\n'] => offset - 2,
            [.., b'\n' | b'\r'] => offset - 1,
            _ => offset,
        };
        let row = self.lines.partition_point(|&line_start| line_start <= at);
        let col = at - row.checked_sub(1).map_or(0, |idx| self.lines[idx]);
        [row as i64 + 1, col as i64 + 1]
    }
}

#[derive(Clone, Copy)]
pub struct Node<'a> {
    pub tree: &'a Tree,
    pub symbols: &'a SymbolTable,
    pub id: u32,
    pub ti: u32,
}

impl<'a> Node<'a> {
    fn data(&self) -> &'a NodeData {
        &self.tree.nodes[self.id as usize]
    }

    pub fn loc(&self) -> Loc {
        Loc::new(self.ti, self.id)
    }

    pub fn spec(&self) -> &'a NodeSpec {
        &self.data().spec
    }

    pub fn kind(&self) -> u32 {
        self.data().spec.kind
    }

    pub fn sym(&self) -> u32 {
        self.sym_opt().unwrap_or(0)
    }

    pub fn sym_opt(&self) -> Option<u32> {
        let data = self.data();
        if data.spec.sym != 0 {
            return Some(data.spec.sym);
        }
        if data.spec.flags & SYNTH == 0 && data.first != NONE {
            return None;
        }
        let text = self.text();
        (!text.is_empty()).then(|| self.symbols.intern(text))
    }

    pub fn text(&self) -> &'a str {
        self.tree.text(self.id, self.symbols)
    }

    pub fn at(&self, id: u32) -> Node<'a> {
        Node { id, ..*self }
    }

    pub fn parent(&self) -> Option<Node<'a>> {
        let parent = self.data().parent;
        (parent != NONE).then(|| self.at(parent))
    }

    pub fn tag(&self, key: u32) -> Option<Val> {
        self.tree.tag(self.id, key)
    }

    pub fn child(&self, kind: u32) -> Option<Node<'a>> {
        self.children().find(|kid| kid.kind() == kind)
    }

    pub fn child_sym(&self, kind: u32) -> Option<u32> {
        self.child(kind).and_then(|kid| kid.sym_opt())
    }

    pub fn is(&self, kind: u32) -> bool {
        self.kind() == kind
    }

    pub fn has(&self, kind: u32) -> bool {
        self.child(kind).is_some()
    }

    pub fn has_tag(&self, key: u32) -> bool {
        self.tag(key).is_some()
    }

    pub fn children(self) -> impl Iterator<Item = Node<'a>> + 'a {
        self.tree.kids(self.id).map(move |kid| self.at(kid))
    }

    pub fn children_of(self, kind: u32) -> impl Iterator<Item = Node<'a>> + 'a {
        self.children().filter(move |kid| kid.kind() == kind)
    }

    pub fn preorder(self, open: impl Fn(Node<'a>) -> bool) -> Vec<Node<'a>> {
        preorder(self, |node, stack| {
            if node.id == self.id || open(node) {
                stack.extend(node.children());
            }
        })
    }
}
