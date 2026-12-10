use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::val::{LABELLED, Loc, NAMED, TRUE, Val, intern, kind_bit, preorder, resolve};

pub const NONE: u32 = u32::MAX;
pub const NAMED_FLAG: u32 = 1;
pub const MOUNTED_FLAG: u32 = 1 << 30;
pub const SYNTH: u32 = 1 << 31;
const TAG_BITS: u32 = !(NAMED_FLAG | MOUNTED_FLAG | SYNTH);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeSpec {
    pub kind: u32,
    pub field: u32,
    pub sym: u32,
    pub start: u32,
    pub end: u32,
    pub flags: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct NodeData {
    pub spec: NodeSpec,
    pub parent: u32,
    pub first: u32,
    pub next: u32,
    pub prev: u32,
}

/// Data Structure 1: Per-item attributed tree.
/// Mutable locally during a `Rewrite` phase; compacted & frozen (preorder + `owner` + `subtree_mask`)
/// before entering any `Fixpoint` phase.
#[derive(Clone, Debug, Default)]
pub struct Tree {
    pub name: String,
    pub grammar: String,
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
    pub fn new(capacity: usize, root: NodeSpec, name: &str) -> Self {
        let mut t = Tree {
            name: name.to_owned(),
            nodes: Vec::with_capacity(capacity),
            ..Default::default()
        };
        t.add(NONE, root);
        t
    }

    #[inline]
    pub fn invalidate_index(&mut self) {
        self.subtree_mask.clear();
        self.owner.clear();
    }

    pub fn add(&mut self, parent: u32, spec: NodeSpec) -> u32 {
        self.invalidate_index();
        self.kind_mask |= kind_bit(spec.kind);
        let id = self.free.pop().unwrap_or(self.nodes.len() as u32);
        if let Some(w) = self.born.get_mut(id as usize / 64) {
            *w |= 1 << (id % 64);
        }
        let n = NodeData {
            spec,
            parent: NONE,
            first: NONE,
            next: NONE,
            prev: id,
        };
        match self.nodes.get_mut(id as usize) {
            Some(slot) => *slot = n,
            None => self.nodes.push(n),
        }
        self.splice(id, parent, NONE);
        id
    }

    #[inline]
    pub fn mounted(&self, n: u32) -> bool {
        self.nodes[n as usize].spec.flags & MOUNTED_FLAG != 0
    }

    pub fn kids(&self, n: u32) -> impl Iterator<Item = u32> + '_ {
        let first = Some(self.nodes[n as usize].first).filter(|&k| k != NONE);
        std::iter::successors(first, |&k| {
            Some(self.nodes[k as usize].next).filter(|&k| k != NONE)
        })
    }

    fn bit(&self, k: u32) -> u32 {
        self.bits.iter().position(|&b| b == k).map_or(0, |i| 2 << i)
    }

    pub fn set_tag(&mut self, n: u32, k: u32, v: Val) {
        let b = self.bit(k);
        if v == TRUE && b != 0 && (b & (MOUNTED_FLAG | SYNTH)) == 0 {
            self.nodes[n as usize].spec.flags |= b;
            return;
        }
        let tags = self.tags.entry(n).or_default();
        match tags.iter_mut().find(|t| t.0 == k) {
            Some(t) => t.1 = v,
            None => tags.push((k, v)),
        }
    }

    pub fn move_tags(&mut self, from: u32, to: u32, keep: bool) {
        let flags = self.nodes[from as usize].spec.flags & TAG_BITS;
        self.nodes[from as usize].spec.flags &= !TAG_BITS;
        self.nodes[to as usize].spec.flags |= flags;
        let held = self.tags.get(&to).cloned().unwrap_or_default();
        for (k, v) in self.tags.remove(&from).unwrap_or_default() {
            if !keep || held.iter().all(|t| t.0 != k) {
                self.set_tag(to, k, v);
            }
        }
    }

    pub fn replace(&mut self, old: u32, new: &[u32]) {
        self.invalidate_index();
        let (p, field) = (
            self.nodes[old as usize].parent,
            self.nodes[old as usize].spec.field,
        );
        for &n in new {
            self.nodes[n as usize].spec.field = field;
            self.splice(n, p, if p == NONE { NONE } else { old });
        }
        if let ([one], NONE) = (new, p) {
            self.root = *one;
            self.move_tags(old, *one, true);
        }
        self.splice(old, NONE, NONE);
        for d in self.order(old) {
            self.tags.remove(&d);
            self.free.push(d);
        }
    }

    pub fn splice(&mut self, n: u32, parent: u32, before: u32) {
        self.invalidate_index();
        let NodeData {
            parent: p,
            next,
            prev,
            ..
        } = self.nodes[n as usize];
        if p != NONE {
            if self.nodes[p as usize].first == n {
                self.nodes[p as usize].first = next;
            } else {
                self.nodes[prev as usize].next = next;
            }
            let after = if next == NONE {
                self.nodes[p as usize].first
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
        let prev = if at == NONE {
            n
        } else {
            self.nodes[at as usize].prev
        };
        self.nodes[n as usize] = NodeData {
            parent,
            next: before,
            prev,
            ..self.nodes[n as usize]
        };
        if at == NONE {
            if parent != NONE {
                self.nodes[parent as usize].first = n;
            }
            return;
        }
        self.nodes[at as usize].prev = n;
        if first == before {
            self.nodes[parent as usize].first = n;
        } else {
            self.nodes[prev as usize].next = n;
        }
    }

    fn kid(&self, n: u32, down: bool) -> Option<u32> {
        let mut kids = self.kids(n).filter(|&k| !self.mounted(k));
        if down { kids.next() } else { kids.last() }
    }

    pub fn begin(&self, mut n: u32, down: bool) -> u32 {
        while !down && let Some(k) = self.kid(n, false) {
            n = k;
        }
        n
    }

    pub fn step(&self, mut n: u32, start: u32, down: bool) -> u32 {
        if down && let Some(k) = self.kid(n, true) {
            return k;
        }
        while n != start && self.nodes[n as usize].parent != NONE {
            let (p, mut s) = (self.nodes[n as usize].parent, n);
            loop {
                s = match self.nodes[s as usize] {
                    NodeData { next, .. } if down => next,
                    _ if s == self.nodes[p as usize].first => NONE,
                    NodeData { prev, .. } => prev,
                };
                if s == NONE || !self.mounted(s) {
                    break;
                }
            }
            match (s, down) {
                (NONE, true) => n = p,
                (NONE, false) => return p,
                (s, true) => return s,
                (s, false) => return self.begin(s, false),
            }
        }
        NONE
    }

    pub fn order(&self, start: u32) -> Vec<u32> {
        std::iter::successors(Some(start), |&n| {
            Some(self.step(n, start, true)).filter(|&n| n != NONE)
        })
        .filter(|&n| n != start || !self.mounted(n))
        .collect()
    }

    pub fn copy(&mut self, src: Option<&Tree>, n: u32, parent: u32, shift: u32) -> u32 {
        let parts: Vec<_> = {
            let s = src.unwrap_or(self);
            s.order(n)
                .into_iter()
                .map(|x| (x, s.nodes[x as usize], s.tags.get(&x).cloned()))
                .collect()
        };
        let mut map = FxHashMap::default();
        for (x, mut nd, tags) in parts {
            (nd.spec.start, nd.spec.end) = (nd.spec.start + shift, nd.spec.end + shift);
            let c = self.add(map.get(&nd.parent).copied().unwrap_or(parent), nd.spec);
            if let Some(t) = tags {
                self.tags.insert(c, t);
            }
            map.insert(x, c);
        }
        map[&n]
    }

    pub fn graft(&mut self, seat: u32, kind: u32, sub: &Tree, scope: u32) {
        let at = self.nodes[seat as usize].spec;
        let m = self.add(
            seat,
            NodeSpec {
                kind,
                field: 0,
                sym: 0,
                flags: (at.flags & NAMED_FLAG) | SYNTH | MOUNTED_FLAG,
                ..at
            },
        );
        self.set_tag(m, intern("mount_root"), TRUE);
        let r = self.copy(Some(sub), sub.root, m, at.start);
        self.set_tag(r, intern("root"), TRUE);
        self.mounts.push((m, scope));
    }

    /// Precomputes O(1) `owner` (enclosing boundary kind) and `subtree_mask` (bloom filter).
    pub fn freeze(&mut self, scope_kinds: &[u32]) {
        if !self.subtree_mask.is_empty() || self.nodes.is_empty() {
            return;
        }
        let len = self.nodes.len();
        let mut owner = vec![self.root; len];
        let mut mask = vec![0u64; len];
        let mut order = Vec::with_capacity(len);
        let mut stack = vec![(self.root, self.root)];
        while let Some((n, cur_owner)) = stack.pop() {
            let kind = self.nodes[n as usize].spec.kind;
            let next_owner = if scope_kinds.contains(&kind) {
                n
            } else {
                cur_owner
            };
            owner[n as usize] = next_owner;
            mask[n as usize] = kind_bit(kind);
            order.push(n);
            for k in self.kids(n) {
                stack.push((k, next_owner));
            }
        }
        for &n in order.iter().rev() {
            let p = self.nodes[n as usize].parent;
            if p != NONE {
                mask[p as usize] |= mask[n as usize];
            }
        }
        self.kind_mask = mask[self.root as usize];
        self.subtree_mask = mask;
        self.owner = owner;
    }

    /// Packs live nodes into contiguous preorder and freezes indices (safe before edges exist).
    pub fn compact(&mut self, ti: u32, scope_kinds: &[u32]) {
        if self.nodes.is_empty() || self.free.is_empty() {
            self.freeze(scope_kinds);
            return;
        }
        let live = preorder(self.root, |n, s| s.extend(self.kids(n)));
        let mut remap = vec![NONE; self.nodes.len()];
        for (new_id, &old_id) in live.iter().enumerate() {
            remap[old_id as usize] = new_id as u32;
        }
        let map = |id: u32| if id == NONE { NONE } else { remap[id as usize] };
        let new_nodes: Vec<NodeData> = live
            .iter()
            .map(|&old| {
                let n = self.nodes[old as usize];
                NodeData {
                    spec: n.spec,
                    parent: map(n.parent),
                    first: map(n.first),
                    next: map(n.next),
                    prev: map(n.prev),
                }
            })
            .collect();
        let mut new_tags = FxHashMap::default();
        for (old, list) in self.tags.drain() {
            let nid = remap[old as usize];
            if nid != NONE {
                let list = list
                    .into_iter()
                    .map(|(k, v)| match v {
                        Val::Node(l) if l.tree == 0 || l.tree == ti => {
                            (k, Val::Node(Loc::new(ti, map(l.node))))
                        }
                        Val::Type(l) if l.tree == 0 || l.tree == ti => {
                            (k, Val::Type(Loc::new(ti, map(l.node))))
                        }
                        other => (k, other),
                    })
                    .collect();
                new_tags.insert(nid, list);
            }
        }
        for m in &mut self.mounts {
            if m.0 != NONE {
                m.0 = map(m.0);
            }
        }
        self.root = map(self.root);
        self.nodes = new_nodes;
        self.tags = new_tags;
        self.free.clear();
        self.born.clear();
        self.invalidate_index();
        self.freeze(scope_kinds);
    }

    pub fn text(&self, id: u32) -> &str {
        let s = &self.nodes[id as usize].spec;
        if s.sym != 0 || s.flags & SYNTH != 0 {
            return resolve(s.sym);
        }
        let bytes = self.source.get(s.start as usize..s.end as usize);
        std::str::from_utf8(bytes.unwrap_or_default()).unwrap_or("")
    }

    pub fn tag(&self, id: u32, k: u32) -> Option<Val> {
        let spec = &self.nodes[id as usize].spec;
        match k {
            NAMED => (spec.flags & NAMED_FLAG != 0).then_some(TRUE),
            LABELLED => (spec.flags & SYNTH != 0 && spec.sym != 0).then_some(TRUE),
            _ if {
                let b = self.bit(k);
                b != 0 && (b & (MOUNTED_FLAG | SYNTH)) == 0 && (spec.flags & b != 0)
            } =>
            {
                Some(TRUE)
            }
            _ => self.tags.get(&id)?.iter().find(|t| t.0 == k).map(|t| t.1),
        }
    }

    pub fn position(&self, at: u32, end: bool) -> [i64; 2] {
        let at = match self.source.get(..at as usize).unwrap_or_default() {
            _ if !(end && self.trim) => at,
            [.., b'\r', b'\n'] => at - 2,
            [.., b'\n' | b'\r'] => at - 1,
            _ => at,
        };
        let row = self.lines.partition_point(|&l| l <= at);
        let start = row.checked_sub(1).map_or(0, |r| self.lines[r]);
        [row as i64 + 1, (at - start) as i64 + 1]
    }
}
