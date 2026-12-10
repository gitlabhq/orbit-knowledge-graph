use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

pub use crate::arena::NONE;
use crate::arena::{cap_bytes, map_bytes};
use crate::val::{LABELLED, Loc, NAMED, TRUE, Val, intern, kind_bit, preorder, resolve};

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
    pub fn new(cap: usize, root: NodeSpec, name: &str) -> Self {
        let mut t = Tree {
            name: name.to_owned(),
            nodes: Vec::with_capacity(cap),
            ..Default::default()
        };
        t.add(NONE, root);
        t
    }
    pub fn invalidate_index(&mut self) {
        self.subtree_mask.clear();
        self.owner.clear();
    }
    pub fn mounted(&self, n: u32) -> bool {
        self.nodes[n as usize].spec.flags & MOUNTED_FLAG != 0
    }
    fn bit(&self, k: u32) -> u32 {
        self.bits.iter().position(|&b| b == k).map_or(0, |i| 2 << i)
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
            Some(s) => *s = n,
            None => self.nodes.push(n),
        }
        self.splice(id, parent, NONE);
        id
    }

    pub fn kids(&self, n: u32) -> impl Iterator<Item = u32> + '_ {
        let step = |k: u32| (k != NONE).then_some(k);
        std::iter::successors(step(self.nodes[n as usize].first), move |&k| {
            step(self.nodes[k as usize].next)
        })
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

    pub fn drain_tags(&mut self, id: u32) -> SmallVec<[(u32, Val); 4]> {
        let mut out = SmallVec::new();
        let mut flags = self.nodes[id as usize].spec.flags & TAG_BITS;
        self.nodes[id as usize].spec.flags &= !TAG_BITS;
        while flags != 0 {
            let b = flags.trailing_zeros();
            flags &= flags - 1;
            if let Some(&k) = self.bits.get((b - 1) as usize) {
                out.push((k, TRUE));
            }
        }
        out.extend(self.tags.remove(&id).into_iter().flatten());
        out
    }

    pub fn move_tags(&mut self, from: u32, to: u32, keep: bool) {
        for (k, v) in self.drain_tags(from) {
            if !keep || self.tag(to, k).is_none() {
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
            let next = self.step(n, start, true);
            (next != NONE).then_some(next)
        })
        .filter(|&n| n != start || !self.mounted(n))
        .collect()
    }

    pub fn copy(&mut self, src: Option<&Tree>, n: u32, parent: u32, shift: u32) -> u32 {
        let s = src.unwrap_or(self);
        let parts: Vec<_> = s
            .order(n)
            .into_iter()
            .map(|x| (x, s.nodes[x as usize], s.tags.get(&x).cloned()))
            .collect();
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

    pub fn freeze(&mut self, scope_kinds: &[u32]) {
        self.born = Vec::new();
        if !self.subtree_mask.is_empty() || self.nodes.is_empty() {
            return;
        }
        let len = self.nodes.len();
        let (mut owner, mut mask, mut order, mut stack) = (
            vec![self.root; len],
            vec![0u64; len],
            Vec::with_capacity(len),
            vec![(self.root, self.root)],
        );
        while let Some((n, cur)) = stack.pop() {
            let kind = self.nodes[n as usize].spec.kind;
            let next = if scope_kinds.contains(&kind) { n } else { cur };
            (owner[n as usize], mask[n as usize]) = (next, kind_bit(kind));
            order.push(n);
            stack.extend(self.kids(n).map(|k| (k, next)));
        }
        for &n in order.iter().rev() {
            let p = self.nodes[n as usize].parent;
            if p != NONE {
                mask[p as usize] |= mask[n as usize];
            }
        }
        (self.kind_mask, self.subtree_mask, self.owner) = (mask[self.root as usize], mask, owner);
    }

    pub fn compact(&mut self, ti: u32, scope_kinds: &[u32]) {
        if self.nodes.is_empty() || self.free.is_empty() {
            return self.freeze(scope_kinds);
        }
        let live = preorder(self.root, |n, s| s.extend(self.kids(n)));
        let mut remap = vec![NONE; self.nodes.len()];
        live.iter()
            .enumerate()
            .for_each(|(i, &old)| remap[old as usize] = i as u32);
        let map = |id: u32| if id == NONE { NONE } else { remap[id as usize] };
        if self
            .tags
            .values()
            .flatten()
            .any(|(_, v)| v.loc().is_some_and(|l| l.tree == ti && map(l.node) == NONE))
        {
            return self.freeze(scope_kinds);
        }
        self.nodes = live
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
        self.tags = self
            .tags
            .drain()
            .filter_map(|(old, list)| {
                let nid = remap[old as usize];
                (nid != NONE).then(|| {
                    (
                        nid,
                        list.into_iter()
                            .map(|(k, v)| {
                                (
                                    k,
                                    match v {
                                        Val::Node(l) if l.tree == ti => {
                                            Val::Node(Loc::new(ti, map(l.node)))
                                        }
                                        Val::Type(l) if l.tree == ti => {
                                            Val::Type(Loc::new(ti, map(l.node)))
                                        }
                                        other => other,
                                    },
                                )
                            })
                            .collect(),
                    )
                })
            })
            .collect();
        self.mounts.iter_mut().for_each(|m| m.0 = map(m.0));
        (self.root, self.free, self.born) = (map(self.root), Vec::new(), Vec::new());
        self.invalidate_index();
        self.freeze(scope_kinds);
    }

    pub fn text(&self, id: u32) -> &str {
        let s = &self.nodes[id as usize].spec;
        if s.sym != 0 || s.flags & SYNTH != 0 {
            return resolve(s.sym);
        }
        std::str::from_utf8(
            self.source
                .get(s.start as usize..s.end as usize)
                .unwrap_or_default(),
        )
        .unwrap_or("")
    }

    pub fn tag(&self, id: u32, k: u32) -> Option<Val> {
        let s = &self.nodes[id as usize].spec;
        let b = self.bit(k);
        match k {
            NAMED => (s.flags & NAMED_FLAG != 0).then_some(TRUE),
            LABELLED => (s.flags & SYNTH != 0 && s.sym != 0).then_some(TRUE),
            _ if b != 0 && (b & (MOUNTED_FLAG | SYNTH)) == 0 && (s.flags & b != 0) => Some(TRUE),
            _ => self.tags.get(&id)?.iter().find(|t| t.0 == k).map(|t| t.1),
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
            + self.name.capacity()
            + self.grammar.capacity();
        let tags = map_bytes(&self.tags)
            + self
                .tags
                .values()
                .filter(|v| v.spilled())
                .map(|v| v.capacity() * std::mem::size_of::<(u32, Val)>())
                .sum::<usize>();
        (nodes, tags)
    }

    pub fn position(&self, at: u32, end: bool) -> [i64; 2] {
        let at = match self.source.get(..at as usize).unwrap_or_default() {
            _ if !(end && self.trim) => at,
            [.., b'\r', b'\n'] => at - 2,
            [.., b'\n' | b'\r'] => at - 1,
            _ => at,
        };
        let row = self.lines.partition_point(|&l| l <= at);
        [
            row as i64 + 1,
            (at - row.checked_sub(1).map_or(0, |r| self.lines[r])) as i64 + 1,
        ]
    }
}

#[derive(Clone, Copy)]
pub struct Node<'a> {
    pub tree: &'a Tree,
    pub id: u32,
    pub ti: u32,
}

impl<'a> Node<'a> {
    fn n(&self) -> &'a NodeData {
        &self.tree.nodes[self.id as usize]
    }
    pub fn loc(&self) -> Loc {
        Loc::new(self.ti, self.id)
    }
    pub fn spec(&self) -> &'a NodeSpec {
        &self.n().spec
    }
    pub fn kind(&self) -> u32 {
        self.n().spec.kind
    }
    pub fn sym(&self) -> u32 {
        self.sym_opt().unwrap_or(0)
    }
    pub fn sym_opt(&self) -> Option<u32> {
        let n = self.n();
        if n.spec.sym == 0 && n.spec.flags & SYNTH == 0 && n.first != NONE {
            return None;
        }
        let t = self.text();
        (!t.is_empty()).then(|| intern(t))
    }
    pub fn text(&self) -> &'a str {
        self.tree.text(self.id)
    }
    pub fn at(&self, id: u32) -> Node<'a> {
        Node { id, ..*self }
    }
    pub fn parent(&self) -> Option<Node<'a>> {
        (self.n().parent != NONE).then(|| self.at(self.n().parent))
    }
    pub fn tag(&self, k: u32) -> Option<Val> {
        self.tree.tag(self.id, k)
    }
    pub fn child(&self, kind: u32) -> Option<Node<'a>> {
        self.children().find(|k| k.kind() == kind)
    }
    pub fn child_sym(&self, kind: u32) -> Option<u32> {
        self.child(kind).and_then(|c| c.sym_opt())
    }
    pub fn is(&self, kind: u32) -> bool {
        self.kind() == kind
    }
    pub fn has(&self, kind: u32) -> bool {
        self.child(kind).is_some()
    }
    pub fn has_tag(&self, k: u32) -> bool {
        self.tag(k).is_some()
    }
    pub fn children(self) -> impl Iterator<Item = Node<'a>> + 'a {
        self.tree.kids(self.id).map(move |k| self.at(k))
    }
    pub fn children_of(self, kind: u32) -> impl Iterator<Item = Node<'a>> + 'a {
        self.children().filter(move |c| c.kind() == kind)
    }
    pub fn preorder(self, open: impl Fn(Node<'a>) -> bool) -> Vec<Node<'a>> {
        preorder(self, |n, s| {
            if n.id == self.id || open(n) {
                s.extend(n.children());
            }
        })
    }
}
