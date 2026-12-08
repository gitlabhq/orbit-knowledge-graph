use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

use rustc_hash::FxHashMap;

use crate::base::{LABELLED, Loc, NAMED, TRUE, Val, intern, preorder, resolve};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeKind(pub u16);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeSpec {
    pub kind: u32,
    pub field: u32,
    pub sym: u32,
    pub start: u32,
    pub end: u32,
    pub synth: bool,
    pub named: bool,
    pub flags: u16,
}

static FLAGS: [AtomicU32; 16] = [const { AtomicU32::new(0) }; 16];

fn flag(k: u32, add: bool) -> u16 {
    (FLAGS.iter().map(|s| match s.load(Relaxed) {
        0 if add => s
            .compare_exchange(0, k, Relaxed, Relaxed)
            .unwrap_or_else(|x| x),
        cur => cur,
    }))
    .take_while(|&cur| cur != 0)
    .position(|cur| cur == k)
    .map_or(0, |i| 1 << i)
}

#[derive(Clone, Copy, Debug)]
pub struct N {
    pub spec: NodeSpec,
    pub parent: u32,
    pub first: u32,
    pub next: u32,
    pub prev: u32,
}

pub const NONE: u32 = u32::MAX;

#[derive(Clone, Debug, Default)]
pub struct Tree {
    pub name: String,
    pub grammar: String,
    pub source: std::sync::Arc<[u8]>,
    pub lines: Vec<u32>,
    pub trim: bool,
    pub root: u32,
    pub nodes: Vec<N>,
    pub tags: FxHashMap<u32, smallvec::SmallVec<[(u32, Val); 1]>>,
    pub mounts: Vec<(u32, u32)>,
    pub free: Vec<u32>,
    pub born: Vec<u64>,
}

impl Tree {
    pub fn add(&mut self, parent: u32, spec: NodeSpec) -> u32 {
        if self.free.is_empty() && self.nodes.len() == self.nodes.capacity() {
            self.nodes.reserve_exact(self.nodes.len() / 8 + 16);
        }
        let id = self.free.pop().unwrap_or(self.nodes.len() as u32);
        if let Some(w) = self.born.get_mut(id as usize / 64) {
            *w |= 1 << (id % 64);
        }
        let n = N {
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
    pub fn release(&mut self, n: u32) {
        for d in self.order(n) {
            self.tags.remove(&d);
            self.free.push(d);
        }
    }
    pub fn kids(&self, n: u32) -> impl Iterator<Item = u32> + '_ {
        let first = Some(self.nodes[n as usize].first).filter(|&k| k != NONE);
        std::iter::successors(first, |&k| {
            Some(self.nodes[k as usize].next).filter(|&k| k != NONE)
        })
    }
    pub fn is_leaf(&self, n: u32) -> bool {
        self.nodes[n as usize].first == NONE
    }
    pub fn set_tag(&mut self, n: u32, k: u32, v: Val) {
        let (bit, spec) = (flag(k, v == TRUE), &mut self.nodes[n as usize].spec);
        spec.flags &= !bit;
        if v == TRUE && bit != 0 {
            spec.flags |= bit;
            return;
        }
        let tags = self.tags.entry(n).or_default();
        match tags.iter_mut().find(|t| t.0 == k) {
            Some(t) => t.1 = v,
            None => tags.push((k, v)),
        }
    }
    pub fn move_tags(&mut self, from: u32, to: u32, keep: bool) {
        let flags = std::mem::take(&mut self.nodes[from as usize].spec.flags);
        self.nodes[to as usize].spec.flags |= flags;
        for (k, v) in self.tags.remove(&from).unwrap_or_default() {
            if !keep
                || self
                    .tags
                    .get(&to)
                    .is_none_or(|t| t.iter().all(|t| t.0 != k))
            {
                self.set_tag(to, k, v);
            }
        }
    }
    pub fn replace(&mut self, old: u32, new: &[u32]) {
        let p = self.nodes[old as usize].parent;
        for &n in new {
            self.nodes[n as usize].spec.field = self.nodes[old as usize].spec.field;
            self.splice(n, p, if p == NONE { NONE } else { old });
        }
        if let ([one], NONE) = (new, p) {
            self.root = *one;
            self.move_tags(old, *one, true);
        }
        self.splice(old, NONE, NONE);
    }
    pub fn splice(&mut self, n: u32, parent: u32, before: u32) {
        let N {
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
        self.nodes[n as usize] = N {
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
    pub fn mounted(&self, n: u32) -> bool {
        self.mounts.iter().any(|m| m.0 == n)
    }
    fn kid(&self, n: u32, down: bool) -> Option<u32> {
        let mut kids = self.kids(n).filter(|k| !self.mounted(*k));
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
                    N { next, .. } if down => next,
                    _ if s == self.nodes[p as usize].first => NONE,
                    N { prev, .. } => prev,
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
        let walk = std::iter::successors(Some(start), |&n| {
            Some(self.step(n, start, true)).filter(|&n| n != NONE)
        });
        walk.filter(|&n| n != start || !self.mounted(n)).collect()
    }
    pub fn copy(&mut self, n: u32) -> u32 {
        let mut map = FxHashMap::default();
        for x in self.order(n) {
            let p = map
                .get(&self.nodes[x as usize].parent)
                .copied()
                .unwrap_or(NONE);
            let c = self.add(p, self.nodes[x as usize].spec);
            if let Some(t) = self.tags.get(&x).cloned() {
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
                synth: true,
                flags: 0,
                ..at
            },
        );
        self.set_tag(m, intern("mount_root"), TRUE);
        let mut map = vec![NONE; sub.nodes.len()];
        for n in sub.order(sub.root) {
            let x = &sub.nodes[n as usize];
            let mut s = x.spec;
            (s.start, s.end) = (s.start + at.start, s.end + at.start);
            let p = if n == sub.root {
                m
            } else {
                map[x.parent as usize]
            };
            map[n as usize] = self.add(p, s);
            if let Some(t) = sub.tags.get(&n) {
                self.tags.insert(map[n as usize], t.clone());
            }
        }
        self.set_tag(map[sub.root as usize], intern("root"), TRUE);
        self.mounts.push((m, scope));
    }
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

#[derive(Clone, Copy)]
pub struct Node<'a> {
    pub tree: &'a Tree,
    pub id: u32,
    pub ti: u32,
}

impl<'a> Node<'a> {
    fn n(&self) -> &'a N {
        &self.tree.nodes[self.id as usize]
    }
    pub fn loc(&self) -> Loc {
        Loc::new(self.ti as usize, self.id)
    }
    pub fn spec(&self) -> &'a NodeSpec {
        &self.n().spec
    }
    pub fn kind(&self) -> u32 {
        self.n().spec.kind
    }
    pub fn field(&self) -> u32 {
        self.n().spec.field
    }
    pub fn sym(&self) -> u32 {
        self.sym_opt().unwrap_or(0)
    }
    pub fn sym_opt(&self) -> Option<u32> {
        let n = self.n();
        if n.spec.sym == 0 && !n.spec.synth && n.first != NONE {
            return None;
        }
        let t = self.text();
        (!t.is_empty()).then(|| intern(t))
    }
    pub fn text(&self) -> &'a str {
        let s = &self.n().spec;
        if s.sym != 0 || s.synth {
            return resolve(s.sym);
        }
        let bytes = self.tree.source.get(s.start as usize..s.end as usize);
        std::str::from_utf8(bytes.unwrap_or_default()).unwrap_or("")
    }
    pub fn at(&self, id: u32) -> Node<'a> {
        Node { id, ..*self }
    }
    pub fn parent(&self) -> Option<Node<'a>> {
        let p = self.n().parent;
        (p != NONE).then(|| self.at(p))
    }
    pub fn host_root(&self) -> Node<'a> {
        self.at(self.tree.root)
    }
    pub fn tag(&self, k: u32) -> Option<Val> {
        match k {
            NAMED => self.spec().named.then(|| TRUE),
            LABELLED => (self.spec().synth && self.spec().sym != 0).then(|| TRUE),
            _ if self.spec().flags & flag(k, false) != 0 => Some(TRUE),
            _ => (self.tree.tags.get(&self.id)?.iter())
                .find(|t| t.0 == k)
                .map(|t| t.1),
        }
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
        let s = self;
        self.tree.kids(self.id).map(move |k| s.at(k))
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

impl From<Node<'_>> for Loc {
    fn from(n: Node<'_>) -> Loc {
        n.loc()
    }
}
