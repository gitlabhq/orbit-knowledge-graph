use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::base::{LABELLED, Loc, NAMED, Val, intern, preorder, resolve};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeKind(pub u16);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeSpec {
    pub kind: u32,
    pub field: u32,
    pub sym: u32,
    pub start: u32,
    pub end: u32,
    pub start_row: u32,
    pub start_col: u32,
    pub end_row: u32,
    pub end_col: u32,
    pub synth: bool,
    pub named: bool,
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

#[derive(Clone, Debug)]
pub struct Tree {
    pub name: String,
    pub grammar: String,
    pub source: Arc<str>,
    pub root: u32,
    pub nodes: Vec<N>,
    pub tags: FxHashMap<u32, Vec<(u32, Val)>>,
    pub mounts: Vec<(u32, u32)>,
}

impl Tree {
    pub fn add(&mut self, parent: u32, spec: NodeSpec) -> u32 {
        let id = self.nodes.len() as u32;
        self.nodes.push(N {
            spec,
            parent: NONE,
            first: NONE,
            next: NONE,
            prev: id,
        });
        self.splice(id, parent, NONE);
        id
    }
    pub fn kids(&self, n: u32) -> Kids<'_> {
        let first = self.nodes[n as usize].first;
        let last = if first == NONE {
            NONE
        } else {
            self.nodes[first as usize].prev
        };
        Kids {
            tree: self,
            front: first,
            back: last,
        }
    }
    pub fn is_leaf(&self, n: u32) -> bool {
        self.nodes[n as usize].first == NONE
    }
    pub fn set_tag(&mut self, n: u32, k: u32, v: Val) {
        let tags = self.tags.entry(n).or_default();
        match tags.iter_mut().find(|t| t.0 == k) {
            Some(t) => t.1 = v,
            None => tags.push((k, v)),
        }
    }
    pub fn move_tags(&mut self, from: u32, to: u32, keep: bool) {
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
        if down { kids.next() } else { kids.next_back() }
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
                ..at
            },
        );
        self.set_tag(m, intern("mount_root"), Val::sym("true"));
        let mut map = vec![NONE; sub.nodes.len()];
        for n in sub.order(sub.root) {
            let x = &sub.nodes[n as usize];
            let mut s = x.spec;
            s.start_col += if s.start_row == 0 { at.start_col } else { 0 };
            s.end_col += if s.end_row == 0 { at.start_col } else { 0 };
            s.start_row += at.start_row;
            s.end_row += at.start_row;
            s.start += at.start;
            s.end += at.start;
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
        self.set_tag(map[sub.root as usize], intern("root"), Val::sym("true"));
        self.mounts.push((m, scope));
    }
}

pub struct Kids<'a> {
    tree: &'a Tree,
    front: u32,
    back: u32,
}

impl Iterator for Kids<'_> {
    type Item = u32;
    fn next(&mut self) -> Option<u32> {
        let n = self.front;
        if n == NONE {
            return None;
        }
        (self.front, self.back) = match n == self.back {
            true => (NONE, NONE),
            false => (self.tree.nodes[n as usize].next, self.back),
        };
        Some(n)
    }
}

impl DoubleEndedIterator for Kids<'_> {
    fn next_back(&mut self) -> Option<u32> {
        let n = self.back;
        if n == NONE {
            return None;
        }
        (self.front, self.back) = match n == self.front {
            true => (NONE, NONE),
            false => (self.front, self.tree.nodes[n as usize].prev),
        };
        Some(n)
    }
}

impl Tree {
    pub fn new(capacity: usize, root: NodeSpec, name: &str, source: &str) -> Self {
        let mut t = Tree {
            name: name.to_owned(),
            grammar: String::new(),
            source: source.into(),
            root: 0,
            nodes: Vec::with_capacity(capacity),
            tags: FxHashMap::default(),
            mounts: Vec::new(),
        };
        t.add(NONE, root);
        t
    }
    pub fn grammar(&mut self, grammar: &str) {
        self.grammar = grammar.to_owned();
    }
    pub fn node_count(&self) -> u32 {
        self.nodes.len() as u32
    }
    pub fn is_empty(&self) -> bool {
        self.is_leaf(self.root)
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
        Loc {
            tree: self.ti,
            node: self.id,
        }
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
        self.tree
            .source
            .get(s.start as usize..s.end as usize)
            .unwrap_or("")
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
            NAMED => self.spec().named.then(|| Val::sym("true")),
            LABELLED => (self.spec().synth && self.spec().sym != 0).then(|| Val::sym("true")),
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
    pub fn children(self) -> impl DoubleEndedIterator<Item = Node<'a>> + 'a {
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
