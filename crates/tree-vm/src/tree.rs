use std::sync::Arc;

use rustc_hash::FxHashSet;

use crate::base::{Loc, Val, intern, resolve};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeKind(pub u16);

#[derive(Default)]
pub struct Vocabulary {
    pub edges: Vec<String>,
}

impl Vocabulary {
    pub fn kind(&self, s: &str) -> u32 {
        intern(s)
    }
    pub fn known_kind(&self, s: &str) -> u32 {
        intern(s)
    }
    pub fn field(&self, s: &str) -> u32 {
        intern(s)
    }
    pub fn sym(&self, s: &str) -> u32 {
        intern(s)
    }
    pub fn text(&self, s: u32) -> &'static str {
        resolve(s)
    }
    pub fn edge_kind(&self, s: &str) -> Option<EdgeKind> {
        self.edges
            .iter()
            .position(|e| e == s)
            .map(|i| EdgeKind(i as u16))
    }
}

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
    pub lifted: bool,
}

#[derive(Clone, Debug)]
pub struct N {
    pub spec: NodeSpec,
    pub parent: u32,
    pub kids: Vec<u32>,
    pub tags: Vec<(u32, Val)>,
}

pub const NONE: u32 = u32::MAX;

#[derive(Clone, Debug)]
pub struct Tree {
    pub name: String,
    pub grammar: String,
    pub source: Arc<str>,
    pub root: u32,
    pub nodes: Vec<N>,
    pub mounts: Vec<(u32, u32)>,
}

impl Tree {
    pub fn add(&mut self, parent: u32, spec: NodeSpec) -> u32 {
        let id = self.nodes.len() as u32;
        self.nodes.push(N {
            spec,
            parent,
            kids: Vec::new(),
            tags: Vec::new(),
        });
        if parent != NONE {
            self.nodes[parent as usize].kids.push(id);
        }
        id
    }
    pub fn set_tag(&mut self, n: u32, k: u32, v: Val) {
        let tags = &mut self.nodes[n as usize].tags;
        match tags.iter_mut().find(|t| t.0 == k) {
            Some(t) => t.1 = v,
            None => tags.push((k, v)),
        }
    }
    pub fn replace(&mut self, old: u32, new: &[u32]) {
        let p = self.nodes[old as usize].parent;
        let field = self.nodes[old as usize].spec.field;
        for &n in new {
            self.detach(n);
            self.nodes[n as usize].parent = p;
            if self.nodes[n as usize].spec.field == 0 {
                self.nodes[n as usize].spec.field = field;
            }
        }
        if p == NONE {
            if let [one] = new {
                self.root = *one;
                for (k, v) in self.nodes[old as usize].tags.clone() {
                    if !self.nodes[*one as usize].tags.iter().any(|t| t.0 == k) {
                        self.nodes[*one as usize].tags.push((k, v));
                    }
                }
            }
            return;
        }
        let kids = &mut self.nodes[p as usize].kids;
        if let Some(i) = kids.iter().position(|k| *k == old) {
            kids.splice(i..=i, new.iter().copied());
        }
        self.nodes[old as usize].parent = NONE;
    }
    pub fn detach(&mut self, n: u32) {
        let p = self.nodes[n as usize].parent;
        if p != NONE {
            self.nodes[p as usize].kids.retain(|k| *k != n);
            self.nodes[n as usize].parent = NONE;
        }
    }
    pub fn order(&self, start: u32, children_first: bool) -> Vec<u32> {
        let mut out = Vec::new();
        let mut stack = vec![start];
        while let Some(n) = stack.pop() {
            if !self.mounts.iter().any(|m| m.0 == n) {
                out.push(n);
            }
            let kids = self.nodes[n as usize].kids.iter().rev();
            stack.extend(kids.filter(|k| !self.mounts.iter().any(|m| m.0 == **k)));
        }
        if children_first {
            out.reverse();
        }
        out
    }
    pub fn dissolve(&mut self, declared: &FxHashSet<u32>) -> bool {
        let mut changed = false;
        let mut stack = vec![self.root];
        while let Some(n) = stack.pop() {
            let kids = self.nodes[n as usize].kids.clone();
            let (p, spec) = (self.nodes[n as usize].parent, self.nodes[n as usize].spec);
            if spec.synth && p != NONE && !declared.contains(&spec.kind) {
                for &k in &kids {
                    self.nodes[k as usize].parent = p;
                    self.nodes[k as usize].spec.field = 0;
                    if declared.contains(&self.nodes[k as usize].spec.kind) {
                        self.set_tag(k, intern("lifted"), Val::sym("true"));
                    }
                }
                let siblings = &mut self.nodes[p as usize].kids;
                if let Some(i) = siblings.iter().position(|k| *k == n) {
                    siblings.splice(i..=i, kids.iter().copied());
                }
                self.nodes[n as usize].parent = NONE;
                self.nodes[n as usize].kids.clear();
                changed = true;
            }
            stack.extend(kids.iter().rev());
        }
        changed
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
        for n in sub.order(sub.root, false) {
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
            self.nodes[map[n as usize] as usize].tags = x.tags.clone();
        }
        self.set_tag(map[sub.root as usize], intern("root"), Val::sym("true"));
        self.mounts.push((m, scope));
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
            mounts: Vec::new(),
        };
        t.add(NONE, root);
        t
    }
    pub fn grammar(&mut self, grammar: &str) {
        self.grammar = grammar.to_owned();
    }
    pub fn root(&self) -> u32 {
        self.root
    }
    pub fn node(&mut self, parent: u32, spec: NodeSpec) -> u32 {
        self.add(parent, spec)
    }
    pub fn tag(&mut self, node: u32, key: u32, val: u32) {
        self.set_tag(node, key, Val::Sym(val));
    }
    pub fn view(&self) -> Node<'_> {
        Node {
            tree: self,
            id: self.root,
            ti: 0,
        }
    }
    pub fn node_count(&self) -> u32 {
        self.nodes.len() as u32
    }
    pub fn is_empty(&self) -> bool {
        self.nodes[self.root as usize].kids.is_empty()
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
        if n.spec.sym == 0 && !n.spec.synth && !n.kids.is_empty() {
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
        self.n().tags.iter().find(|t| t.0 == k).map(|t| t.1)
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
    pub fn named(&self) -> bool {
        self.spec().named
    }
    pub fn children(self) -> impl DoubleEndedIterator<Item = Node<'a>> + 'a {
        let s = self;
        self.n().kids.iter().map(move |k| s.at(*k))
    }
    pub fn children_of(self, kind: u32) -> impl Iterator<Item = Node<'a>> + 'a {
        self.children().filter(move |c| c.kind() == kind)
    }
    pub fn descendants_pruned(
        self,
        stop: impl Fn(Node<'a>) -> bool + 'a,
    ) -> impl Iterator<Item = Node<'a>> + 'a {
        let mut stack: Vec<Node<'a>> = self.children().rev().collect();
        std::iter::from_fn(move || {
            let n = stack.pop()?;
            if !stop(n) {
                stack.extend(n.children().rev());
            }
            Some(n)
        })
    }
}

impl From<Node<'_>> for Loc {
    fn from(n: Node<'_>) -> Loc {
        n.loc()
    }
}
