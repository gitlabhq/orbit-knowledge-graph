use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::Failure;
use crate::tree::edge::EdgeKind;
use crate::tree::symbols::Vocab;
use crate::tree::value::Loc;
use crate::tree::{Edge, Node, Tree, Trees};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Fingerprint(pub [u8; 20]);

impl Fingerprint {
    pub fn of(bytes: &[u8]) -> Self {
        let mut out = [0; 20];
        out[..16].copy_from_slice(&twox_hash::XxHash3_128::oneshot(bytes).to_le_bytes());
        Self(out)
    }
}

/// An input's print as the client gave it, and with its grammar's guard variant mixed in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Prints {
    pub(crate) built: Fingerprint,
    pub(crate) raw: Fingerprint,
}

#[derive(Default)]
pub struct Session {
    pub(crate) trees: Vec<Tree>,
    /// How many trees each input owns, in order: its own and its mounts.
    pub(crate) slots: Vec<u32>,
    pub(crate) own: Vec<Edge>,
    pub(crate) group: Vec<Edge>,
    pub(crate) fingerprints: FxHashMap<String, Prints>,
    pub(crate) texts: Vec<(String, String)>,
    pub(crate) sets: Vec<Vec<Tree>>,
    pub(crate) input: usize,
    pub(crate) failures: Vec<Failure>,
    pending: FxHashMap<String, Prints>,
}

pub struct Link<'a> {
    pub kind: EdgeKind,
    pub from: Node<'a>,
    pub to: Node<'a>,
    attrs: [u32; crate::tree::EDGE_ATTRIBUTES],
}

pub enum Attr<'a> {
    Node(Node<'a>),
    Sym(u32),
}

impl<'a> Link<'a> {
    pub fn attrs(&self, vocab: Vocab<'a>) -> Vec<(&'a str, Attr<'a>)> {
        (vocab.edge_attributes().enumerate())
            .filter_map(|(slot, (name, node))| {
                let v = self.attrs[slot].checked_sub(1)?;
                Some(match node {
                    true => (name, Attr::Node(self.from.jump_in(v))),
                    false => (name, Attr::Sym(v)),
                })
            })
            .collect()
    }
}

impl Session {
    pub fn len(&self) -> usize {
        self.trees.len()
    }

    pub fn is_empty(&self) -> bool {
        self.trees.is_empty()
    }

    pub fn tree_names(&self) -> impl Iterator<Item = &str> {
        self.trees.iter().map(|tree| tree.name.as_str())
    }

    pub fn nodes(&self) -> impl Iterator<Item = Node<'_>> {
        let offset = self.offset(self.input);
        (self.trees.iter().enumerate()).map(move |(at, tree)| {
            Node::new(Trees::One(tree), Id::new(offset + at as u32), tree.root)
        })
    }

    pub fn resolve(&self, at: Loc) -> Node<'_> {
        let mut set_at = at.ti.index();
        for set in 0..self.sets.len().max(self.input + 1) {
            let trees = self.set(set);
            match trees.get(set_at) {
                Some(tree) => return Node::new(Trees::One(tree), at.ti, at.node),
                None => set_at -= trees.len(),
            }
        }
        panic!("{at:?} names no tree")
    }

    #[cfg(feature = "testkit")]
    pub fn roots(&self) -> impl Iterator<Item = Node<'_>> {
        let sets = self.sets.len().max(self.input + 1);
        (0..sets)
            .flat_map(move |set| self.set(set))
            .enumerate()
            .map(|(ti, tree)| Node::new(Trees::One(tree), Id::new(ti as u32), tree.root))
    }

    pub fn links(&self) -> impl Iterator<Item = Link<'_>> {
        self.edges().map(|e| Link {
            kind: e.kind,
            from: self.resolve(e.from_loc()),
            to: self.resolve(e.to_loc()),
            attrs: e.attrs,
        })
    }

    fn set(&self, set: usize) -> &[Tree] {
        match set == self.input {
            true => &self.trees,
            false => self.sets.get(set).map_or(&[][..], Vec::as_slice),
        }
    }

    fn offset(&self, set: usize) -> u32 {
        (0..set).map(|s| self.set(s).len() as u32).sum()
    }

    /// Whether an input changed since this session saw it, so the client knows which to read.
    pub fn stale(&self, name: &str, print: Fingerprint) -> bool {
        self.fingerprints.get(name).map(|p| p.raw) != Some(print)
    }

    /// The failures of every input that has no tree, this run's and kept ones.
    pub fn failures(&self) -> &[Failure] {
        &self.failures
    }

    pub(crate) fn text(&self, name: &str) -> Option<&str> {
        self.texts
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, text)| text.as_str())
    }

    pub(crate) fn fail(&mut self, failure: Failure) {
        if let Some(print) = self.pending.get(&failure.name).copied() {
            self.fingerprints.insert(failure.name.clone(), print);
        }
        self.failures.push(failure);
    }

    pub(crate) fn edges(&self) -> impl Iterator<Item = &Edge> {
        self.own.iter().chain(&self.group)
    }

    pub(crate) fn diff(&mut self, entries: &[(&str, Prints)]) -> (Vec<String>, Vec<String>) {
        let now: FxHashMap<&str, &Prints> = entries.iter().map(|(l, f)| (*l, f)).collect();
        let changed: Vec<String> = (entries.iter())
            .filter(|(label, print)| self.fingerprints.get(*label) != Some(print))
            .map(|(label, _)| label.to_string())
            .collect();
        let mut removed: Vec<String> = (self.fingerprints.keys())
            .filter(|label| !now.contains_key(label.as_str()))
            .cloned()
            .collect();
        removed.sort_unstable();
        self.pending = (changed.iter())
            .map(|label| (label.clone(), *now[label.as_str()]))
            .collect();
        let gone: FxHashSet<&str> = changed.iter().chain(&removed).map(String::as_str).collect();
        self.retain(|label| !gone.contains(label));
        self.texts.retain(|(name, _)| !gone.contains(name.as_str()));
        self.failures.retain(|f| !gone.contains(f.name.as_str()));
        (changed, removed)
    }

    pub(crate) fn push(&mut self, label: &str, trees: Vec<Tree>, edges: Vec<Edge>) {
        if let Some(print) = self.pending.get(label).copied() {
            self.fingerprints.insert(label.to_string(), print);
        }
        let ti = u32::try_from(self.trees.len()).expect("tree index exceeds u32");
        self.slots.push(trees.len() as u32);
        self.trees.extend(trees);
        self.own.extend(edges.into_iter().map(|e| Edge {
            from_tree: Id::new(e.from_tree.get() + ti),
            to_tree: Id::new(e.to_tree.get() + ti),
            ..e
        }));
    }

    fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        self.fingerprints.retain(|label, _| keep(label));
        let mut next = 0u32;
        let to: Vec<Option<Id<Tree>>> = (self.trees.iter())
            .map(|tree| {
                keep(&tree.name).then(|| {
                    next += 1;
                    Id::new(next - 1)
                })
            })
            .collect();
        let mut at = 0;
        self.slots.retain(|&n| {
            at += n as usize;
            keep(&self.trees[at - n as usize].name)
        });
        self.trees.retain(|tree| keep(&tree.name));
        self.group.clear();
        self.own = (std::mem::take(&mut self.own).into_iter())
            .filter_map(|e| {
                Some(Edge {
                    from_tree: to[e.from_tree.index()]?,
                    to_tree: to[e.to_tree.index()]?,
                    ..e
                })
            })
            .collect();
    }
}
