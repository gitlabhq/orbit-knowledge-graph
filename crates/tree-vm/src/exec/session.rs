use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::Failure;
use crate::tree::edge::EdgeKind;
use crate::tree::symbols::{TreeSet, Vocab};
use crate::tree::value::Loc;
use crate::tree::{Edge, Node, Slot, Trees, split, tree_id};

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct Fingerprint(pub [u8; 20]);

impl Fingerprint {
    pub fn of(bytes: &[u8]) -> Self {
        let mut out = [0; 20];
        out[..16].copy_from_slice(&twox_hash::XxHash3_128::oneshot(bytes).to_le_bytes());
        Self(out)
    }
}

/// An input's print as the client gave it, and with its grammar's guard variant mixed in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Prints {
    pub(crate) built: Fingerprint,
    pub(crate) raw: Fingerprint,
}

/// The executor's store: every slot at its permanent id, and the edges between slots.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Session {
    pub(crate) slots: Vec<Option<Slot>>,
    pub(crate) group: Vec<Edge>,
    #[rkyv(with = rkyv::with::AsVec)]
    pub(crate) fingerprints: FxHashMap<String, Prints>,
    pub(crate) input: Id<TreeSet>,
    pub(crate) failures: Vec<Failure>,
    #[rkyv(with = rkyv::with::Skip)]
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
    pub fn is_empty(&self) -> bool {
        self.inputs().next().is_none()
    }

    pub fn tree_names(&self) -> impl Iterator<Item = &str> {
        self.inputs()
            .flat_map(|(_, slot)| slot.trees.iter().map(|tree| tree.name.as_str()))
    }

    pub fn nodes(&self) -> impl Iterator<Item = Node<'_>> {
        self.inputs().flat_map(|(s, slot)| Self::roots_of(s, slot))
    }

    pub fn resolve(&self, at: Loc) -> Node<'_> {
        let (s, k) = split(at.ti);
        let slot = self.slots[s as usize].as_ref().expect("a live slot");
        Node::new(Trees::One(&slot.trees[k]), at.ti, at.node)
    }

    #[cfg(feature = "testkit")]
    pub fn roots(&self) -> impl Iterator<Item = Node<'_>> {
        self.live().flat_map(|(s, slot)| Self::roots_of(s, slot))
    }

    pub fn links(&self) -> impl Iterator<Item = Link<'_>> {
        self.edges().map(|e| Link {
            kind: e.kind,
            from: self.resolve(e.from_loc()),
            to: self.resolve(e.to_loc()),
            attrs: e.attrs,
        })
    }

    fn roots_of(s: u32, slot: &Slot) -> impl Iterator<Item = Node<'_>> {
        (slot.trees.iter().enumerate())
            .map(move |(k, tree)| Node::new(Trees::One(tree), tree_id(s, k), tree.root))
    }

    pub(crate) fn live(&self) -> impl Iterator<Item = (u32, &Slot)> {
        (self.slots.iter().enumerate()).filter_map(|(s, slot)| Some((s as u32, slot.as_ref()?)))
    }

    fn inputs(&self) -> impl Iterator<Item = (u32, &Slot)> {
        self.live().filter(|(_, slot)| slot.set == self.input)
    }

    /// Whether an input changed since this session saw it, so the client knows which to read.
    pub fn stale(&self, name: &str, print: Fingerprint) -> bool {
        self.fingerprints.get(name).map(|p| p.raw) != Some(print)
    }

    /// The failures of every input that has no tree, this run's and kept ones.
    pub fn failures(&self) -> &[Failure] {
        &self.failures
    }

    pub(crate) fn fail(&mut self, failure: Failure) {
        if let Some(print) = self.pending.get(&failure.name).copied() {
            self.fingerprints.insert(failure.name.clone(), print);
        }
        self.failures.push(failure);
    }

    pub(crate) fn edges(&self) -> impl Iterator<Item = &Edge> {
        (self.inputs().flat_map(|(_, slot)| &slot.edges)).chain(&self.group)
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
        self.fingerprints
            .retain(|label, _| !gone.contains(label.as_str()));
        for slot in &mut self.slots {
            if (slot.as_ref())
                .is_some_and(|s| s.set == self.input && gone.contains(s.trees[0].name.as_str()))
            {
                *slot = None;
            }
        }
        self.group.clear();
        self.failures.retain(|f| !gone.contains(f.name.as_str()));
        (changed, removed)
    }

    /// Puts slots at the lowest free ids, then past the end, and returns their ids in order.
    pub(crate) fn place(&mut self, slots: impl IntoIterator<Item = Slot>) -> Vec<u32> {
        let mut free: Vec<usize> = (0..self.slots.len())
            .rev()
            .filter(|&s| self.slots[s].is_none())
            .collect();
        (slots.into_iter())
            .map(|slot| {
                let s = free.pop().unwrap_or_else(|| {
                    self.slots.push(None);
                    self.slots.len() - 1
                });
                self.slots[s] = Some(slot);
                s as u32
            })
            .collect()
    }

    pub(crate) fn fresh(&self, label: &str) -> bool {
        self.pending.contains_key(label)
    }

    /// Records a fresh input's print once its slot holds a tree.
    pub(crate) fn seen(&mut self, label: &str) {
        if let Some(print) = self.pending.get(label).copied() {
            self.fingerprints.insert(label.to_string(), print);
        }
    }
}
