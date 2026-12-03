use std::sync::OnceLock;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::tree::value::Loc;
use crate::tree::{Edge, EdgeAttribute, EdgeKind};

pub type End = (
    EdgeKind,
    crate::base::id::Id<crate::tree::Tree>,
    crate::base::id::Id<crate::tree::NodeSpec>,
);

#[derive(Default)]
pub struct Graph {
    edges: Vec<Edge>,
    attributes: Vec<EdgeAttribute>,
    outgoing: OnceLock<FxHashMap<End, SmallVec<[Loc; 2]>>>,
    edges_from: OnceLock<FxHashMap<End, SmallVec<[u32; 2]>>>,
    by_value: Vec<OnceLock<FxHashMap<(End, u32), SmallVec<[Loc; 1]>>>>,
    by_attribute: Vec<OnceLock<FxHashMap<End, SmallVec<[(Loc, Loc); 1]>>>>,
}

pub fn ends<'a>(attributes: &'a [EdgeAttribute], e: &'a Edge) -> impl Iterator<Item = End> + 'a {
    let at = attributes
        .iter()
        .enumerate()
        .filter(|(_, a)| a.node)
        .filter_map(move |(slot, _)| {
            Some((e.kind, e.from_tree, crate::base::id::Id::new(e.attr(slot)?)))
        });
    [
        (e.kind, e.from_tree, e.from_node),
        (e.kind, e.to_tree, e.to_node),
    ]
    .into_iter()
    .chain(at)
}

fn from(e: &Edge) -> End {
    (e.kind, e.from_tree, e.from_node)
}

impl Graph {
    pub fn new<'a>(
        attributes: &[EdgeAttribute],
        edges: impl IntoIterator<Item = &'a Edge>,
    ) -> Self {
        let attributes = attributes.to_vec();
        Self {
            edges: edges.into_iter().copied().collect(),
            by_attribute: attributes.iter().map(|_| OnceLock::new()).collect(),
            by_value: attributes.iter().map(|_| OnceLock::new()).collect(),
            attributes,
            ..Self::default()
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.edges.len() * size_of::<Edge>()
    }

    pub fn targets(&self, kind: EdgeKind, at: Loc) -> &[Loc] {
        let outgoing = self.outgoing.get_or_init(|| {
            let mut index: FxHashMap<End, SmallVec<[Loc; 2]>> = FxHashMap::default();
            for e in &self.edges {
                index.entry(from(e)).or_default().push(e.to_loc());
            }
            index
        });
        outgoing
            .get(&(kind, at.ti, at.node))
            .map_or(&[], |t| t.as_slice())
    }

    /// The edges of `kind` from `at`, with their attributes.
    pub fn edges_from(&self, kind: EdgeKind, at: Loc) -> impl Iterator<Item = &Edge> {
        let index = self.edges_from.get_or_init(|| {
            let mut index: FxHashMap<End, SmallVec<[u32; 2]>> = FxHashMap::default();
            for (i, e) in self.edges.iter().enumerate() {
                index.entry(from(e)).or_default().push(i as u32);
            }
            index
        });
        let found = index.get(&(kind, at.ti, at.node));
        found
            .into_iter()
            .flatten()
            .map(|&i| &self.edges[i as usize])
    }

    /// The targets of the edges of `kind` from `at` whose attribute `slot` holds `value`.
    pub fn by_value(&self, slot: usize, kind: EdgeKind, at: Loc, value: u32) -> &[Loc] {
        let Some(lock) = self.by_value.get(slot) else {
            return &[];
        };
        let index = lock.get_or_init(|| {
            let mut index: FxHashMap<(End, u32), SmallVec<[Loc; 1]>> = FxHashMap::default();
            for e in &self.edges {
                if let Some(v) = e.attr(slot) {
                    index.entry((from(e), v)).or_default().push(e.to_loc());
                }
            }
            index
        });
        index
            .get(&((kind, at.ti, at.node), value))
            .map_or(&[], |t| t.as_slice())
    }

    pub fn by_attribute(&self, slot: usize, kind: EdgeKind, at: Loc) -> &[(Loc, Loc)] {
        let Some(lock) = self.by_attribute.get(slot) else {
            return &[];
        };
        let node = self.attributes[slot].node;
        let index = lock.get_or_init(|| {
            let mut index: FxHashMap<End, SmallVec<[(Loc, Loc); 1]>> = FxHashMap::default();
            for e in &self.edges {
                let key = match (node, e.attr(slot)) {
                    (true, Some(node)) => (e.kind, e.from_tree, crate::base::id::Id::new(node)),
                    (false, None) => from(e),
                    _ => continue,
                };
                index
                    .entry(key)
                    .or_default()
                    .push((e.from_loc(), e.to_loc()));
            }
            index
        });
        index
            .get(&(kind, at.ti, at.node))
            .map_or(&[], |t| t.as_slice())
    }
}
