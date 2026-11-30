mod arena;
mod cursor;
mod node;
#[cfg(feature = "pretty-print")]
mod print;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

pub use crate::edge::{EDGE_ATTRIBUTES, Edge, EdgeAttribute, EdgeKind};
use arena::Entry;
pub use cursor::{Cursor, Step, Trees, Walk};
pub use node::{Node, Tag};
#[cfg(feature = "pretty-print")]
pub use print::pretty_print;

#[derive(Clone)]
pub struct Tree {
    pub(crate) nodes: Vec<Entry>,
    free: Vec<u32>,
    retired: Vec<u32>,
    pub(crate) root: u32,
    pub label: String,
    pub tags: FxHashMap<u32, SmallVec<[Tag; 2]>>,
    pub source: std::sync::Arc<str>,
    pub(crate) indexes: IndexCache,
}

/// One declared index's entries in one tree: the matching nodes by
/// (anchor node, key text). The anchor is the scope node for a scope index
/// and 0 otherwise.
pub type Piece = FxHashMap<(u32, u32), Vec<u32>>;

/// This tree's piece of each declared index, built the first time a lookup
/// needs it and dropped when the tree changes.
#[derive(Clone, Default)]
pub struct IndexCache(std::sync::OnceLock<Box<[std::sync::OnceLock<Piece>]>>);

impl IndexCache {
    pub fn piece(&self, count: usize, id: usize, build: impl FnOnce() -> Piece) -> &Piece {
        self.0
            .get_or_init(|| (0..count).map(|_| std::sync::OnceLock::new()).collect())[id]
            .get_or_init(build)
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

impl Tree {
    pub fn set_tag(&mut self, node: u32, key: u32, val: u32) {
        self.indexes.clear();
        let tags = self.tags.entry(node).or_default();
        if let Some(tag) = tags.iter_mut().find(|tag| tag.key == key) {
            tag.val = val;
        } else {
            tags.push(Tag { key, val });
        }
    }

    pub fn get_tag(&self, node: u32, key: u32) -> Option<u32> {
        self.tags
            .get(&node)
            .and_then(|tags| tags.iter().find(|tag| tag.key == key))
            .map(|tag| tag.val)
    }
}

crate::roles!(TreeKinds: u16 { source_file, root, dir, file, field, str, num, bool, obj, arr, anchor, link, region });
