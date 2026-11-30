mod arena;
mod cursor;
mod node;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

pub use crate::edge::{EDGE_ATTRIBUTES, Edge, EdgeAttribute, EdgeKind};
use arena::Entry;
pub use cursor::{Cursor, Trees};
pub use node::{Node, Tag};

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
    /// Where this tree hangs, when a host tree mounts it.
    pub mount: Option<Mount>,
    /// The trees mounted in this tree, as (mount point, position in the
    /// file). A mount point is a leaf that holds the mounted tree's place
    /// among its siblings.
    pub mounts: Vec<(u32, u32)>,
}

/// A mounted tree's place: the trees of one file sit together, the host
/// file's own tree first, so positions count from it.
#[derive(Clone, Copy, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Mount {
    /// This tree's position in its file.
    pub pos: u32,
    /// The host tree's position in the file.
    pub host: u32,
    /// The name of the frontend that parsed it.
    pub frontend: u32,
}

/// One declared index's entries in one file's trees: the matching nodes by
/// (anchor node, key text), each node a (position in the file, node) pair.
/// The anchor is the scope node for a scope index and the whole file otherwise.
pub type Piece = FxHashMap<((u32, u32), u32), Vec<(u32, u32)>>;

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

/// Puts a file's mounted trees in the order their roots appear in the
/// file's tree order, `file[0]` the file's own tree.
pub fn order_mounted(file: &mut Vec<Tree>) {
    if file.len() < 3 {
        return;
    }
    let order: Vec<u32> = {
        let parts = [&file[..]];
        Cursor::new(Trees::Sets(&parts, 1), 0, file[0].root)
            .subtree()
            .filter(|c| c.fi() != 0 && c.index() == c.tree().root)
            .map(|c| c.fi())
            .collect()
    };
    let mut to = vec![0u32; file.len()];
    for (new, &old) in order.iter().enumerate() {
        to[old as usize] = new as u32 + 1;
    }
    for tree in file.iter_mut() {
        if let Some(m) = &mut tree.mount {
            m.pos = to[m.pos as usize];
            m.host = to[m.host as usize];
        }
        tree.mounts
            .iter_mut()
            .for_each(|(_, p)| *p = to[*p as usize]);
    }
    let mut old: Vec<Option<Tree>> = std::mem::take(file).into_iter().map(Some).collect();
    file.push(old[0].take().expect("the file's own tree"));
    file.extend(
        order
            .iter()
            .map(|&o| old[o as usize].take().expect("a mounted tree")),
    );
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

crate::roles!(TreeKinds: u16 { source_file, root, dir, file, field, str, num, bool, obj, arr, anchor, link, mount });
