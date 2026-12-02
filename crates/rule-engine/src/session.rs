//! A run's trees and edges, and their encoding: an index plus blocks of
//! about [`TREES_PER_BLOCK`] trees, grouped by a hash of their label and
//! named by a hash of their content, in a store the client provides.

use std::io::{self, Read, Write};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::intern::{Interner, Symbols};
use crate::state::{Stage, State};
use crate::tree::{Edge, Mount, Node, Tag, Tree, TreeData};
use crate::{Engine, Id};

/// Bump when any encoded struct changes shape; an older snapshot then fails
/// with a clear message instead of a decode error.
pub const SNAPSHOT_VERSION: u32 = 26;

const TREES_PER_BLOCK: usize = 64;

/// Named byte blobs: where a session's index and blocks live.
pub trait Store: Sync {
    fn get(&self, name: &str) -> io::Result<Vec<u8>>;
    /// Writes `bytes` under `name` so a reader sees all of them or none.
    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()>;
    fn has(&self, name: &str) -> bool;
    fn remove(&self, name: &str) -> io::Result<()>;
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    /// The names of the blocks in the store.
    fn blocks(&self) -> io::Result<Vec<String>>;
}

/// The prefix of every block name.
pub const BLOCK: &str = "block/";

/// What a caller knows of an input's content without reading it: a git blob
/// id, or the [`fingerprint`] of its bytes.
pub type Fingerprint = [u8; 20];

/// The fingerprint of `bytes`.
pub fn fingerprint(bytes: &[u8]) -> Fingerprint {
    let mut out = [0; 20];
    out[..16].copy_from_slice(&twox_hash::XxHash3_128::oneshot(bytes).to_le_bytes());
    out
}

/// A run's trees and edges, and the fingerprint of each input they were
/// built from.
#[derive(Default)]
pub struct SessionData {
    pub trees: Vec<Tree>,
    /// The edges each tree's own per-tree phases wrote.
    pub own: Vec<Edge>,
    /// The edges the group-wide phases wrote; each run writes them again,
    /// so a reindex drops them first.
    pub group: Vec<Edge>,
    /// The fingerprint of each input, by label.
    pub(crate) fingerprints: FxHashMap<String, Fingerprint>,
}

/// A session in stage `S`: [`Indexed`] it can be written to a store; its
/// [`Session::diff`] makes it [`Reindexing`], which takes trees and edges
/// until the group-wide phases make it [`Grouped`], which
/// [`Session::indexed`] ends.
pub struct Session<S: Stage = Indexed>(State<SessionData, S>);

#[derive(Default)]
pub struct Indexed;

/// The labels a reindex builds again and the labels it dropped, and the
/// fingerprint each label it builds gets.
pub struct Reindexing {
    changed: Vec<String>,
    removed: Vec<String>,
    pending: FxHashMap<String, Fingerprint>,
}

impl Stage for Indexed {
    type Write = std::convert::Infallible;
    const NAME: &'static str = "indexed";
}

/// A reindex whose group-wide phases ran.
pub struct Grouped;

impl Stage for Grouped {
    type Write = std::convert::Infallible;
    const NAME: &'static str = "grouped";
}

impl Stage for Reindexing {
    type Write = (Vec<Tree>, Vec<Edge>);
    const NAME: &'static str = "reindexing";
}

impl Default for Session {
    fn default() -> Self {
        Self(State {
            data: SessionData::default(),
            stage: Indexed,
        })
    }
}

impl<S: Stage> std::ops::Deref for Session<S> {
    type Target = SessionData;

    fn deref(&self) -> &SessionData {
        &self.0
    }
}

impl std::ops::DerefMut for Session<Reindexing> {
    fn deref_mut(&mut self) -> &mut SessionData {
        &mut self.0.data
    }
}

impl SessionData {
    /// Every edge, the trees' own first.
    pub fn edges(&self) -> impl Iterator<Item = &Edge> {
        self.own.iter().chain(&self.group)
    }
}

impl Session {
    /// Starts a reindex over `entries`, every input there is now with its
    /// fingerprint: an input that is new or whose fingerprint changed is
    /// built again, and an input the session holds that is not among them is
    /// removed. The trees of both leave the session.
    pub fn diff(self, entries: &[(&str, Fingerprint)]) -> Session<Reindexing> {
        let now: FxHashMap<&str, &Fingerprint> = entries.iter().map(|(l, f)| (*l, f)).collect();
        let changed: Vec<String> = entries
            .iter()
            .filter(|(label, print)| self.fingerprints.get(*label) != Some(print))
            .map(|(label, _)| label.to_string())
            .collect();
        let mut removed: Vec<String> = self
            .fingerprints
            .keys()
            .filter(|label| !now.contains_key(label.as_str()))
            .cloned()
            .collect();
        removed.sort_unstable();
        let pending = changed
            .iter()
            .map(|label| (label.clone(), *now[label.as_str()]))
            .collect();
        let mut session = Session(self.0.transition(Reindexing {
            changed,
            removed,
            pending,
        }));
        let gone: FxHashSet<String> = session
            .changed()
            .iter()
            .chain(session.removed())
            .cloned()
            .collect();
        session.retain(|label| !gone.contains(label));
        session
    }
}

impl Session<Reindexing> {
    /// The labels to build again, in the order of the entries.
    pub fn changed(&self) -> &[String] {
        &self.0.stage.changed
    }

    /// The labels the session held that are no longer among the entries.
    pub fn removed(&self) -> &[String] {
        &self.0.stage.removed
    }

    pub(crate) fn resumed(data: SessionData) -> Self {
        Session(State {
            data,
            stage: Reindexing {
                changed: Vec::new(),
                removed: Vec::new(),
                pending: FxHashMap::default(),
            },
        })
    }

    pub(crate) fn grouped(self) -> Session<Grouped> {
        Session(self.0.transition(Grouped))
    }

    /// Adds the group of trees built from the input `label` with their own
    /// edges, which number them from 0.
    pub fn push(&mut self, label: &str, trees: Vec<Tree>, edges: Vec<Edge>) {
        if let Some(print) = self.0.stage.pending.get(label).copied() {
            self.fingerprints.insert(label.to_string(), print);
        }
        let ti = u32::try_from(self.trees.len()).expect("tree index exceeds u32");
        self.trees.extend(trees);
        self.own.extend(edges.into_iter().map(|e| Edge {
            from_tree: Id::new(e.from_tree.get() + ti),
            to_tree: Id::new(e.to_tree.get() + ti),
            ..e
        }));
    }

    /// Keeps the trees whose label `keep` accepts and the per-tree edges
    /// between them.
    fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        self.fingerprints.retain(|label, _| keep(label));
        let mut to: Vec<Option<Id<Tree>>> = Vec::with_capacity(self.trees.len());
        let mut next = 0u32;
        for tree in &self.trees {
            to.push(keep(&tree.label).then(|| {
                next += 1;
                Id::new(next - 1)
            }));
        }
        self.trees.retain(|tree| keep(&tree.label));
        self.group.clear();
        self.own = std::mem::take(&mut self.own)
            .into_iter()
            .filter_map(|e| {
                Some(Edge {
                    from_tree: to[e.from_fi()]?,
                    to_tree: to[e.to_fi()]?,
                    ..e
                })
            })
            .collect();
    }
}

impl Session<Grouped> {
    /// Ends the reindex.
    pub fn indexed(self) -> Session {
        Session(self.0.transition(Indexed))
    }
}

impl Session {
    /// Writes the blocks and then the index `name`, carrying the client's
    /// own bytes. With `touched`, the trees that changed since the session
    /// was read from index `since`, a block holding none of them and the same
    /// trees as before is kept without being encoded.
    pub fn write(
        &self,
        engine: &Engine,
        store: &dyn Store,
        name: &str,
        since: &str,
        touched: Option<&FxHashSet<Id<Tree>>>,
        client: &[u8],
    ) -> io::Result<()> {
        let buckets = self
            .trees
            .len()
            .div_ceil(TREES_PER_BLOCK)
            .max(1)
            .next_power_of_two() as u32;
        let kept = match touched {
            Some(touched) => self.unchanged_blocks(store, since, buckets, touched),
            None => FxHashMap::default(),
        };
        let blocks: Vec<(u32, String)> = self
            .buckets(buckets)
            .into_par_iter()
            .map(|(bucket, trees)| match kept.get(&bucket) {
                Some(name) => Ok((bucket, name.clone())),
                None => Ok((bucket, self.put_block(store, &trees)?)),
            })
            .collect::<io::Result<_>>()?;
        let index = Index {
            labels: self.trees.iter().map(|tree| tree.label.clone()).collect(),
            fingerprints: self
                .fingerprints
                .iter()
                .map(|(l, &f)| (l.clone(), f))
                .collect(),
            buckets,
            blocks,
        };
        let shared = Shared {
            symbols: SymbolsSnapshot::from(&engine.symbols),
            client: client.to_vec(),
        };
        let mut out = zstd::Encoder::new(Vec::new(), 3)?;
        out.write_all(&SNAPSHOT_VERSION.to_le_bytes())?;
        out.write_all(&engine.program_hash.to_le_bytes())?;
        write_frame(&mut out, &index)?;
        write_frame(&mut out, &shared)?;
        store.put(name, &out.finish()?)
    }

    /// Removes the blocks that none of the indexes `live` refers to.
    pub fn sweep(store: &dyn Store, live: &[&str]) -> io::Result<()> {
        let mut referenced = FxHashSet::default();
        for name in live {
            referenced.extend(
                Opened::index(store, name)?
                    .1
                    .blocks
                    .into_iter()
                    .map(|(_, b)| b),
            );
        }
        for block in store.blocks()? {
            if !referenced.contains(&block) {
                store.remove(&block)?;
            }
        }
        Ok(())
    }

    /// The labels of index `name`, in tree order, without reading its blocks.
    pub fn labels(store: &dyn Store, name: &str) -> io::Result<Vec<String>> {
        Ok(Opened::index(store, name)?.1.labels)
    }
}

impl SessionData {
    /// The blocks of index `since` that still hold exactly the same trees,
    /// none of them touched, by bucket.
    fn unchanged_blocks(
        &self,
        store: &dyn Store,
        since: &str,
        buckets: u32,
        touched: &FxHashSet<Id<Tree>>,
    ) -> FxHashMap<u32, String> {
        let Ok((_, previous, _)) = Opened::index(store, since) else {
            return FxHashMap::default();
        };
        if previous.buckets != buckets {
            return FxHashMap::default();
        }
        let before: FxHashSet<&str> = previous.labels.iter().map(String::as_str).collect();
        let now: FxHashSet<&str> = self.trees.iter().map(|tree| tree.label.as_str()).collect();
        let changed: FxHashSet<u32> = touched
            .iter()
            .map(|&ti| self.trees[ti.index()].label.as_str())
            .chain(before.symmetric_difference(&now).copied())
            .map(|label| bucket(label, buckets))
            .collect();
        previous
            .blocks
            .into_iter()
            .filter(|(b, _)| !changed.contains(b))
            .collect()
    }

    /// The tree indices of each non-empty bucket.
    fn buckets(&self, buckets: u32) -> Vec<(u32, Vec<Id<Tree>>)> {
        let mut blocks: FxHashMap<u32, Vec<Id<Tree>>> = FxHashMap::default();
        for (ti, tree) in self.trees.iter().enumerate() {
            let ti = Id::new(u32::try_from(ti).expect("tree index exceeds u32"));
            blocks
                .entry(bucket(&tree.label, buckets))
                .or_default()
                .push(ti);
        }
        blocks.into_iter().collect()
    }

    fn put_block(&self, store: &dyn Store, trees: &[Id<Tree>]) -> io::Result<String> {
        let bytes = rkyv::to_bytes::<Error>(&self.block(trees)).map_err(io::Error::other)?;
        let name = format!("{BLOCK}{:032x}", twox_hash::XxHash3_128::oneshot(&bytes));
        if !store.has(&name) {
            store.put(&name, &zstd::encode_all(&bytes[..], 3)?)?;
        }
        Ok(name)
    }

    fn block(&self, trees: &[Id<Tree>]) -> Block {
        let label = |ti: &Id<Tree>| {
            let tree = &self.trees[ti.index()];
            (tree.label.as_str(), tree.mount.map_or(0, |m| m.pos))
        };
        let mut trees = trees.to_vec();
        trees.sort_unstable_by_key(label);
        let members: FxHashSet<Id<Tree>> = trees.iter().copied().collect();
        let by_tree = |edges: &[Edge]| {
            let mut out: FxHashMap<Id<Tree>, Vec<Edge>> = FxHashMap::default();
            for edge in edges.iter().filter(|e| members.contains(&e.from_tree)) {
                out.entry(edge.from_tree).or_default().push(*edge);
            }
            out
        };
        let (mut own, mut group) = (by_tree(&self.own), by_tree(&self.group));
        let mut stored: Vec<StoredTree> = trees
            .iter()
            .map(|&ti| StoredTree {
                tree: TreeSnapshot::from(&*self.trees[ti.index()]),
                edges: own.remove(&ti).unwrap_or_default(),
                group: group.remove(&ti).unwrap_or_default(),
            })
            .collect();
        let mut paths: Vec<Id<Tree>> = trees
            .iter()
            .copied()
            .chain(stored.iter().flat_map(references))
            .collect();
        paths.sort_unstable_by_key(label);
        paths.dedup();
        let local: FxHashMap<Id<Tree>, Id<Tree>> = paths
            .iter()
            .enumerate()
            .map(|(i, &ti)| {
                (
                    ti,
                    Id::new(u32::try_from(i).expect("block index exceeds u32")),
                )
            })
            .collect();
        for tree in &mut stored {
            renumber(tree, |ti| local.get(&ti).copied())
                .expect("a block's paths hold every tree it refers to");
        }
        Block {
            paths: paths
                .iter()
                .map(|ti| {
                    let (path, pos) = label(ti);
                    (path.to_string(), pos)
                })
                .collect(),
            trees: stored,
        }
    }
}

/// An index read from a store: the interner the engine that reads its
/// blocks must be built over, and the client's own bytes.
pub struct Opened {
    pub symbols: Symbols,
    pub client: Vec<u8>,
    program_hash: u64,
    index: Index,
}

impl Opened {
    pub fn open(store: &dyn Store, name: &str) -> io::Result<Self> {
        let (mut input, index, program_hash) = Self::index(store, name)?;
        let shared: Shared = read_frame(&mut input, &mut rkyv::util::AlignedVec::new())?;
        Ok(Self {
            symbols: Symbols::from(shared.symbols),
            client: shared.client,
            program_hash,
            index,
        })
    }

    fn index(store: &dyn Store, name: &str) -> io::Result<(Decoder, Index, u64)> {
        let mut input = zstd::Decoder::new(io::Cursor::new(store.get(name)?))?;
        let mut version = [0u8; 4];
        input
            .read_exact(&mut version)
            .map_err(|_| invalid("snapshot is too short to carry a version"))?;
        let version = u32::from_le_bytes(version);
        if version != SNAPSHOT_VERSION {
            return Err(invalid(format!(
                "snapshot format v{version}; this build reads v{SNAPSHOT_VERSION}"
            )));
        }
        let mut hash = [0u8; 8];
        input.read_exact(&mut hash)?;
        let index = read_frame(&mut input, &mut rkyv::util::AlignedVec::new())?;
        Ok((input, index, u64::from_le_bytes(hash)))
    }

    /// The session, its blocks read through `engine`, which must run the
    /// program that wrote it.
    pub fn read(self, store: &dyn Store, engine: &Engine) -> io::Result<Session> {
        if self.program_hash != engine.program_hash {
            return Err(invalid("snapshot was written by a different rule program"));
        }
        let index = self.index;
        let mut position: FxHashMap<(&str, u32), Id<Tree>> = FxHashMap::default();
        let mut pos = 0;
        for (ti, label) in index.labels.iter().enumerate() {
            pos = match ti > 0 && index.labels[ti - 1] == *label {
                true => pos + 1,
                false => 0,
            };
            let ti = Id::new(u32::try_from(ti).expect("tree index exceeds u32"));
            position.insert((label.as_str(), pos), ti);
        }
        let blocks: Vec<Block> = index
            .blocks
            .par_iter()
            .map(|(_, name)| read_block(store, name))
            .collect::<io::Result<_>>()?;
        let mut stored: Vec<Option<StoredTree>> = (0..index.labels.len()).map(|_| None).collect();
        for block in blocks {
            let global: Vec<Id<Tree>> = block
                .paths
                .iter()
                .map(|(label, pos)| {
                    position
                        .get(&(label.as_str(), *pos))
                        .copied()
                        .ok_or_else(|| {
                            invalid(format!(
                                "snapshot block names {label}, which the index does not list"
                            ))
                        })
                })
                .collect::<io::Result<_>>()?;
            for mut tree in block.trees {
                renumber(&mut tree, |local| global.get(local.index()).copied()).ok_or_else(
                    || {
                        invalid(format!(
                            "snapshot block for {} refers past its paths",
                            tree.tree.label
                        ))
                    },
                )?;
                let key = (
                    tree.tree.label.as_str(),
                    tree.tree.mount.map_or(0, |m| m.pos),
                );
                let ti = *position.get(&key).ok_or_else(|| {
                    invalid(format!(
                        "snapshot block holds {}, which the index does not list",
                        tree.tree.label
                    ))
                })?;
                stored[ti.index()] = Some(tree);
            }
        }
        let mut session = SessionData {
            fingerprints: index.fingerprints.into_iter().collect(),
            ..SessionData::default()
        };
        for (tree, label) in stored.into_iter().zip(&index.labels) {
            let tree = tree.ok_or_else(|| invalid(format!("snapshot has no block for {label}")))?;
            session.trees.push(tree.tree.into());
            session.own.extend(tree.edges);
            session.group.extend(tree.group);
        }
        Ok(Session(State {
            data: session,
            stage: Indexed,
        }))
    }
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct InternerSnapshot {
    names: Vec<String>,
}

impl From<&Interner> for InternerSnapshot {
    fn from(i: &Interner) -> Self {
        InternerSnapshot { names: i.names() }
    }
}

impl From<InternerSnapshot> for Interner {
    fn from(s: InternerSnapshot) -> Self {
        let i = Interner::default();
        for name in &s.names {
            i.intern(name);
        }
        i
    }
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct SymbolsSnapshot {
    kinds: InternerSnapshot,
    fields: InternerSnapshot,
    syms: InternerSnapshot,
    edges: InternerSnapshot,
}

impl From<&Symbols> for SymbolsSnapshot {
    fn from(l: &Symbols) -> Self {
        SymbolsSnapshot {
            kinds: InternerSnapshot::from(&l.kinds),
            fields: InternerSnapshot::from(&l.fields),
            syms: InternerSnapshot::from(&l.syms),
            edges: InternerSnapshot::from(&l.edges),
        }
    }
}

impl From<SymbolsSnapshot> for Symbols {
    fn from(s: SymbolsSnapshot) -> Self {
        Symbols {
            kinds: Interner::from(s.kinds),
            fields: Interner::from(s.fields),
            syms: Interner::from(s.syms),
            edges: Interner::from(s.edges),
            ..Symbols::default()
        }
    }
}

const NONE: Id<Node> = Id::new(u32::MAX);

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct SnapshotNode {
    id: Id<Node>,
    node: Node,
    parent: Id<Node>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct TreeSnapshot {
    nodes: Vec<SnapshotNode>,
    label: String,
    tags: Vec<(Id<Node>, Vec<Tag>)>,
    mount: Option<Mount>,
    mounts: Vec<(Id<Node>, u32)>,
}

impl From<&TreeData> for TreeSnapshot {
    fn from(tree: &TreeData) -> Self {
        let mut nodes = Vec::with_capacity(tree.node_count() as usize);
        for id in tree.root().subtree() {
            nodes.push(SnapshotNode {
                id: id.index(),
                node: *id.node(),
                parent: id.parent().map_or(NONE, |p| p.index()),
            });
        }
        let mut tags: Vec<(Id<Node>, Vec<Tag>)> = tree
            .tags
            .iter()
            .map(|(&node, tags)| (node, tags.to_vec()))
            .collect();
        tags.sort_unstable_by_key(|(node, _)| *node);
        Self {
            nodes,
            label: tree.label.clone(),
            tags,
            mount: tree.mount,
            mounts: tree.mounts.clone(),
        }
    }
}

impl From<TreeSnapshot> for Tree {
    fn from(snap: TreeSnapshot) -> Self {
        if snap.nodes.is_empty() {
            return Tree::new(Node::default()).freeze();
        }
        let (mount, mounts) = (snap.mount, snap.mounts);
        let slots = snap
            .nodes
            .iter()
            .map(|node| node.id.index())
            .max()
            .unwrap_or(0)
            + 1;
        let root = snap.nodes[0].id;
        let stored = snap
            .nodes
            .into_iter()
            .map(|sn| (sn.id, sn.node, sn.parent))
            .collect();
        let tags = snap
            .tags
            .into_iter()
            .map(|(node, tags)| (node, SmallVec::from_vec(tags)))
            .collect();
        Tree::restore(snap.label, slots, root, stored, tags, (mount, mounts))
    }
}

/// One tree as a block stores it. Every tree it refers to, itself
/// included, is an index into the block's `paths`, so the block does not
/// change when other trees move in the tree list.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct StoredTree {
    tree: TreeSnapshot,
    edges: Vec<Edge>,
    group: Vec<Edge>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Block {
    /// Each tree as its label and its position in its group.
    paths: Vec<(String, u32)>,
    trees: Vec<StoredTree>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Index {
    labels: Vec<String>,
    fingerprints: Vec<(String, Fingerprint)>,
    buckets: u32,
    blocks: Vec<(u32, String)>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Shared {
    symbols: SymbolsSnapshot,
    client: Vec<u8>,
}

type Error = rkyv::rancor::BoxedError;

type Decoder = zstd::Decoder<'static, io::BufReader<io::Cursor<Vec<u8>>>>;

fn write_frame<T>(out: &mut impl Write, value: &T) -> io::Result<()>
where
    T: for<'a> rkyv::Serialize<
            rkyv::api::high::HighSerializer<
                rkyv::util::AlignedVec,
                rkyv::ser::allocator::ArenaHandle<'a>,
                Error,
            >,
        >,
{
    let bytes = rkyv::to_bytes::<Error>(value).map_err(io::Error::other)?;
    out.write_all(&(bytes.len() as u64).to_le_bytes())?;
    out.write_all(&bytes)
}

fn read_frame<T>(input: &mut impl Read, buf: &mut rkyv::util::AlignedVec) -> io::Result<T>
where
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, Error>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<Error>>,
{
    let mut len = [0u8; 8];
    input.read_exact(&mut len)?;
    buf.clear();
    buf.resize(u64::from_le_bytes(len) as usize, 0);
    input.read_exact(buf)?;
    rkyv::from_bytes::<T, Error>(buf).map_err(io::Error::other)
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn bucket(label: &str, buckets: u32) -> u32 {
    (twox_hash::XxHash3_64::oneshot(label.as_bytes()) % u64::from(buckets)) as u32
}

fn read_block(store: &dyn Store, name: &str) -> io::Result<Block> {
    let decoded = zstd::decode_all(&store.get(name)?[..])?;
    let mut bytes = rkyv::util::AlignedVec::<16>::new();
    bytes.extend_from_slice(&decoded);
    rkyv::from_bytes::<Block, Error>(&bytes).map_err(io::Error::other)
}

/// Every tree `tree` refers to.
fn references(tree: &StoredTree) -> impl Iterator<Item = Id<Tree>> + '_ {
    tree.edges
        .iter()
        .chain(&tree.group)
        .flat_map(|e| [e.from_tree, e.to_tree])
}

/// Rewrites every tree reference in `tree` through `to`; `None` when `to`
/// has no number for one of them.
fn renumber(tree: &mut StoredTree, to: impl Fn(Id<Tree>) -> Option<Id<Tree>>) -> Option<()> {
    for edge in tree.edges.iter_mut().chain(&mut tree.group) {
        edge.from_tree = to(edge.from_tree)?;
        edge.to_tree = to(edge.to_tree)?;
    }
    Some(())
}
