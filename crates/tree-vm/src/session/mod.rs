pub(crate) mod dir;
pub use dir::DirStore;

use std::io::{self, Read, Write};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::base::state::{Stage, State};
use crate::program::image::Image;
use crate::sentinel::schedule::Scheduler;
use crate::tree::edge::EdgeKind;
use crate::tree::symbols::{Interner, Symbols, Vocab};
use crate::tree::value::Loc;
use crate::tree::{Edge, Mount, Node, NodeSpec, Tag, Tree, TreeData, Trees};

pub(crate) const SNAPSHOT_VERSION: u32 = 30;

const TREES_PER_BLOCK: usize = 64;

pub trait Store: Sync {
    fn name(&self) -> &str;
    fn get(&self, name: &str) -> io::Result<Vec<u8>>;
    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()>;
    fn has(&self, name: &str) -> bool;
    fn remove(&self, name: &str) -> io::Result<()>;
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    fn blocks(&self) -> io::Result<Vec<String>>;
}

pub const BLOCK: &str = "block/";

pub(crate) fn staged(name: &str) -> String {
    format!("{name}.pending")
}

pub struct Pending<S: Store> {
    store: S,
    committed: bool,
}

impl<S: Store> Pending<S> {
    pub(crate) fn staged(image: &Image, session: &Session, store: S) -> io::Result<Self> {
        session.write(image, &store, &staged(store.name()))?;
        Ok(Self {
            store,
            committed: false,
        })
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn commit(mut self) -> io::Result<()> {
        let live = self.store.name();
        self.store.rename(&staged(live), live)?;
        self.committed = true;
        Session::sweep(&self.store, &[live])
    }
}

impl<S: Store> Drop for Pending<S> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let live = self.store.name();
        let _ = self.store.remove(&staged(live));
        let _ = match self.store.has(live) {
            true => Session::sweep(&self.store, &[live]),
            false => Session::sweep(&self.store, &[]),
        };
    }
}

#[derive(
    Clone,
    Copy,
    Debug,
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

#[derive(Default)]
pub struct SessionData {
    pub(crate) trees: Vec<Tree>,
    pub(crate) own: Vec<Edge>,
    pub(crate) group: Vec<Edge>,
    pub(crate) fingerprints: FxHashMap<String, Fingerprint>,
    pub(crate) sets: Vec<Vec<Tree>>,
    pub(crate) input: usize,
    pub(crate) texts: Vec<(String, String)>,
    pub(crate) touched: FxHashSet<String>,
}

pub struct Session<S: Stage = Indexed>(State<SessionData, S>);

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
        vocab
            .edge_attributes()
            .enumerate()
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

#[derive(Default)]
pub struct Indexed;

pub struct Reindexing {
    changed: Vec<String>,
    removed: Vec<String>,
    pending: FxHashMap<String, Fingerprint>,
}

impl Stage for Indexed {
    type Write = std::convert::Infallible;
    const NAME: &'static str = "indexed";
}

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

impl<S: Stage> Session<S> {
    pub fn len(&self) -> usize {
        self.trees.len()
    }

    pub fn is_empty(&self) -> bool {
        self.trees.is_empty()
    }

    pub fn tree_labels(&self) -> impl Iterator<Item = &str> {
        self.trees.iter().map(|tree| tree.label.as_str())
    }

    pub fn nodes(&self) -> impl Iterator<Item = Node<'_>> {
        self.trees.iter().enumerate().map(|(at, tree)| {
            Node::new(
                Trees::One(tree),
                Id::new(self.offset(self.input) + at as u32),
                tree.root,
            )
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

    pub fn roots(&self) -> impl Iterator<Item = Node<'_>> {
        let sets = self.sets.len().max(self.input + 1);
        let mut ti = 0;
        (0..sets)
            .flat_map(move |set| self.set(set))
            .map(move |tree| {
                ti += 1;
                Node::new(Trees::One(tree), Id::new(ti - 1), tree.root)
            })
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
}

impl SessionData {
    pub(crate) fn edges(&self) -> impl Iterator<Item = &Edge> {
        self.own.iter().chain(&self.group)
    }

    pub(crate) fn linked(&self) -> Vec<String> {
        self.group
            .iter()
            .filter_map(|e| self.trees.get(e.from_fi()))
            .map(|tree| tree.label.clone())
            .collect()
    }
}

impl Session {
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
        let linked = session.linked();
        session.touched.extend(linked);
        session.touched.extend(gone.iter().cloned());
        session.retain(|label| !gone.contains(label));
        session.texts.retain(|(label, _)| !gone.contains(label));
        session
    }
}

impl Session<Reindexing> {
    pub fn changed(&self) -> &[String] {
        &self.0.stage.changed
    }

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
    pub fn indexed(self) -> Session {
        Session(self.0.transition(Indexed))
    }
}

impl Session {
    pub(crate) fn write(&self, image: &Image, store: &dyn Store, name: &str) -> io::Result<()> {
        let since = store.name();
        let buckets = self
            .trees
            .len()
            .div_ceil(TREES_PER_BLOCK)
            .max(1)
            .next_power_of_two() as u32;
        let kept = self.unchanged_blocks(store, since, buckets, &self.touched);
        let blocks: Vec<(u32, String)> = Scheduler::ambient()
            .map(self.buckets(buckets), |(bucket, trees)| {
                match kept.get(&bucket) {
                    Some(name) => Ok((bucket, name.clone())),
                    None => Ok((bucket, self.put_block(store, &trees)?)),
                }
            })
            .into_iter()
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
            symbols: SymbolsSnapshot::from(image),
            texts: self.texts.clone(),
        };
        let mut out = zstd::Encoder::new(Vec::new(), 3)?;
        out.write_all(&SNAPSHOT_VERSION.to_le_bytes())?;
        out.write_all(&image.program_hash.to_le_bytes())?;
        write_frame(&mut out, &index)?;
        write_frame(&mut out, &shared)?;
        store.put(name, &out.finish()?)
    }

    pub(crate) fn sweep(store: &dyn Store, live: &[&str]) -> io::Result<()> {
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

    pub fn labels(store: &dyn Store) -> io::Result<Vec<String>> {
        Ok(Opened::index(store, store.name())?.1.labels)
    }
}

impl SessionData {
    fn unchanged_blocks(
        &self,
        store: &dyn Store,
        since: &str,
        buckets: u32,
        touched: &FxHashSet<String>,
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
            .map(String::as_str)
            .chain(before.symmetric_difference(&now).copied())
            .map(|label| bucket(label, buckets))
            .collect();
        previous
            .blocks
            .into_iter()
            .filter(|(b, _)| !changed.contains(b))
            .collect()
    }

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

pub(crate) struct Opened {
    pub(crate) symbols: Symbols,
    texts: Vec<(String, String)>,
    program_hash: u64,
    index: Index,
}

impl Opened {
    pub(crate) fn open(store: &dyn Store, name: &str) -> io::Result<Self> {
        let (mut input, index, program_hash) = Self::index(store, name)?;
        let shared: Shared = read_frame(&mut input, &mut rkyv::util::AlignedVec::new())?;
        Ok(Self {
            symbols: Symbols::from(shared.symbols),
            texts: shared.texts,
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

    pub(crate) fn read_image(self, store: &dyn Store, image: &Image) -> io::Result<Session> {
        if self.program_hash != image.program_hash {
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
        let blocks: Vec<Block> = Scheduler::ambient()
            .map(index.blocks.iter().collect(), |(_, name)| {
                read_block(store, name)
            })
            .into_iter()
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
            texts: self.texts,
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

impl<K: Copy + Default + TryFrom<u32> + Into<u32>> From<&Interner<K>> for InternerSnapshot {
    fn from(i: &Interner<K>) -> Self {
        InternerSnapshot { names: i.names() }
    }
}

impl<K: Copy + Default + TryFrom<u32> + Into<u32>> From<InternerSnapshot> for Interner<K> {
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

impl From<&Image> for SymbolsSnapshot {
    fn from(image: &Image) -> Self {
        SymbolsSnapshot {
            kinds: InternerSnapshot::from(&image.symbols.kinds),
            fields: InternerSnapshot::from(&image.symbols.fields),
            syms: InternerSnapshot::from(&image.symbols.syms),
            edges: InternerSnapshot::from(&image.declared.edges),
        }
    }
}

impl From<SymbolsSnapshot> for Symbols {
    fn from(s: SymbolsSnapshot) -> Self {
        Symbols {
            kinds: Interner::from(s.kinds),
            fields: Interner::from(s.fields),
            syms: Interner::from(s.syms),
            ..Symbols::default()
        }
    }
}

const NONE: Id<NodeSpec> = Id::new(u32::MAX);

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct SnapshotNode {
    id: Id<NodeSpec>,
    node: NodeSpec,
    parent: Id<NodeSpec>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct TreeSnapshot {
    nodes: Vec<SnapshotNode>,
    slots: u32,
    label: String,
    tags: Vec<(Id<NodeSpec>, Vec<Tag>)>,
    mount: Option<Mount>,
    mounts: Vec<(Id<NodeSpec>, u32)>,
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
        let mut tags: Vec<(Id<NodeSpec>, Vec<Tag>)> = tree
            .tags
            .iter()
            .map(|(&node, tags)| (node, tags.to_vec()))
            .collect();
        tags.sort_unstable_by_key(|(node, _)| *node);
        Self {
            nodes,
            slots: tree.nodes.len() as u32,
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
            return Tree::new(NodeSpec::default()).freeze();
        }
        let (mount, mounts) = (snap.mount, snap.mounts);
        let slots = snap.slots as usize;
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

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct StoredTree {
    tree: TreeSnapshot,
    edges: Vec<Edge>,
    group: Vec<Edge>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Block {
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
    texts: Vec<(String, String)>,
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

fn references(tree: &StoredTree) -> impl Iterator<Item = Id<Tree>> + '_ {
    tree.edges
        .iter()
        .chain(&tree.group)
        .flat_map(|e| [e.from_tree, e.to_tree])
}

fn renumber(tree: &mut StoredTree, to: impl Fn(Id<Tree>) -> Option<Id<Tree>>) -> Option<()> {
    for edge in tree.edges.iter_mut().chain(&mut tree.group) {
        edge.from_tree = to(edge.from_tree)?;
        edge.to_tree = to(edge.to_tree)?;
    }
    Some(())
}
