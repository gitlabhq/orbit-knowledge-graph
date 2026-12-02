use std::io::{self, Write};

use rkyv::rancor::BoxedError;
use rkyv::util::AlignedVec;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::error::Error;
use crate::base::id::Id;
use crate::program::counters::Counters;
use crate::program::image::Image;
use crate::program::out::Row;
use crate::run::Engine;
use crate::run::reindex::RunData;
use crate::run::report::Report;
use crate::sentinel::config::Position;
use crate::sentinel::schedule::Scheduler;
use crate::sentinel::{Axis, Meter, Stop};
use crate::session::{Pending, Session, Store};
use crate::tree::symbols::{Interner, Symbols};
use crate::tree::{Edge, Set, Tree, TreeData};

pub(crate) const BLOCK: &str = "block/";

const VERSION: u32 = 31;

const TREES_PER_BLOCK: usize = 64;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Snapshot {
    program: u64,
    session: Session,
    symbols: [Vec<String>; 3],
    labels: Vec<String>,
    blocks: Vec<(u32, String)>,
    paused: Option<Paused>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub(crate) struct Paused {
    at: Position,
    from: (u64, u64),
    sets: Vec<(bool, Vec<TreeData>)>,
    rows: Vec<Row>,
    kills: Vec<(String, String, Axis, u64, u64)>,
    cuts: Vec<(String, String, u64, u64)>,
    counters: Counters,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Block {
    paths: Vec<(String, u32)>,
    trees: Vec<(TreeData, Vec<Edge>, Vec<Edge>)>,
}

impl Snapshot {
    pub fn to_bytes(&self) -> io::Result<Vec<u8>> {
        let bytes = rkyv::to_bytes::<BoxedError>(self).map_err(io::Error::other)?;
        let mut out = zstd::Encoder::new(Vec::new(), 3)?;
        out.write_all(&VERSION.to_le_bytes())?;
        out.write_all(&bytes)?;
        out.finish()
    }

    pub fn from_bytes(bytes: &[u8]) -> io::Result<Self> {
        let decoded = zstd::decode_all(bytes)?;
        let (version, body) = decoded
            .split_first_chunk::<4>()
            .ok_or_else(|| invalid("snapshot is too short to carry a version".into()))?;
        let version = u32::from_le_bytes(*version);
        if version != VERSION {
            return Err(invalid(format!(
                "snapshot format v{version}; this build reads v{VERSION}"
            )));
        }
        rkyv::from_bytes::<Self, BoxedError>(&aligned(body)).map_err(io::Error::other)
    }

    pub fn at(&self) -> Option<&Position> {
        self.paused.as_ref().map(|paused| &paused.at)
    }

    pub fn group_edges(&self) -> usize {
        self.paused.as_ref().map_or(0, |paused| {
            let own = &self.session.own[paused.from.0 as usize..];
            let kept = own
                .iter()
                .chain(&self.session.group[paused.from.1 as usize..]);
            kept.collect::<std::collections::HashSet<_>>().len()
        })
    }

    pub fn run(self, engine: &Engine, limits: &Meter) -> Result<(Session, Report), Error> {
        let Some(paused) = self.paused else {
            return Err(Error::new(
                "snapshot_not_paused",
                "the snapshot holds no paused run",
            ));
        };
        if self.program != engine.image.program_hash {
            return Err(Error::new(
                "checkpoint_program_mismatch",
                "a checkpoint resumes only the program that kept it",
            ));
        }
        let sets = paused
            .sets
            .into_iter()
            .map(|(building, trees)| {
                let trees = trees.into_iter().map(Tree::from_data);
                match building {
                    true => Set::Building(trees.collect()),
                    false => Set::frozen(trees.map(Tree::freeze).collect()),
                }
            })
            .collect();
        let done = Report {
            rows: paused.rows,
            kills: paused
                .kills
                .into_iter()
                .map(|(label, path, axis, spent, limit)| {
                    Stop::new(label, &path, axis, spent, limit)
                })
                .collect(),
            cuts: paused
                .cuts
                .into_iter()
                .map(|(label, path, spent, limit)| Stop::cut(label, &path, spent, limit))
                .collect(),
            counters: paused.counters,
            ..Report::default()
        };
        let from = (paused.from.0 as usize, paused.from.1 as usize);
        let data = RunData {
            sets,
            session: self.session,
            done,
        };
        engine.resume_phases(data, paused.at, from, limits)
    }

    pub(crate) fn paused(
        engine: &Engine,
        at: Position,
        from: (usize, usize),
        data: &RunData,
    ) -> Self {
        let session = &data.session;
        let done = &data.done;
        Self {
            program: engine.image.program_hash,
            session: Session {
                own: session.own.clone(),
                group: session.group.clone(),
                fingerprints: session.fingerprints.clone(),
                texts: session.texts.clone(),
                ..Session::default()
            },
            symbols: Default::default(),
            labels: Vec::new(),
            blocks: Vec::new(),
            paused: Some(Paused {
                at,
                from: (from.0 as u64, from.1 as u64),
                sets: data
                    .sets
                    .iter()
                    .map(|set| match set {
                        Set::Frozen { trees, .. } => {
                            (false, trees.iter().map(|t| (**t).clone()).collect())
                        }
                        Set::Building(trees) => {
                            (true, trees.iter().map(|t| (**t).clone()).collect())
                        }
                    })
                    .collect(),
                rows: done.rows.clone(),
                kills: done
                    .kills
                    .iter()
                    .map(|k| {
                        (
                            k.label.to_string(),
                            k.path.clone(),
                            k.axis,
                            k.spent,
                            k.limit,
                        )
                    })
                    .collect(),
                cuts: done
                    .cuts
                    .iter()
                    .map(|c| (c.label.to_string(), c.path.clone(), c.spent, c.limit))
                    .collect(),
                counters: done.counters.clone(),
            }),
        }
    }

    fn read(store: &dyn Store) -> io::Result<Self> {
        Self::from_bytes(&store.get(store.name())?)
    }
}

impl Session {
    pub fn save<S: Store>(&self, engine: &Engine, store: S) -> io::Result<Pending<S>> {
        let image = &engine.image;
        let buckets = buckets(self.trees.len());
        let kept = self.kept_blocks(&store, buckets);
        let blocks = Scheduler::ambient()
            .map(self.buckets(buckets), |(bucket, trees)| {
                match kept.get(&bucket) {
                    Some(name) => Ok((bucket, name.clone())),
                    None => Ok((bucket, self.put_block(&store, &trees)?)),
                }
            })
            .into_iter()
            .collect::<io::Result<_>>()?;
        let symbols = &image.symbols;
        let snapshot = Snapshot {
            program: image.program_hash,
            session: Session {
                fingerprints: self.fingerprints.clone(),
                texts: self.texts.clone(),
                ..Session::default()
            },
            symbols: [
                symbols.kinds.names(),
                symbols.fields.names(),
                symbols.syms.names(),
            ],
            labels: self.trees.iter().map(|tree| tree.label.clone()).collect(),
            blocks,
            paused: None,
        };
        Ok(Pending {
            index: snapshot.to_bytes()?,
            store,
        })
    }

    pub fn labels(store: &dyn Store) -> io::Result<Vec<String>> {
        Ok(Snapshot::read(store)?.labels)
    }

    pub(crate) fn symbols(store: &dyn Store) -> io::Result<Symbols> {
        let [kinds, fields, syms] = Snapshot::read(store)?.symbols;
        Ok(Symbols {
            kinds: interner(&kinds),
            fields: interner(&fields),
            syms: interner(&syms),
            ..Symbols::default()
        })
    }

    pub(crate) fn open(store: &dyn Store, image: &Image) -> io::Result<Self> {
        let snapshot = Snapshot::read(store)?;
        if snapshot.program != image.program_hash {
            return Err(invalid(
                "snapshot was written by a different rule program".into(),
            ));
        }
        let labels = &snapshot.labels;
        let mut position: FxHashMap<(&str, u32), Id<Tree>> = FxHashMap::default();
        let mut pos = 0;
        for (ti, label) in labels.iter().enumerate() {
            pos = match ti > 0 && labels[ti - 1] == *label {
                true => pos + 1,
                false => 0,
            };
            let ti = Id::new(u32::try_from(ti).expect("tree index exceeds u32"));
            position.insert((label.as_str(), pos), ti);
        }
        let blocks: Vec<Block> = Scheduler::ambient()
            .map(snapshot.blocks.iter().collect(), |(_, name)| {
                let bytes = zstd::decode_all(&store.get(name)?[..])?;
                rkyv::from_bytes::<Block, BoxedError>(&aligned(&bytes)).map_err(io::Error::other)
            })
            .into_iter()
            .collect::<io::Result<_>>()?;
        let mut stored: Vec<Option<(TreeData, Vec<Edge>, Vec<Edge>)>> =
            (0..labels.len()).map(|_| None).collect();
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
                            tree.0.label
                        ))
                    },
                )?;
                let key = (tree.0.label.as_str(), tree.0.mount.map_or(0, |m| m.pos));
                let ti = *position.get(&key).ok_or_else(|| {
                    invalid(format!(
                        "snapshot block holds {}, which the index does not list",
                        tree.0.label
                    ))
                })?;
                stored[ti.index()] = Some(tree);
            }
        }
        let mut session = Session {
            fingerprints: snapshot.session.fingerprints,
            texts: snapshot.session.texts,
            ..Session::default()
        };
        for (tree, label) in stored.into_iter().zip(labels) {
            let (tree, own, group) =
                tree.ok_or_else(|| invalid(format!("snapshot has no block for {label}")))?;
            session.trees.push(Tree::from_data(tree).freeze());
            session.own.extend(own);
            session.group.extend(group);
        }
        Ok(session)
    }

    fn kept_blocks(&self, store: &dyn Store, buckets: u32) -> FxHashMap<u32, String> {
        let Ok(previous) = Snapshot::read(store) else {
            return FxHashMap::default();
        };
        if self::buckets(previous.labels.len()) != buckets {
            return FxHashMap::default();
        }
        let before: FxHashSet<&str> = previous.labels.iter().map(String::as_str).collect();
        let now: FxHashSet<&str> = self.trees.iter().map(|tree| tree.label.as_str()).collect();
        let changed: FxHashSet<u32> = self
            .touched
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
        let bytes = rkyv::to_bytes::<BoxedError>(&self.block(trees)).map_err(io::Error::other)?;
        let name = format!("{BLOCK}{:032x}", twox_hash::XxHash3_128::oneshot(&bytes));
        store.put(&name, &zstd::encode_all(&bytes[..], 3)?)?;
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
        let mut stored: Vec<(TreeData, Vec<Edge>, Vec<Edge>)> = trees
            .iter()
            .map(|&ti| {
                (
                    (*self.trees[ti.index()]).clone(),
                    own.remove(&ti).unwrap_or_default(),
                    group.remove(&ti).unwrap_or_default(),
                )
            })
            .collect();
        let mut paths: Vec<Id<Tree>> = trees
            .iter()
            .copied()
            .chain(
                stored
                    .iter()
                    .flat_map(|(_, own, group)| own.iter().chain(group))
                    .flat_map(|e| [e.from_tree, e.to_tree]),
            )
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

pub(crate) fn sweep(store: &dyn Store) -> io::Result<()> {
    let live: FxHashSet<String> = match Snapshot::read(store) {
        Ok(snapshot) => snapshot.blocks.into_iter().map(|(_, b)| b).collect(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => FxHashSet::default(),
        Err(e) => return Err(e),
    };
    for block in store.list()? {
        if !live.contains(&block) {
            store.remove(&block)?;
        }
    }
    Ok(())
}

fn buckets(trees: usize) -> u32 {
    trees.div_ceil(TREES_PER_BLOCK).max(1).next_power_of_two() as u32
}

fn bucket(label: &str, buckets: u32) -> u32 {
    (twox_hash::XxHash3_64::oneshot(label.as_bytes()) % u64::from(buckets)) as u32
}

fn aligned(bytes: &[u8]) -> AlignedVec<16> {
    let mut out = AlignedVec::new();
    out.extend_from_slice(bytes);
    out
}

fn interner<K: Copy + Default + TryFrom<u32> + Into<u32>>(names: &[String]) -> Interner<K> {
    let interner = Interner::default();
    for name in names {
        interner.intern(name);
    }
    interner
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn renumber(
    (_, own, group): &mut (TreeData, Vec<Edge>, Vec<Edge>),
    to: impl Fn(Id<Tree>) -> Option<Id<Tree>>,
) -> Option<()> {
    for edge in own.iter_mut().chain(group) {
        edge.from_tree = to(edge.from_tree)?;
        edge.to_tree = to(edge.to_tree)?;
    }
    Some(())
}
