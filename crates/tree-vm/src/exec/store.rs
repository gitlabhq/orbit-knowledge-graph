use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use std::collections::BTreeMap;

use hashbrown::HashTable;
use rustc_hash::FxBuildHasher;
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::res::{Entries, Of};
use crate::plan::Item;
use crate::program::host::Entry;
use crate::sentinel::Stop;
use crate::tree::graph::{End, Graph};
use crate::tree::value::{Loc, Val, Vals};
use crate::tree::{Edge, GroupIds, NodeSpec};

/// One read: a resource, and where in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Read {
    pub(crate) res: u16,
    pub(crate) at: Pos,
}

/// All of a resource, the partition the reading item runs on, or one position (a slot, an edge end,
/// a round).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Pos {
    All,
    Own,
    Is(u64),
}

/// The kit's resources: a slot's trees as tagged and as shaped, the edge ends, the inputs, their
/// texts, the inputs parsed, failures, rows, memo rounds, a slot's presence, a node's calls, then per tree set its
/// trees and its shape,
/// per edge kind its edges, and per module its state.
pub(crate) const TAG: u16 = 0;
pub(crate) const SHAPE: u16 = 1;
pub(crate) const ENDS: u16 = 2;
pub(crate) const INPUTS: u16 = 3;
pub(crate) const TEXTS: u16 = 4;
pub(crate) const PARSED: u16 = 5;
pub(crate) const FAILURES: u16 = 6;
pub(crate) const ROWS: u16 = 7;
pub(crate) const ROUND: u16 = 8;
pub(crate) const SLOT: u16 = 9;
pub(crate) const NODE: u16 = 10;
pub(crate) const SET: u16 = 16;
pub(crate) const SHAPES: u16 = SET + 64;
pub(crate) const EDGES: u16 = SHAPES + 64;
const STATE: u16 = EDGES + 64;

impl Read {
    pub(crate) fn part(res: u16, at: u32) -> Read {
        Read {
            res,
            at: Pos::Is(u64::from(at)),
        }
    }

    pub(crate) fn whole(res: u16) -> Read {
        Read { res, at: Pos::All }
    }

    pub(crate) fn own(res: u16) -> Read {
        Read { res, at: Pos::Own }
    }

    pub(crate) fn end(e: End) -> Read {
        Read {
            res: ENDS,
            at: Pos::Is(FxBuildHasher.hash_one(e)),
        }
    }

    /// A whole tree set.
    pub(crate) fn set(set: u32) -> Read {
        assert!(set < 64, "a tree set id fits TreeSets");
        Read::whole(SET + set as u16)
    }

    /// A module's state on one slot.
    pub(crate) fn state(module: u8, slot: u32) -> Read {
        Read::part(STATE + u16::from(module), slot)
    }

    /// The memo round a read names.
    pub(crate) fn round(self) -> Option<u32> {
        match self.at {
            Pos::Is(at) if self.res == ROUND => Some(at as u32),
            _ => None,
        }
    }

    /// The tree set whose trees or shape it reads.
    pub(crate) fn tree_set(self) -> Option<u32> {
        (SET..EDGES)
            .contains(&self.res)
            .then(|| u32::from((self.res - SET) % 64))
    }

    pub(crate) fn meets(self, other: Read) -> bool {
        self.res == other.res
            && (self.at == Pos::All || other.at == Pos::All || self.at == other.at)
    }
}

/// A sorted set of reads.
pub(crate) type Reads = SmallVec<[Read; 4]>;

pub(crate) fn add(reads: &mut Reads, read: Read) {
    if let Err(at) = reads.binary_search(&read) {
        reads.insert(at, read);
    }
}

pub(crate) fn merge(reads: &mut Reads, more: &[Read]) {
    more.iter().for_each(|&r| add(reads, r));
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Call(u32, u8, Id<Entry>, SmallVec<[Val; 4]>),
    Index(Of, u32),
    Graph,
    Reader(Item),
    Order(u32),
    Scope(Loc),
    Groups(u32),
}

pub(crate) enum Value {
    Vals(Vals),
    Partial { vals: Vals, entered_again: bool },
    Index(Arc<Entries>),
    Graph(Arc<Graph>),
    Order(Arc<[Id<NodeSpec>]>),
    Scope(Option<Loc>),
    Groups(OnceLock<GroupIds>),
    None,
}

#[derive(Clone, Default)]
pub(crate) struct Effects {
    pub(crate) bytes: Vec<u8>,
    pub(crate) edges: Vec<Edge>,
    pub(crate) cuts: Vec<Stop>,
}

impl Effects {
    pub(crate) fn len(&self) -> [usize; 3] {
        [self.bytes.len(), self.edges.len(), self.cuts.len()]
    }

    pub(crate) fn since(&self, at: [usize; 3]) -> Effects {
        Effects {
            bytes: self.bytes[at[0]..].to_vec(),
            edges: self.edges[at[1]..].to_vec(),
            cuts: self.cuts[at[2]..].to_vec(),
        }
    }

    pub(crate) fn truncate(&mut self, at: [usize; 3]) {
        self.bytes.truncate(at[0]);
        self.edges.truncate(at[1]);
        self.cuts.truncate(at[2]);
    }

    pub(crate) fn extend(&mut self, more: &Effects) {
        self.bytes.extend_from_slice(&more.bytes);
        self.edges.extend_from_slice(&more.edges);
        self.cuts.extend_from_slice(&more.cuts);
    }
}

pub(crate) struct Record {
    pub(crate) value: Value,
    pub(crate) reads: Reads,
    pub(crate) effects: Option<Box<Effects>>,
}

impl Record {
    pub(crate) fn new(value: Value, reads: Reads, effects: Effects) -> Record {
        let empty = effects.len() == [0; 3];
        Record {
            value,
            reads,
            effects: (!empty).then(|| Box::new(effects)),
        }
    }
}

type Row = Box<(Key, Record)>;
type Chunk = Box<[Option<Row>]>;
const CHUNK: usize = 1 << 12;

fn at(rows: &[Chunk], id: u32) -> Option<&(Key, Record)> {
    rows[id as usize / CHUNK][id as usize % CHUNK].as_deref()
}

#[derive(Clone)]
struct Shared(Arc<Row>);

impl PartialEq for Shared {
    fn eq(&self, other: &Shared) -> bool {
        self.0.0 == other.0.0
    }
}

impl Eq for Shared {}

impl std::hash::Hash for Shared {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.0.0.hash(h);
    }
}

impl papaya::Equivalent<Shared> for Key {
    fn equivalent(&self, s: &Shared) -> bool {
        *self == s.0.0
    }
}

type Rows = papaya::HashSet<Shared, FxBuildHasher>;

#[derive(Default)]
pub(crate) struct Table {
    ids: HashTable<u32>,
    rows: Vec<Chunk>,
    next: u32,
    free: Vec<u32>,
    readers: BTreeMap<Read, Vec<u32>>,
    shared: BTreeMap<Read, Vec<Weak<Row>>>,
}

impl Table {
    fn id(&self, k: &Key) -> Option<u32> {
        let same = |&id: &u32| at(&self.rows, id).is_some_and(|(key, _)| key == k);
        self.ids.find(FxBuildHasher.hash_one(k), same).copied()
    }

    fn slot(&mut self, id: u32) -> &mut Option<Row> {
        let chunk = id as usize / CHUNK;
        if chunk == self.rows.len() {
            self.rows.push((0..CHUNK).map(|_| None).collect());
        }
        &mut self.rows[chunk][id as usize % CHUNK]
    }

    pub(crate) fn get(&self, k: &Key) -> Option<&Record> {
        self.id(k)
            .map(|id| &at(&self.rows, id).expect("a live row").1)
    }

    pub(crate) fn get_mut(&mut self, k: &Key) -> Option<&mut Record> {
        let id = self.id(k)?;
        self.slot(id).as_deref_mut().map(|(_, row)| row)
    }

    fn put(&mut self, k: Key, row: Record) {
        let id = match self.id(&k) {
            Some(id) => id,
            None => {
                let id = self.free.pop().unwrap_or_else(|| {
                    self.next += 1;
                    self.next - 1
                });
                let rows = &self.rows;
                let hash = |&id: &u32| FxBuildHasher.hash_one(&at(rows, id).expect("a live row").0);
                self.ids.insert_unique(FxBuildHasher.hash_one(&k), id, hash);
                id
            }
        };
        for &r in &row.reads {
            self.readers.entry(r).or_default().push(id);
        }
        *self.slot(id) = Some(Box::new((k, row)));
    }

    pub(crate) fn remove(&mut self, k: &Key) -> Option<Key> {
        let id = self.id(k)?;
        _ = (self.ids.find_entry(FxBuildHasher.hash_one(k), |&i| i == id)).map(|e| e.remove());
        self.free.push(id);
        self.slot(id).take().map(|row| row.0)
    }

    pub(crate) fn drop(&mut self, delta: &[Read]) -> Vec<Key> {
        let mut gone = Vec::new();
        for r in met(delta, &self.readers) {
            for id in self.readers.remove(&r).into_iter().flatten() {
                let hit = at(&self.rows, id)
                    .filter(|(_, row)| row.reads.binary_search(&r).is_ok())
                    .map(|(k, _)| k.clone());
                if let Some(k) = hit {
                    gone.extend(self.remove(&k));
                }
            }
        }
        gone
    }

    fn drop_shared(&mut self, delta: &[Read], rows: &Rows) -> Vec<Key> {
        let rows = rows.pin();
        let mut gone = Vec::new();
        for r in met(delta, &self.shared) {
            for row in self.shared.remove(&r).into_iter().flatten() {
                let Some(row) = row.upgrade() else { continue };
                if row.1.reads.binary_search(&r).is_ok() && rows.remove(&row.0) {
                    gone.push(row.0.clone());
                }
            }
        }
        gone
    }
}

fn met<V>(delta: &[Read], known: &BTreeMap<Read, V>) -> Vec<Read> {
    let mut delta = delta.to_vec();
    delta.sort_unstable();
    delta.dedup();
    let mut met = Vec::new();
    for &d in &delta {
        match d.at {
            Pos::All => met.extend(
                (known.range(d..))
                    .map(|(r, _)| *r)
                    .take_while(|r| r.res == d.res),
            ),
            _ => met.extend([d, Read::whole(d.res)]),
        }
    }
    met
}

fn shareable(row: &Record) -> bool {
    !matches!(row.value, Value::Partial { .. })
        && !(row.reads.iter()).any(|r| r.res == ROUND || r.res >= STATE || r.at == Pos::Own)
}

pub(crate) struct Store<'a> {
    pool: &'a rayon::ThreadPool,
    rows: Rows,
    tables: Box<[Mutex<Table>]>,
}

impl<'a> Store<'a> {
    pub(crate) fn new(pool: &'a rayon::ThreadPool) -> Self {
        let tables = (0..=pool.current_num_threads())
            .map(|_| Mutex::default())
            .collect();
        Store {
            pool,
            rows: Rows::default(),
            tables,
        }
    }

    pub(crate) fn get<T>(&self, k: &Key, f: impl FnOnce(&Record) -> T) -> Option<T> {
        let mut f = Some(f);
        if let Some(found) = self.open(|t| t.get(k).map(|row| f.take().expect("unused")(row))) {
            return Some(found);
        }
        let rows = self.rows.pin();
        rows.get(k).map(|row| f.take().expect("unused")(&row.0.1))
    }

    pub(crate) fn put(&self, k: Key, row: Record) {
        if !shareable(&row) {
            return self.open(|t| t.put(k, row));
        }
        let row = Arc::new(Box::new((k, row)));
        self.open(|t| {
            for &r in &row.1.reads {
                t.shared.entry(r).or_default().push(Arc::downgrade(&row));
            }
        });
        self.rows.pin().insert(Shared(row));
    }

    /// Runs `f` on the calling thread's own rows: those that only its open item may read.
    pub(crate) fn open<T>(&self, f: impl FnOnce(&mut Table) -> T) -> T {
        let own = (self.pool.current_thread_index()).unwrap_or(self.tables.len() - 1);
        f(&mut self.tables[own].lock().expect("unpoisoned"))
    }

    /// Drops the calling thread's rows that read slot `s`: its trees, its shape, or a module's state on it.
    pub(crate) fn drop_slot(&self, s: u32, modules: usize) {
        let mut delta = vec![Read::part(TAG, s), Read::part(SHAPE, s)];
        delta.extend((0..modules).map(|m| Read::state(m as u8, s)));
        self.drop_now(&delta);
    }

    /// Drops the rows the calling thread put that read `delta`.
    pub(crate) fn drop_now(&self, delta: &[Read]) {
        self.open(|t| {
            t.drop(delta);
            t.drop_shared(delta, &self.rows);
        });
    }

    pub(crate) fn drop(&mut self, delta: &[Read]) -> Vec<Key> {
        use rayon::prelude::*;
        let (tables, rows) = (&mut self.tables, &self.rows);
        let gone = self.pool.install(|| {
            (tables.par_iter_mut())
                .flat_map_iter(|t| {
                    let t = t.get_mut().expect("unpoisoned");
                    let mut gone = t.drop(delta);
                    gone.extend(t.drop_shared(delta, rows));
                    t.shared.retain(|_, rows| {
                        rows.retain(|row| row.strong_count() > 0);
                        !rows.is_empty()
                    });
                    gone
                })
                .collect::<rustc_hash::FxHashSet<Key>>()
        });
        gone.into_iter().collect()
    }
}
