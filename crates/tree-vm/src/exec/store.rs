use std::any::Any;
use std::cell::{Cell, OnceCell};
use std::collections::VecDeque;
use std::sync::OnceLock;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::plan::{At, Body, Plan, Resource};
use crate::program::counters::Counts;
use crate::program::host::Entry;
use crate::program::out::Row;
use crate::program::{Key, Scratch};
use crate::tree::edit::Edit;
use crate::tree::graph::End;
use crate::tree::symbols::TreeSet;
use crate::tree::value::{Loc, Vals};
use crate::tree::{Edge, GroupIds, NodeSpec};

pub(crate) type Piece = FxHashMap<((u32, Id<NodeSpec>), u32), Vec<(u32, Id<NodeSpec>)>>;
/// Locations hold the tree's index within its set, since sets sit at different offsets per task.
pub(crate) type SetIndex = FxHashMap<u32, Vec<Loc>>;
/// Every memo reads its tree, so the tree takes the last epoch slot and a write moves it instead of clearing memos.
pub(crate) const TREE: usize = 63;

pub(crate) type Tails = FxHashMap<u32, Vec<u32>>;

/// What one write reaches along `derives`, read off the plan once.
#[derive(Clone, Copy, Default, Debug)]
pub(crate) struct Dirt {
    pub(crate) memos: bool,
    pub(crate) indexes: bool,
    pub(crate) states: u64,
    pub(crate) shape: bool,
    pub(crate) root: At,
}

impl Dirt {
    pub(crate) fn add(&mut self, other: Dirt) {
        self.memos |= other.memos;
        self.indexes |= other.indexes;
        self.states |= other.states;
        self.shape |= other.shape;
    }
}

pub(crate) struct Dirts {
    pub(crate) tag: Dirt,
    pub(crate) structure: Dirt,
}

impl Dirts {
    pub(crate) fn new(plan: &Plan) -> Self {
        let tree = plan.resource(Resource::Tree);
        Dirts {
            tag: reach(plan, tree, false),
            structure: Dirt {
                shape: true,
                ..reach(plan, tree, true)
            },
        }
    }
}

/// Module state is dirtied by structural writes only, so a tag write stops at `State`.
fn reach(plan: &Plan, from: At, structural: bool) -> Dirt {
    let mut dirt = Dirt {
        root: from,
        ..Dirt::default()
    };
    let (mut stack, mut seen) = (vec![from], FxHashSet::default());
    while let Some(r) = stack.pop() {
        for &d in plan.derived_from(r) {
            let Body::Resource(kind, _) = plan.node(d).body else {
                continue;
            };
            match kind {
                Resource::State(_) if !structural => continue,
                Resource::State(m) => dirt.states |= 1 << m,
                Resource::Memo(_) => dirt.memos = true,
                Resource::Index { .. } => dirt.indexes = true,
                Resource::Tree | Resource::Out(_) => {}
            }
            if seen.insert(d) {
                stack.push(d);
            }
        }
    }
    dirt
}

/// Index resources over trees no task of the phase writes, shared by all of its tasks.
#[derive(Default)]
pub(crate) struct Shared {
    pieces: Vec<Vec<OnceLock<Pieces>>>,
    sets: Vec<OnceLock<SetIndex>>,
    tails: Vec<OnceLock<Tails>>,
    count: usize,
}

type Pieces = Box<[OnceLock<Piece>]>;

impl Shared {
    pub(crate) fn new(count: usize, lens: &[usize]) -> Self {
        let sets = lens.len() * count;
        Shared {
            pieces: lens.iter().map(|&n| fresh(n)).collect(),
            sets: fresh(sets),
            tails: fresh(sets),
            count,
        }
    }

    /// A write or a reshape of a set dirties every index that derives from its trees.
    pub(crate) fn dirty(&mut self, set: usize, len: usize) {
        self.pieces[set] = fresh(len);
        for ix in 0..self.count {
            self.sets[set * self.count + ix] = OnceLock::new();
            self.tails[set * self.count + ix] = OnceLock::new();
        }
    }

    pub(crate) fn fits(&mut self, lens: &[usize]) {
        for (set, &len) in lens.iter().enumerate() {
            if self.pieces[set].len() != len {
                self.dirty(set, len);
            }
        }
    }

    pub(crate) fn piece(
        &self,
        set: Id<TreeSet>,
        at: u32,
        ix: u32,
        build: impl FnOnce() -> Piece,
    ) -> &Piece {
        let count = self.count;
        self.pieces[set.index()][at as usize].get_or_init(|| fresh(count).into())[ix as usize]
            .get_or_init(build)
    }

    pub(crate) fn set_index(
        &self,
        set: Id<TreeSet>,
        ix: u32,
        build: impl FnOnce() -> SetIndex,
    ) -> &SetIndex {
        self.sets[set.index() * self.count + ix as usize].get_or_init(build)
    }

    pub(crate) fn tails(&self, set: Id<TreeSet>, ix: u32, build: impl FnOnce() -> Tails) -> &Tails {
        self.tails[set.index() * self.count + ix as usize].get_or_init(build)
    }
}

fn fresh<T: Default>(n: usize) -> Vec<T> {
    (0..n).map(|_| T::default()).collect()
}

/// A memo entry is fresh while the epochs of the module states it read are unchanged.
pub(crate) struct Kept {
    pub(crate) vals: Vals,
    pub(crate) deps: u64,
    pub(crate) stamp: u64,
    pub(crate) within: Option<(u64, Vec<Key>)>,
    pub(crate) hit: Cell<bool>,
}

#[derive(Default)]
pub(crate) struct Memos {
    pub(crate) entries: FxHashMap<Key, Kept>,
    pub(crate) open: FxHashMap<Key, Vals>,
    clocks: FxHashMap<Id<Entry>, VecDeque<Key>>,
}

impl Memos {
    pub(crate) fn bound(&mut self, key: Key, bound: u32) {
        let clock = self.clocks.entry(key.0).or_default();
        clock.push_back(key);
        while clock.len() > bound as usize {
            let Some(key) = clock.pop_front() else { break };
            match self.entries.get(&key) {
                Some(kept) if kept.hit.get() => {
                    kept.hit.set(false);
                    clock.push_back(key);
                }
                Some(_) => _ = self.entries.remove(&key),
                None => {}
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Out {
    pub(crate) edits: Vec<Edit>,
    pub(crate) edges: Vec<Edge>,
    pub(crate) rows: Vec<Row>,
    pub(crate) reads: Vec<End>,
}

/// One tree's resources for one phase; kept across its writes and dirtied along `derives`.
pub(crate) struct Local {
    pub(crate) memos: Memos,
    pub(crate) cycle_reads: FxHashSet<Key>,
    pub(crate) reinvoking: FxHashSet<Key>,
    pub(crate) round: u64,
    pub(crate) written: u64,
    pub(crate) used: u64,
    pub(crate) epochs: Vec<u64>,
    pub(crate) states: Vec<Option<Box<dyn Any>>>,
    pub(crate) scratch: Vec<Scratch>,
    pub(crate) scopes: FxHashMap<Loc, (u64, Option<Loc>)>,
    pub(crate) shape: u64,
    pub(crate) groups: OnceCell<GroupIds>,
    pub(crate) piece: Box<[OnceCell<Piece>]>,
    pub(crate) sets: Box<[OnceCell<SetIndex>]>,
    pub(crate) tails: Box<[OnceCell<Tails>]>,
    pub(crate) out: Out,
    pub(crate) counts: Vec<Counts>,
    pub(crate) fires: u64,
}

impl Local {
    pub(crate) fn new(modules: usize, count: usize) -> Self {
        Local {
            memos: Memos::default(),
            cycle_reads: FxHashSet::default(),
            reinvoking: FxHashSet::default(),
            round: 0,
            written: 0,
            used: 0,
            epochs: vec![0; 64],
            states: (0..modules).map(|_| None).collect(),
            scratch: Vec::new(),
            scopes: FxHashMap::default(),
            shape: 0,
            groups: OnceCell::new(),
            piece: fresh(count).into(),
            sets: fresh(count).into(),
            tails: fresh(count).into(),
            out: Out::default(),
            counts: Vec::new(),
            fires: 0,
        }
    }

    pub(crate) fn stamp(&self, mut deps: u64) -> u64 {
        let mut sum = 0;
        while deps != 0 {
            sum += self.epochs[deps.trailing_zeros() as usize];
            deps &= deps - 1;
        }
        sum
    }

    pub(crate) fn dirty(&mut self, dirt: Dirt) {
        if dirt.memos {
            self.epochs[TREE] += 1;
        }
        if dirt.indexes {
            self.piece.iter_mut().for_each(|p| _ = p.take());
            self.sets.iter_mut().for_each(|p| _ = p.take());
            self.tails.iter_mut().for_each(|p| _ = p.take());
        }
        if dirt.shape {
            self.shape += 1;
            self.groups.take();
        }
        if dirt.states != 0 {
            for (m, state) in self.states.iter_mut().enumerate() {
                if dirt.states & (1 << m) != 0 {
                    *state = None;
                    self.epochs[m] += 1;
                }
            }
        }
    }
}
