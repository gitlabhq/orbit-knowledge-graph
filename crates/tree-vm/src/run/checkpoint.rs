use std::io;

use rustc_hash::FxHashMap;

use crate::Counters;
use crate::Engine;
use crate::GroupRun;
use crate::Id;
use crate::Loc;
use crate::Row;
use crate::Val;
use crate::run::drive::{Phases, Resumed};
use crate::sentinel::config::Position;
use crate::sentinel::{Cut, Kill, Killed};
use crate::session::{Fingerprint, Session, SessionData, TreeSnapshot};
use crate::tree::{Edge, Set, Tree};

pub struct Checkpoint {
    pub program: u64,
    pub at: Position,
    sets: Vec<(bool, Vec<Tree>)>,
    own: Vec<Edge>,
    group: Vec<Edge>,
    fingerprints: Vec<(String, Fingerprint)>,
    from: (usize, usize),
    rows: Vec<Row>,
    skipped: Vec<Killed>,
    cuts: Vec<Cut>,
    pub counters: Counters,
}

impl Checkpoint {
    pub(crate) fn keep(
        engine: &Engine,
        at: Position,
        from: (usize, usize),
        state: &Phases<'_>,
    ) -> Self {
        let sets = state
            .sets
            .iter()
            .map(|set| match set {
                Set::Frozen { trees, .. } => (false, trees.clone()),
                Set::Building(trees) => (
                    true,
                    trees
                        .iter()
                        .map(|t| Tree::from(TreeSnapshot::from(&**t)))
                        .collect(),
                ),
            })
            .collect();
        let session = &state.session;
        let done = &state.done;
        let mut fingerprints: Vec<(String, Fingerprint)> = session
            .fingerprints
            .iter()
            .map(|(label, print)| (label.clone(), *print))
            .collect();
        fingerprints.sort_unstable();
        Self {
            program: engine.program_hash,
            at,
            sets,
            own: session.own.clone(),
            group: session.group.clone(),
            fingerprints,
            from,
            rows: done.rows.iter().map(Row::clone).collect(),
            skipped: done.skipped.clone(),
            cuts: done.cuts.clone(),
            counters: done.counters.clone(),
        }
    }

    pub fn group_edges(&self) -> usize {
        self.own.len() - self.from.0 + self.group.len() - self.from.1
    }

    pub(crate) fn restore(
        self,
    ) -> (
        Vec<Set>,
        Session<crate::session::Reindexing>,
        GroupRun,
        Resumed,
    ) {
        let session = Session::resumed(SessionData {
            trees: Vec::new(),
            own: self.own,
            group: self.group,
            fingerprints: self.fingerprints.into_iter().collect::<FxHashMap<_, _>>(),
        });
        let done = GroupRun {
            rows: self.rows,
            skipped: self.skipped,
            cuts: self.cuts,
            counters: self.counters,
            ..GroupRun::default()
        };
        let resumed = Resumed {
            pass: self.at.pass,
            from: self.from,
        };
        (
            self.sets
                .into_iter()
                .map(|(building, trees)| match building {
                    true => Set::Building(trees.into_iter().map(Tree::thaw).collect()),
                    false => Set::frozen(trees),
                })
                .collect(),
            session,
            done,
            resumed,
        )
    }

    pub fn to_bytes(&self) -> io::Result<Vec<u8>> {
        let stored = Stored {
            program: self.program,
            at: self.at.clone(),
            sets: self
                .sets
                .iter()
                .map(|(building, trees)| {
                    let trees = trees.iter().map(|t| TreeSnapshot::from(&**t)).collect();
                    (*building, trees)
                })
                .collect(),
            own: self.own.clone(),
            group: self.group.clone(),
            fingerprints: self.fingerprints.clone(),
            from: (self.from.0 as u64, self.from.1 as u64),
            rows: self
                .rows
                .iter()
                .map(|row| StoredRow {
                    shape: row.shape.get(),
                    at: row.at,
                    values: row.values.to_vec(),
                })
                .collect(),
            skipped: self
                .skipped
                .iter()
                .map(|k| (k.label.to_string(), k.path.clone(), k.kill))
                .collect(),
            cuts: self
                .cuts
                .iter()
                .map(|c| {
                    (
                        c.label.to_string(),
                        c.path.clone(),
                        c.observed as u64,
                        c.cap as u64,
                    )
                })
                .collect(),
            counters: self.counters.clone(),
        };
        rkyv::to_bytes::<rkyv::rancor::BoxedError>(&stored)
            .map(|bytes| bytes.to_vec())
            .map_err(io::Error::other)
    }

    pub fn from_bytes(bytes: &[u8]) -> io::Result<Self> {
        let mut aligned = rkyv::util::AlignedVec::<16>::new();
        aligned.extend_from_slice(bytes);
        let stored = rkyv::from_bytes::<Stored, rkyv::rancor::BoxedError>(&aligned)
            .map_err(io::Error::other)?;
        Ok(Self {
            program: stored.program,
            at: stored.at,
            sets: stored
                .sets
                .into_iter()
                .map(|(building, trees)| (building, trees.into_iter().map(Tree::from).collect()))
                .collect(),
            own: stored.own,
            group: stored.group,
            fingerprints: stored.fingerprints,
            from: (stored.from.0 as usize, stored.from.1 as usize),
            rows: stored
                .rows
                .into_iter()
                .map(|row| Row {
                    shape: Id::new(row.shape),
                    at: row.at,
                    values: row.values.into_boxed_slice(),
                })
                .collect(),
            skipped: stored
                .skipped
                .into_iter()
                .map(|(label, path, kill)| Killed::new(label, &path, kill))
                .collect(),
            cuts: stored
                .cuts
                .into_iter()
                .map(|(label, path, observed, cap)| {
                    Cut::new(label, &path, observed as usize, cap as usize)
                })
                .collect(),
            counters: stored.counters,
        })
    }
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct StoredRow {
    shape: u32,
    at: Loc,
    values: Vec<Option<Val>>,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Stored {
    program: u64,
    at: Position,
    sets: Vec<(bool, Vec<TreeSnapshot>)>,
    own: Vec<Edge>,
    group: Vec<Edge>,
    fingerprints: Vec<(String, Fingerprint)>,
    from: (u64, u64),
    rows: Vec<StoredRow>,
    skipped: Vec<(String, String, Kill)>,
    cuts: Vec<(String, String, u64, u64)>,
    counters: Counters,
}
