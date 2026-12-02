use std::io;
use std::sync::Mutex;

use rustc_hash::FxHashMap;

use crate::Counters;
use crate::Engine;
use crate::Error;
use crate::GroupRun;
use crate::Id;
use crate::Input;
use crate::InputRun;
use crate::Loc;
use crate::Row;
use crate::Val;
use crate::base::state::{Stage, State};
use crate::sentinel::config::Position;
use crate::sentinel::{Cut, Kill, Killed, Sentinel};
use crate::session::{Fingerprint, Grouped, Reindexing, Session, SessionData, TreeSnapshot};
use crate::tree::{Edge, Set, Tree};

pub struct Reindex<'e> {
    engine: &'e Engine,
    session: Session<Reindexing>,
    done: Mutex<Vec<(usize, String, InputRun, Option<Cut>)>>,
}

pub struct RunData {
    pub(crate) sets: Vec<Set>,
    pub(crate) session: Session<Reindexing>,
    pub(crate) done: GroupRun,
}

pub struct Inputs;

impl Stage for Inputs {
    type Write = ();
    const NAME: &'static str = "inputs";
}

pub struct Round {
    program: u64,
    pub at: Position,
    from: (usize, usize),
}

impl Stage for Round {
    type Write = ();
    const NAME: &'static str = "round";
}

pub struct Step<S: Stage>(State<RunData, S>);

impl Engine {
    pub fn reindex(&self, session: Session, entries: &[(&str, Fingerprint)]) -> Reindex<'_> {
        Reindex {
            engine: self,
            session: session.diff(entries),
            done: Mutex::new(Vec::new()),
        }
    }
}

impl<'e> Reindex<'e> {
    pub fn changed(&self) -> &[String] {
        self.session.changed()
    }

    pub fn removed(&self) -> &[String] {
        self.session.removed()
    }

    pub fn input(&self, index: usize, input: Input<'_>, run: &Sentinel) -> Result<(), Killed> {
        let (tree, cut) = self.engine.build_input(input, run)?;
        let ran = self.engine.run_tree(tree, run)?;
        self.done
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((index, input.label.to_string(), ran, cut));
        Ok(())
    }

    pub fn inputs_done(self) -> Step<Inputs> {
        let mut ran = self
            .done
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        ran.sort_unstable_by_key(|(index, ..)| *index);
        let mut session = self.session;
        let mut done = GroupRun::default();
        for (_, label, ran, cut) in ran {
            done.log.extend(ran.log);
            done.counters.add(&ran.counters);
            done.cuts.extend(cut.into_iter().chain(ran.cuts));
            session.push(&label, ran.trees, ran.edges);
        }
        Step(State {
            data: RunData {
                sets: Vec::new(),
                session,
                done,
            },
            stage: Inputs,
        })
    }
}

impl Step<Inputs> {
    pub(crate) fn of(session: Session<Reindexing>) -> Self {
        Step(State {
            data: RunData {
                sets: Vec::new(),
                session,
                done: GroupRun::default(),
            },
            stage: Inputs,
        })
    }

    pub fn run(
        self,
        engine: &Engine,
        inputs: &[Input<'_>],
        run: &Sentinel,
    ) -> Result<(Session<Grouped>, GroupRun), Killed> {
        engine.group_phases(self.0.data, inputs, run)
    }
}

impl Step<Round> {
    pub(crate) fn kept(
        engine: &Engine,
        at: Position,
        from: (usize, usize),
        data: &RunData,
    ) -> Self {
        let sets = data
            .sets
            .iter()
            .map(|set| match set {
                Set::Frozen { trees, .. } => Set::frozen(trees.clone()),
                Set::Building(trees) => Set::Building(
                    trees
                        .iter()
                        .map(|t| Tree::from(TreeSnapshot::from(&**t)).thaw())
                        .collect(),
                ),
            })
            .collect();
        let SessionData {
            own,
            group,
            fingerprints,
            ..
        } = &*data.session;
        let session = Session::resumed(SessionData {
            trees: Vec::new(),
            own: own.clone(),
            group: group.clone(),
            fingerprints: fingerprints.clone(),
        });
        let done = &data.done;
        Step(State {
            data: RunData {
                sets,
                session,
                done: GroupRun {
                    rows: done.rows.clone(),
                    skipped: done.skipped.clone(),
                    cuts: done.cuts.clone(),
                    counters: done.counters.clone(),
                    ..GroupRun::default()
                },
            },
            stage: Round {
                program: engine.program_hash,
                at,
                from,
            },
        })
    }

    pub fn at(&self) -> &Position {
        &self.0.stage.at
    }

    pub fn group_edges(&self) -> usize {
        let (session, from) = (&self.0.data.session, self.0.stage.from);
        session.own.len() - from.0 + session.group.len() - from.1
    }

    pub fn run(
        self,
        engine: &Engine,
        run: &Sentinel,
    ) -> Result<(Session<Grouped>, GroupRun), Error> {
        let State { data, stage } = self.0;
        if stage.program != engine.program_hash {
            return Err(Error(
                "a checkpoint resumes only the program that kept it".into(),
            ));
        }
        engine.resume_phases(data, stage.at, stage.from, run)
    }

    pub fn to_bytes(&self) -> io::Result<Vec<u8>> {
        let (data, from) = (&self.0.data, self.0.stage.from);
        let mut fingerprints: Vec<(String, Fingerprint)> = data
            .session
            .fingerprints
            .iter()
            .map(|(label, print)| (label.clone(), *print))
            .collect();
        fingerprints.sort_unstable();
        let stored = Stored {
            program: self.0.stage.program,
            at: self.0.stage.at.clone(),
            sets: data
                .sets
                .iter()
                .map(|set| match set {
                    Set::Frozen { trees, .. } => (
                        false,
                        trees.iter().map(|t| TreeSnapshot::from(&**t)).collect(),
                    ),
                    Set::Building(trees) => (
                        true,
                        trees.iter().map(|t| TreeSnapshot::from(&**t)).collect(),
                    ),
                })
                .collect(),
            own: data.session.own.clone(),
            group: data.session.group.clone(),
            fingerprints,
            from: (from.0 as u64, from.1 as u64),
            rows: data
                .done
                .rows
                .iter()
                .map(|row| StoredRow {
                    shape: row.shape.get(),
                    at: row.at,
                    values: row.values.to_vec(),
                })
                .collect(),
            skipped: data
                .done
                .skipped
                .iter()
                .map(|k| (k.label.to_string(), k.path.clone(), k.kill))
                .collect(),
            cuts: data
                .done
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
            counters: data.done.counters.clone(),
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
        let session = Session::resumed(SessionData {
            trees: Vec::new(),
            own: stored.own,
            group: stored.group,
            fingerprints: stored.fingerprints.into_iter().collect::<FxHashMap<_, _>>(),
        });
        let sets = stored
            .sets
            .into_iter()
            .map(|(building, trees)| {
                let trees = trees.into_iter().map(Tree::from);
                match building {
                    true => Set::Building(trees.map(Tree::thaw).collect()),
                    false => Set::frozen(trees.collect()),
                }
            })
            .collect();
        let done = GroupRun {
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
            ..GroupRun::default()
        };
        Ok(Step(State {
            data: RunData {
                sets,
                session,
                done,
            },
            stage: Round {
                program: stored.program,
                at: stored.at,
                from: (stored.from.0 as usize, stored.from.1 as usize),
            },
        }))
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
