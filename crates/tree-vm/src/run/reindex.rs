use std::io;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;

use crate::base::error::Error;
use crate::base::id::Id;
use crate::base::state::{Stage, State};
use crate::program::counters::Counters;
use crate::program::out::Row;
use crate::run::Engine;
use crate::run::Input;
use crate::run::report::Report;
use crate::run::schedule::Scheduler;
use crate::sentinel::config::Position;
use crate::sentinel::{Cut, Kill, Killed, Limits};
use crate::session::{Fingerprint, Grouped, Reindexing, Session, SessionData, TreeSnapshot};
use crate::tree::value::Loc;
use crate::tree::value::Val;
use crate::tree::{Edge, Set, Tree, TreeBuilder};

pub struct Reindex<'e> {
    engine: &'e Engine,
    session: Session<Reindexing>,
    done: Vec<Ran>,
}

struct Ran {
    label: String,
    trees: Vec<Tree>,
    edges: Vec<Edge>,
    report: Report,
}

pub struct RunData {
    pub(crate) sets: Vec<Set>,
    pub(crate) session: Session<Reindexing>,
    pub(crate) done: Report,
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
            done: Vec::new(),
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

    pub fn inputs(
        &mut self,
        inputs: &[Input<'_>],
        scheduler: &impl Scheduler,
        limits: &Limits,
    ) -> Vec<(Duration, Result<(), Killed>)> {
        let ran = scheduler.each(inputs.len(), |at| {
            let started = Instant::now();
            let ran = self.one(inputs[at], limits);
            (started.elapsed(), ran)
        });
        ran.into_iter()
            .map(|(elapsed, (ran, result))| {
                self.done.push(ran);
                (elapsed, result)
            })
            .collect()
    }

    fn one(&self, input: Input<'_>, limits: &Limits) -> (Ran, Result<(), Killed>) {
        let mut report = Report::default();
        let parse = limits.for_input(&self.engine.image.config, input.label);
        let ran = self
            .engine
            .build_input(input, &parse)
            .and_then(|(tree, cut)| {
                report.cuts.extend(cut);
                self.engine.run_tree(tree, limits, &mut report)
            });
        match ran {
            Ok((trees, edges)) => (
                Ran {
                    label: input.label.to_string(),
                    trees,
                    edges,
                    report,
                },
                Ok(()),
            ),
            Err(killed) => {
                let mut report = Report::default();
                report.kills.push(killed.clone());
                (
                    Ran {
                        label: String::new(),
                        trees: Vec::new(),
                        edges: Vec::new(),
                        report,
                    },
                    Err(killed),
                )
            }
        }
    }

    pub fn inputs_done(self) -> Step<Inputs> {
        let ran = self.done;
        let mut session = self.session;
        let mut done = Report::default();
        for ran in ran {
            done.add(ran.report);
            if !ran.label.is_empty() {
                session.push(&ran.label, ran.trees, ran.edges);
            }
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
    pub fn push(&mut self, tree: TreeBuilder) {
        let tree = tree.0.freeze();
        let label = tree.label.clone();
        self.0.data.session.push(&label, vec![tree], Vec::new());
    }

    pub fn run(
        self,
        engine: &Engine,
        inputs: &[Input<'_>],
        run: &Limits,
    ) -> Result<(Session<Grouped>, Report), Killed> {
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
            ..SessionData::default()
        });
        let done = &data.done;
        Step(State {
            data: RunData {
                sets,
                session,
                done: Report {
                    rows: done.rows.clone(),
                    kills: done.kills.clone(),
                    cuts: done.cuts.clone(),
                    counters: done.counters.clone(),
                    ..Report::default()
                },
            },
            stage: Round {
                program: engine.image.program_hash,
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

    pub fn run(self, engine: &Engine, run: &Limits) -> Result<(Session<Grouped>, Report), Error> {
        let State { data, stage } = self.0;
        if stage.program != engine.image.program_hash {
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
                .kills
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
            ..SessionData::default()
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
        let done = Report {
            rows: stored
                .rows
                .into_iter()
                .map(|row| Row {
                    shape: Id::new(row.shape),
                    at: row.at,
                    values: row.values.into_boxed_slice(),
                })
                .collect(),
            kills: stored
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
            ..Report::default()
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
