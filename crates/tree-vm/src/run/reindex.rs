use std::io;
use std::time::{Duration, Instant};

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::error::Error;
use crate::base::id::Id;
use crate::base::state::{Stage, State};
use crate::program::counters::Counters;
use crate::program::out::Row;
use crate::run::Engine;
use crate::run::Input;
use crate::run::report::{Parsed, Report};
use crate::sentinel::config::Position;
use crate::sentinel::schedule::Scheduler;
use crate::sentinel::{Axis, Meter, Stop};
use crate::session::{Fingerprint, Grouped, Reindexing, Session, SessionData, TreeSnapshot};
use crate::tree::value::Loc;
use crate::tree::value::Val;
use crate::tree::{Edge, NodeSpec, Set, Tree, TreeBuilder};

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

pub struct About {
    pub bytes: u64,
    pub skip: Option<String>,
}

pub trait Source: Sync {
    fn about(&self, label: &str) -> Option<About>;

    fn read(&self, label: &str) -> Option<String>;
}

enum Outcome {
    Parsed,
    Failed(String),
}

impl Engine {
    pub fn index<I: Source, E: From<Stop>>(
        &self,
        session: Session,
        entries: &[(&str, Fingerprint)],
        open: impl FnOnce(&[String]) -> Result<I, E>,
        limits: &Meter,
    ) -> Result<(Session, Report), E> {
        let mut reindex = self.reindex(session, entries);
        let source = open(reindex.changed())?;
        let mut report = Report {
            removed: reindex.removed().to_vec(),
            ..Report::default()
        };
        let listed = reindex.changed().to_vec();
        let changed: FxHashSet<&str> = listed.iter().map(String::as_str).collect();
        let present: Vec<(&str, About)> = entries
            .iter()
            .filter_map(|(label, _)| Some((*label, source.about(label)?)))
            .collect();
        let config = &self.image.config;
        let take = match config.max_inputs {
            0 => usize::MAX,
            n => n,
        };
        let mut outcomes: FxHashMap<String, Outcome> = FxHashMap::default();
        let mut parse = Vec::new();
        for &(label, _) in present
            .iter()
            .filter(|(label, about)| about.skip.is_none() && self.frontend.candidate(label))
            .take(take)
        {
            if !changed.contains(label) || !self.reads(label) {
                continue;
            }
            match source.read(label) {
                Some(text) => parse.push((label, text)),
                None => {
                    outcomes.insert(label.to_string(), self.unread(label, &mut report));
                }
            }
        }
        let mut bytes = 0u64;
        for (label, about) in present.iter().filter(|(_, about)| about.skip.is_none()) {
            if !changed.contains(label) || !self.set_reads(label) {
                continue;
            }
            bytes = bytes.saturating_add(about.bytes);
            let cap = config.max_set_input_bytes;
            if cap > 0 && bytes > cap {
                report.cuts.push(Stop::cut("manifests", label, bytes, cap));
                break;
            }
            match source.read(label) {
                Some(text) => reindex.set_input(label, text),
                None => {
                    outcomes.insert(label.to_string(), self.unread(label, &mut report));
                }
            }
        }
        for (label, about) in &present {
            if let Some(skip) = &about.skip {
                outcomes.insert(label.to_string(), Outcome::Failed(skip.clone()));
            }
        }
        let inputs: Vec<Input> = parse
            .iter()
            .map(|(label, text)| Input {
                label,
                text: Some(text),
            })
            .collect();
        let ran = reindex.inputs(&inputs, limits);
        limits.spend(0)?;
        for ((label, text), (elapsed, result)) in parse.iter().zip(ran) {
            report.inputs.push(Parsed {
                label: label.to_string(),
                bytes: text.len() as u64,
                elapsed,
            });
            match result {
                Ok(()) => outcomes.insert(label.to_string(), Outcome::Parsed),
                Err(killed) => outcomes.insert(
                    killed.path,
                    Outcome::Failed(self.kill_reason(&killed.label)),
                ),
            };
        }
        drop(inputs);
        let mut step = reindex.inputs_done();
        for (label, about) in present.iter().filter(|(label, _)| changed.contains(label)) {
            let reason = match outcomes.get(*label) {
                Some(Outcome::Parsed) => continue,
                Some(Outcome::Failed(reason)) => reason.as_str(),
                None => "",
            };
            if let Some(stub) = self.stub(label, about.bytes, reason) {
                step.push(stub);
            }
        }
        drop(changed);
        report.changed = listed;
        let (session, done) = step.run(self, limits)?;
        report.add(done);
        Ok((session.indexed(), report))
    }

    fn unread(&self, label: &str, report: &mut Report) -> Outcome {
        report.unread.push(label.to_string());
        let reason = self.image.pipeline.stubs.as_ref().map(|s| s.unread.clone());
        Outcome::Failed(reason.unwrap_or_default())
    }

    fn kill_reason(&self, label: &str) -> String {
        self.image
            .pipeline
            .stubs
            .as_ref()
            .map(|s| s.killed.get(label).unwrap_or(&s.other).clone())
            .unwrap_or_default()
    }

    fn stub(&self, label: &str, bytes: u64, reason: &str) -> Option<TreeBuilder> {
        let spec = self.image.pipeline.stubs.as_ref()?;
        let vocab = self.vocab();
        let root = NodeSpec {
            kind: vocab.kind(&spec.kind),
            named: true,
            sym: vocab.sym(label),
            end: bytes as u32,
            ..Default::default()
        };
        let mut tree = TreeBuilder::new(1, root, label, "");
        let at = tree.root();
        if !reason.is_empty() {
            tree.tag(at, vocab.sym(&spec.tag), vocab.sym(reason));
        }
        for (key, val) in self.frontend.frozen(label, vocab) {
            tree.tag(at, key, val);
        }
        Some(tree)
    }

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
        limits: &Meter,
    ) -> Vec<(Duration, Result<(), Stop>)> {
        let ran = Scheduler::ambient().each(inputs.len(), |at| {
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

    fn one(&self, input: Input<'_>, limits: &Meter) -> (Ran, Result<(), Stop>) {
        let mut report = Report::default();
        let ran = self
            .engine
            .build_input(input, limits)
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

    pub fn set_input(&mut self, label: &str, text: String) {
        self.session.texts.push((label.to_string(), text));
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

    pub fn run(self, engine: &Engine, run: &Meter) -> Result<(Session<Grouped>, Report), Stop> {
        engine.group_phases(self.0.data, run)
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
            texts,
            ..
        } = &*data.session;
        let session = Session::resumed(SessionData {
            trees: Vec::new(),
            own: own.clone(),
            group: group.clone(),
            fingerprints: fingerprints.clone(),
            texts: texts.clone(),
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
        let kept = session.own[from.0..].iter().chain(&session.group[from.1..]);
        kept.collect::<std::collections::HashSet<_>>().len()
    }

    pub fn run(self, engine: &Engine, run: &Meter) -> Result<(Session<Grouped>, Report), Error> {
        let State { data, stage } = self.0;
        if stage.program != engine.image.program_hash {
            return Err(Error::new(
                "checkpoint_program_mismatch",
                "a checkpoint resumes only the program that kept it",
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
            texts: data.session.texts.clone(),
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
            cuts: data
                .done
                .cuts
                .iter()
                .map(|c| (c.label.to_string(), c.path.clone(), c.spent, c.limit))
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
            texts: stored.texts,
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
                .map(|(label, path, axis, spent, limit)| {
                    Stop::new(label, &path, axis, spent, limit)
                })
                .collect(),
            cuts: stored
                .cuts
                .into_iter()
                .map(|(label, path, observed, cap)| Stop::cut(label, &path, observed, cap))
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
    texts: Vec<(String, String)>,
    from: (u64, u64),
    rows: Vec<StoredRow>,
    skipped: Vec<(String, String, Axis, u64, u64)>,
    cuts: Vec<(String, String, u64, u64)>,
    counters: Counters,
}
