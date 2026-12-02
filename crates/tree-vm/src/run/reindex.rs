use std::time::{Duration, Instant};

use rustc_hash::{FxHashMap, FxHashSet};

use crate::run::Engine;
use crate::run::Input;
use crate::run::report::{Parsed, Report};
use crate::sentinel::schedule::Scheduler;
use crate::sentinel::{Cut, Kill, Limits};
use crate::session::{Fingerprint, Session};
use crate::tree::{Edge, NodeSpec, Set, Tree, TreeBuilder};

struct Reindex<'e> {
    engine: &'e Engine,
    session: Session,
    changed: Vec<String>,
    removed: Vec<String>,
    done: Vec<Ran>,
}

struct Ran {
    label: String,
    trees: Vec<Tree>,
    edges: Vec<Edge>,
    report: Report,
}

pub(crate) struct RunData {
    pub(crate) sets: Vec<Set>,
    pub(crate) session: Session,
    pub(crate) done: Report,
}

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
    pub fn index<I: Source, E: From<Kill>>(
        &self,
        session: Session,
        entries: &[(&str, Fingerprint)],
        open: impl FnOnce(&[String]) -> Result<I, E>,
        limits: &Limits,
    ) -> Result<(Session, Report), E> {
        let mut reindex = self.reindex(session, entries);
        let source = open(&reindex.changed)?;
        let mut report = Report {
            removed: std::mem::take(&mut reindex.removed),
            ..Report::default()
        };
        let listed = std::mem::take(&mut reindex.changed);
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
                report
                    .cuts
                    .push(Cut::new("manifests", label, bytes as usize, cap as usize));
                break;
            }
            match source.read(label) {
                Some(text) => reindex.session.texts.push((label.to_string(), text)),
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
        limits.check()?;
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
                let tree = stub.0.freeze();
                let label = tree.label.clone();
                step.session.push(&label, vec![tree], Vec::new());
            }
        }
        drop(changed);
        report.changed = listed;
        let (session, done) = self.group_phases(step, limits)?;
        report.add(done);
        Ok((session, report))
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

    fn reindex(&self, mut session: Session, entries: &[(&str, Fingerprint)]) -> Reindex<'_> {
        let (changed, removed) = session.diff(entries);
        Reindex {
            engine: self,
            session,
            changed,
            removed,
            done: Vec::new(),
        }
    }
}

impl<'e> Reindex<'e> {
    fn inputs(
        &mut self,
        inputs: &[Input<'_>],
        limits: &Limits,
    ) -> Vec<(Duration, Result<(), Kill>)> {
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

    fn one(&self, input: Input<'_>, limits: &Limits) -> (Ran, Result<(), Kill>) {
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

    fn inputs_done(self) -> RunData {
        let ran = self.done;
        let mut session = self.session;
        let mut done = Report::default();
        for ran in ran {
            done.add(ran.report);
            if !ran.label.is_empty() {
                session.push(&ran.label, ran.trees, ran.edges);
            }
        }
        RunData {
            sets: Vec::new(),
            session,
            done,
        }
    }
}
