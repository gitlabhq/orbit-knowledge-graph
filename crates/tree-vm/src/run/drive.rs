use std::ops::Range;
use std::time::Instant;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::error::Error;
use crate::base::id::Id;
use crate::observe::Event;
use crate::program::{Group, Match, Phase};
use crate::run::walk::End;
use crate::run::{Engine, Input, Log, Parsed, Report, Route};
use crate::sentinel::config::Position;
use crate::sentinel::schedule::Scheduler;
use crate::sentinel::{Meter, Stop};
use crate::session::{Fingerprint, Session, Snapshot};
use crate::tree::{Building, Edge, NodeSpec, Part, Set, Tree, TreeBuilder, Trees};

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

type Ran = Result<(Vec<Tree>, Vec<Edge>, Report), Stop>;

impl Engine {
    pub fn index<I: Source, E: From<Stop>>(
        &self,
        mut session: Session,
        entries: &[(&str, Fingerprint)],
        open: impl FnOnce(&[String]) -> Result<I, E>,
        limits: &Meter,
    ) -> Result<(Session, Report), E> {
        let active = self.guards(entries, limits)?;
        let entries: Vec<(&str, Fingerprint)> = (entries.iter())
            .map(|&(label, print)| match self.variant(label, &active)[..] {
                [] => (label, print),
                ref variant => {
                    let mut bytes = print.0.to_vec();
                    bytes.extend(variant.iter().flat_map(|g| g.to_le_bytes()));
                    (label, Fingerprint::of(&bytes))
                }
            })
            .collect();
        let entries = &entries[..];
        let (listed, removed) = self.observer.span("session diff", || session.diff(entries));
        let source = open(&listed)?;
        let mut report = Report {
            removed,
            ..Report::default()
        };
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
                Some(text) => session.texts.push((label.to_string(), text)),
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
        let ran = Scheduler::ambient().each(parse.len(), |at| {
            let (label, text) = &parse[at];
            let started = Instant::now();
            let input = Input {
                label,
                text: Some(text),
            };
            let ran: Ran = self.build_input(input, limits).and_then(|(mut tree, cut)| {
                tree.guards = self.variant(label, &active);
                let (trees, edges, mut report) = self.run_tree(tree, limits)?;
                report.cuts.extend(cut);
                Ok((trees, edges, report))
            });
            (started.elapsed(), ran)
        });
        limits.spend(0)?;
        let mut done = Report::default();
        for ((label, text), (elapsed, ran)) in parse.iter().zip(ran) {
            report.inputs.push(Parsed {
                label: label.to_string(),
                bytes: text.len() as u64,
                elapsed,
            });
            match ran {
                Ok((trees, edges, ran)) => {
                    done.add(ran);
                    session.push(label, trees, edges);
                    outcomes.insert(label.to_string(), Outcome::Parsed);
                }
                Err(killed) => {
                    done.kills.push(killed.clone());
                    let reason = self.kill_reason(&killed.label);
                    outcomes.insert(killed.path, Outcome::Failed(reason));
                }
            }
        }
        for (label, about) in present.iter().filter(|(label, _)| changed.contains(label)) {
            let reason = match outcomes.get(*label) {
                Some(Outcome::Parsed) => continue,
                Some(Outcome::Failed(reason)) => reason.as_str(),
                None => "",
            };
            if let Some(TreeBuilder(mut stub)) = self.stub(label, about.bytes, reason) {
                stub.guards = self.variant(label, &active);
                let tree = stub.freeze();
                let label = tree.label.clone();
                session.push(&label, vec![tree], Vec::new());
            }
        }
        drop(changed);
        report.changed = listed;
        let data = RunData {
            sets: Vec::new(),
            session,
            done,
        };
        let (session, done) = self.group_phases(data, limits)?;
        report.add(done);
        Ok((session, report))
    }

    fn guards(&self, entries: &[(&str, Fingerprint)], limits: &Meter) -> Result<Vec<u32>, Stop> {
        let pipeline = &self.image.pipeline;
        let Some(set) = pipeline.guard_set else {
            return Ok(Vec::new());
        };
        let name = self.sets[set.index()].expect("a whole tree set has a source");
        let inputs: Vec<Input> = (entries.iter())
            .map(|&(label, _)| Input { label, text: None })
            .collect();
        let (TreeBuilder(tree), _) = self.frontend.build(
            Route::Set(name),
            &inputs,
            self.vocab(),
            &self.image.config,
            limits,
        )?;
        let tree = tree.freeze();
        let (symbols, mut caps) = (&self.image.symbols, Vec::new());
        let mut hits = |when: &[Match]| {
            (tree.root().subtree())
                .any(|n| when.iter().any(|m| m.capture(symbols, n, &mut caps, &[])))
        };
        Ok((0..pipeline.guards.len() as u32)
            .filter(|&g| hits(&pipeline.guards[g as usize]))
            .collect())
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

    fn run_tree(&self, tree: Tree<Building>, run: &Meter) -> Ran {
        let label = tree.label.clone();
        let input = self.image.declared.input_set().index();
        let mut sets: Vec<Set> = (0..self.image.declared.tree_sets.len())
            .map(|_| Set::frozen(Vec::new()))
            .collect();
        sets[input] = Set::Building(vec![tree]);
        let mut data = RunData {
            sets,
            session: Session::default(),
            done: Report::default(),
        };
        let own = 0..self.image.pipeline.split().0.len();
        let log = Log::new(self, true);
        self.ran(&log, &label, |log| {
            self.phases(own, None, &mut data, log, run, true)
        })?;
        let RunData {
            mut sets,
            session,
            mut done,
        } = data;
        done.log(log.take());
        let trees = self.freeze_input(std::mem::replace(&mut sets[input], Set::frozen(Vec::new())));
        let mut edges = session.own;
        edges.extend(session.group);
        Ok((trees, edges, done))
    }

    fn ran<T>(
        &self,
        log: &Log<'_>,
        of: &str,
        run: impl FnOnce(&Log<'_>) -> Result<T, Stop>,
    ) -> Result<T, Stop> {
        log.go("run", of, "", "phases", None);
        let ran = run(log);
        log.go(
            "run",
            of,
            "phases",
            if ran.is_ok() { "done" } else { "failed" },
            None,
        );
        ran
    }

    fn group_phases(&self, data: RunData, run: &Meter) -> Result<(Session, Report), Stop> {
        let RunData {
            mut session,
            mut done,
            ..
        } = data;
        let all: Vec<Input> = session
            .trees
            .iter()
            .map(|tree| Input {
                label: &tree.label,
                text: None,
            })
            .chain(session.texts.iter().map(|(label, text)| Input {
                label,
                text: Some(text),
            }))
            .collect();
        let mut built = Vec::new();
        for name in &self.sets {
            let Some(name) = name else {
                built.push(Vec::new());
                continue;
            };
            let (TreeBuilder(tree), cut) = self.frontend.build(
                Route::Set(name),
                &all,
                self.vocab(),
                &self.image.config,
                run,
            )?;
            done.cuts.extend(cut);
            built.push(vec![tree]);
        }
        drop(all);
        let input = self.image.declared.input_set().index();
        let sets = built
            .into_iter()
            .enumerate()
            .map(|(set, trees)| match set == input {
                true => Set::frozen(std::mem::take(&mut session.trees)),
                false => Set::Building(trees),
            })
            .collect();
        let data = RunData {
            sets,
            session,
            done,
        };
        let from = self.image.pipeline.split().0.len();
        self.finish(from, None, data, run)
    }

    pub(crate) fn resume_phases(
        &self,
        data: RunData,
        at: Position,
        from: (usize, usize),
        run: &Meter,
    ) -> Result<(Session, Report), Error> {
        let group = self
            .image
            .pipeline
            .groups
            .iter()
            .find(|g| g.name == at.group)
            .ok_or_else(|| Error::new("unknown_group", format!("no group {}", at.group)))?;
        self.finish(group.phases.start, Some((at.pass, from)), data, run)
            .map_err(|killed| Error::new("killed", killed.to_string()))
    }

    fn finish(
        &self,
        from: usize,
        resumed: Option<(usize, (usize, usize))>,
        mut data: RunData,
        run: &Meter,
    ) -> Result<(Session, Report), Stop> {
        let log = Log::new(self, true);
        let all = from..self.image.pipeline.phases.len();
        self.ran(&log, "", |log| {
            self.phases(all, resumed, &mut data, log, run, false)
        })?;
        let RunData {
            mut sets,
            mut session,
            mut done,
        } = data;
        done.log(log.take());
        let input = self.image.declared.input_set().index();
        session.trees =
            self.freeze_input(std::mem::replace(&mut sets[input], Set::frozen(Vec::new())));
        session.sets = sets.into_iter().map(Set::into_frozen).collect();
        session.input = input;
        let walked = self
            .image
            .pipeline
            .split()
            .1
            .iter()
            .any(|phase| phase.walks.has(self.image.declared.input_set()));
        let touched: Vec<String> = match walked {
            true => session
                .trees
                .iter()
                .map(|tree| tree.label.clone())
                .collect(),
            false => session.linked(),
        };
        session.touched.extend(touched);
        Ok((session, done))
    }

    fn phases(
        &self,
        phases: Range<usize>,
        mut resumed: Option<(usize, (usize, usize))>,
        data: &mut RunData,
        log: &Log<'_>,
        run: &Meter,
        per_tree: bool,
    ) -> Result<(), Stop> {
        let mut at = phases.start;
        while at < phases.end {
            if let Some(group) = self.image.pipeline.group_at(at) {
                self.run_loop(group, resumed.take(), data, log, run)?;
                at = group.phases.end;
                continue;
            }
            let mut end = self.step(&self.image.pipeline.phases[at], data, log, run)?;
            if !per_tree {
                data.done.rows.append(&mut end.out().rows);
            }
            match end {
                End::Killed { killed, .. } if per_tree => return Err(killed),
                End::Killed { killed, .. } => data.done.kills.push(killed),
                End::Capped { cut, .. } => data.done.cuts.push(cut),
                End::Stable(_) => {}
            }
            at += 1;
        }
        Ok(())
    }

    fn step(
        &self,
        phase: &Phase,
        data: &mut RunData,
        log: &Log<'_>,
        run: &Meter,
    ) -> Result<End, Stop> {
        let input = self.image.declared.input_set();
        for (at, set) in data.sets.iter_mut().enumerate() {
            let walked = phase.walks.has(Id::new(at as u32));
            *set = match std::mem::replace(set, Set::frozen(Vec::new())) {
                frozen @ Set::Frozen { .. } if phase.builds() && walked => frozen.thaw(),
                Set::Building(trees) if !phase.builds() && at == input.index() => {
                    Set::frozen(self.freeze_input(Set::Building(trees)))
                }
                Set::Building(trees) if !phase.builds() => {
                    Set::frozen(Set::Building(trees).into_frozen())
                }
                kept => kept,
            };
        }
        let session = &mut data.session;
        let mut end = match phase.builds() && phase.walks.has(input) {
            true => {
                let before = hosts(&data.sets);
                let mut end = self
                    .walker
                    .phase(phase, &mut data.sets, &[], self, run, log)?;
                let after = hosts(&data.sets);
                if before != after {
                    let to = |ti: Id<Tree>| {
                        let g = before.partition_point(|&s| s <= ti.get()) - 1;
                        Id::new(after[g] + ti.get() - before[g])
                    };
                    for e in session.own.iter_mut().chain(&mut session.group) {
                        (e.from_tree, e.to_tree) = (to(e.from_tree), to(e.to_tree));
                    }
                }
                let known: FxHashSet<Edge> = session.edges().copied().collect();
                end.out().edges.retain(|e| !known.contains(e));
                end
            }
            false => {
                let base: [&[Edge]; 2] = [&session.own, &session.group];
                self.walker
                    .phase(phase, &mut data.sets, &base, self, run, log)?
            }
        };
        let edges = &mut end.out().edges;
        match phase.per_tree() {
            true => session.own.append(edges),
            false => session.group.append(edges),
        }
        data.done.counters.add(&end.out().counters);
        Ok(end)
    }

    fn freeze_input(&self, trees: Set) -> Vec<Tree> {
        self.observer.span("freeze", || self.freeze_set(trees))
    }

    fn freeze_set(&self, trees: Set) -> Vec<Tree> {
        let trees = match trees {
            Set::Building(trees) => trees,
            Set::Frozen { trees, .. } => return trees,
        };
        let mut groups: Vec<Vec<Tree<Building>>> = Vec::new();
        for tree in trees {
            match (tree.mount, groups.last_mut()) {
                (Some(_), Some(group)) => group.push(tree),
                _ => groups.push(vec![tree]),
            }
        }
        let mut out = Vec::new();
        for group in groups {
            let mut group = crate::tree::freeze_group(group, self.vocab());
            let root = group[0].root;
            for (key, val) in self.frontend.frozen(&group[0].label, self.vocab()) {
                crate::tree::tag(&mut group[0], root, key, val);
            }
            out.append(&mut group);
        }
        out
    }

    fn run_loop(
        &self,
        group: &Group,
        resumed: Option<(usize, (usize, usize))>,
        data: &mut RunData,
        log: &Log<'_>,
        run: &Meter,
    ) -> Result<(), Stop> {
        let of = group.name.as_str();
        log.go("group", of, "", "start", None);
        let from = resumed.map_or((data.session.own.len(), data.session.group.len()), |r| r.1);
        let mut n = resumed.map_or(0, |r| r.0);
        let mut rows = Vec::new();
        let mut before: FxHashSet<Edge> = pass_edges(&data.session, from).collect();
        let mut prior = "start";
        let end = loop {
            let at = Position {
                group: group.name.clone(),
                pass: n,
            };
            if Report::KEEPS
                && resumed.is_none_or(|r| r.0 != n)
                && self.image.config.checkpoints.keeps(&at)
            {
                let kept = Snapshot::paused(self, at, from, data);
                data.done.keep(kept);
            }
            log.go("group", of, prior, "pass", Some(n));
            prior = "pass";
            rows.clear();
            let mut killed = None;
            for phase in &self.image.pipeline.phases[group.phases.clone()] {
                let mut end = self.step(phase, data, log, run)?;
                rows.append(&mut end.out().rows);
                match end {
                    End::Killed { killed: k, .. } => {
                        killed = Some(k);
                        break;
                    }
                    End::Capped { cut, .. } => data.done.cuts.push(cut),
                    End::Stable(_) => {}
                }
            }
            let now: FxHashSet<Edge> = pass_edges(&data.session, from).collect();
            self.on(Event::Checkpoint {
                machine: "group",
                of,
                at: n,
                dirty: 0,
                edges: now.len(),
            });
            let stable = now == before;
            before = now;
            n += 1;
            match killed {
                Some(k) => {
                    data.done.kills.push(k);
                    break "killed";
                }
                None if stable => break "stable",
                None if n == group.max_passes => {
                    let cut = Stop::cut(group.name.clone(), "", n as u64, group.max_passes as u64);
                    data.done.cuts.push(cut);
                    break "capped";
                }
                None => {}
            }
        };
        data.done.rows.append(&mut rows);
        log.go("group", of, "pass", end, Some(n - 1));
        Ok(())
    }
}

fn pass_edges(session: &Session, from: (usize, usize)) -> impl Iterator<Item = Edge> + '_ {
    session.own[from.0..]
        .iter()
        .chain(&session.group[from.1..])
        .copied()
}

fn hosts(sets: &[Set]) -> Vec<u32> {
    let parts: Vec<Part> = sets.iter().map(Set::part).collect();
    let trees = Trees::Sets(&parts, u64::MAX);
    let all: usize = parts.iter().map(|p| p.len()).sum();
    (0..all as u32)
        .filter(|&ti| trees.get(Id::new(ti)).mount.is_none())
        .collect()
}
