use std::ops::Range;
use std::time::Instant;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::node::{self, End};
use crate::exec::session::{Fingerprint, Session};
use crate::exec::store::Shared;
use crate::exec::{Engine, Input, Parsed, Report, Route};
use crate::observe::Event;
use crate::plan::{Again, At, Seq};
use crate::program::Match;
use crate::sentinel::schedule::Scheduler;
use crate::sentinel::{Meter, Stop};
use crate::tree::{Building, Edge, NodeSpec, Part, Set, Tree, TreeBuilder, Trees};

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

/// The trees, edges and shared indexes one run of pipeline nodes reads and writes.
struct Stage {
    sets: Vec<Set>,
    session: Session,
    done: Report,
    shared: Shared,
}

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
        let (listed, removed) = session.diff(&entries);
        let source = open(&listed)?;
        let mut report = Report {
            removed,
            ..Report::default()
        };
        let changed: FxHashSet<&str> = listed.iter().map(String::as_str).collect();
        let present: Vec<(&str, About)> = (entries.iter())
            .filter_map(|(label, _)| Some((*label, source.about(label)?)))
            .collect();
        let config = &self.image.config;
        let take = match config.max_inputs {
            0 => usize::MAX,
            n => n,
        };
        let mut outcomes: FxHashMap<String, Outcome> = FxHashMap::default();
        let mut parse = Vec::new();
        let candidates = (present.iter())
            .filter(|(label, about)| about.skip.is_none() && self.frontend.candidate(label))
            .take(take);
        for &(label, _) in candidates {
            if !changed.contains(label) || !self.reads(label) {
                continue;
            }
            match source.read(label) {
                Some(text) => parse.push((label, text)),
                None => _ = outcomes.insert(label.to_string(), self.unread(label, &mut report)),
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
                None => _ = outcomes.insert(label.to_string(), self.unread(label, &mut report)),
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
        let (session, done) = self.group_phases(session, done, limits)?;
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
        (self.image.pipeline.stubs.as_ref())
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

    fn stage(&self, sets: Vec<Set>, session: Session, done: Report) -> Stage {
        let lens: Vec<usize> = sets.iter().map(Set::len).collect();
        Stage {
            shared: Shared::new(self.image.pipeline.index_count, &lens),
            sets,
            session,
            done,
        }
    }

    fn run_tree(&self, tree: Tree<Building>, limits: &Meter) -> Ran {
        let input = self.image.declared.input_set().index();
        let mut sets: Vec<Set> = (0..self.image.declared.tree_sets.len())
            .map(|_| Set::Frozen(Vec::new()))
            .collect();
        sets[input] = Set::Building(vec![tree]);
        let mut stage = self.stage(sets, Session::default(), Report::default());
        self.run(0..self.split(), &mut stage, limits, true)?;
        let Stage {
            mut sets,
            session,
            done,
            ..
        } = stage;
        let trees = self.freeze_set(std::mem::replace(&mut sets[input], Set::Frozen(Vec::new())));
        let mut edges = session.own;
        edges.extend(session.group);
        Ok((trees, edges, done))
    }

    fn group_phases(
        &self,
        mut session: Session,
        mut done: Report,
        limits: &Meter,
    ) -> Result<(Session, Report), Stop> {
        let all: Vec<Input> = (session.trees.iter())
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
                limits,
            )?;
            done.cuts.extend(cut);
            built.push(vec![tree]);
        }
        drop(all);
        let input = self.image.declared.input_set().index();
        let sets = (built.into_iter().enumerate())
            .map(|(set, trees)| match set == input {
                true => Set::Frozen(std::mem::take(&mut session.trees)),
                false => Set::Building(trees),
            })
            .collect();
        let mut stage = self.stage(sets, session, done);
        let all = self.split()..self.image.plan.node(self.image.plan.root).children.len();
        self.run(all, &mut stage, limits, false)?;
        let Stage {
            mut sets,
            mut session,
            done,
            ..
        } = stage;
        session.trees =
            self.freeze_set(std::mem::replace(&mut sets[input], Set::Frozen(Vec::new())));
        session.sets = sets.into_iter().map(Set::into_frozen).collect();
        session.input = input;
        Ok((session, done))
    }

    /// The per-tree prefix of the pipeline: children before the first group or shared phase.
    fn split(&self) -> usize {
        let plan = &self.image.plan;
        let children = &plan.node(plan.root).children;
        (children.iter())
            .position(|&c| match plan.seq(c) {
                Seq::Phase(phase) => !phase.per_tree(),
                _ => true,
            })
            .unwrap_or(children.len())
    }

    /// The pipeline seq: its children in `then` order.
    fn run(
        &self,
        children: Range<usize>,
        stage: &mut Stage,
        limits: &Meter,
        per_tree: bool,
    ) -> Result<(), Stop> {
        let plan = &self.image.plan;
        for &at in &plan.node(plan.root).children[children] {
            if let Seq::Group { .. } = plan.seq(at) {
                self.group(at, stage, limits)?;
                continue;
            }
            let mut end = self.step(at, stage, limits)?;
            if !per_tree {
                stage.done.rows.append(&mut end.out().rows);
            }
            match end {
                End::Killed { killed, .. } if per_tree => return Err(killed),
                End::Killed { killed, .. } => stage.done.kills.push(killed),
                End::Capped { cut, .. } => stage.done.cuts.push(cut),
                End::Stable(_) => {}
            }
        }
        Ok(())
    }

    fn step(&self, at: At, stage: &mut Stage, limits: &Meter) -> Result<End, Stop> {
        let phase = self.image.plan.phase(at);
        let input = self.image.declared.input_set();
        for (k, set) in stage.sets.iter_mut().enumerate() {
            let walked = phase.walks.has(Id::new(k as u32));
            let reshaped = match std::mem::replace(set, Set::Frozen(Vec::new())) {
                frozen @ Set::Frozen(_) if phase.builds && walked => (frozen.thaw(), true),
                Set::Building(trees) if !phase.builds && k == input.index() => {
                    (Set::Frozen(self.freeze_set(Set::Building(trees))), true)
                }
                Set::Building(trees) if !phase.builds => {
                    (Set::Frozen(Set::Building(trees).into_frozen()), true)
                }
                kept => (kept, false),
            };
            *set = reshaped.0;
            if reshaped.1 {
                stage.shared.dirty(k, set.len());
            }
        }
        let session = &mut stage.session;
        let mut end = match phase.builds && phase.walks.has(input) {
            true => {
                let before = hosts(&stage.sets);
                let mut end =
                    node::phase(self, at, &mut stage.sets, &[], &mut stage.shared, limits)?;
                let after = hosts(&stage.sets);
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
                node::phase(self, at, &mut stage.sets, &base, &mut stage.shared, limits)?
            }
        };
        let edges = &mut end.out().edges;
        match phase.per_tree() {
            true => session.own.append(edges),
            false => session.group.append(edges),
        }
        stage.done.counters.add(&end.out().counters);
        Ok(end)
    }

    /// A group seq: its phases in order, looping back while a pass changes the edges, up to `max_passes`.
    fn group(&self, at: At, stage: &mut Stage, limits: &Meter) -> Result<(), Stop> {
        let plan = &self.image.plan;
        let Some(Again::EdgesChanged(max_passes)) = plan.node(at).again else {
            unreachable!("a group loops back on changed edges")
        };
        let Seq::Group { name, .. } = plan.seq(at) else {
            unreachable!("{at} is a group")
        };
        let from = (stage.session.own.len(), stage.session.group.len());
        let mut rows = Vec::new();
        let mut before: FxHashSet<Edge> = pass_edges(&stage.session, from).collect();
        let mut n = 0;
        loop {
            self.on(Event::Node {
                at,
                tree: "",
                begin: true,
            });
            rows.clear();
            let mut killed = None;
            for &phase in &plan.node(at).children {
                let mut end = self.step(phase, stage, limits)?;
                rows.append(&mut end.out().rows);
                match end {
                    End::Killed { killed: k, .. } => {
                        killed = Some(k);
                        break;
                    }
                    End::Capped { cut, .. } => stage.done.cuts.push(cut),
                    End::Stable(_) => {}
                }
            }
            let now: FxHashSet<Edge> = pass_edges(&stage.session, from).collect();
            self.on(Event::Checkpoint {
                machine: "group",
                of: name,
                at: n,
                dirty: 0,
                edges: now.len(),
            });
            self.on(Event::Node {
                at,
                tree: "",
                begin: false,
            });
            let stable = now == before;
            before = now;
            n += 1;
            match killed {
                Some(k) => {
                    stage.done.kills.push(k);
                    break;
                }
                None if stable => break,
                None if n == max_passes => {
                    let cut = Stop::cut(name.clone(), "", n as u64, max_passes as u64);
                    stage.done.cuts.push(cut);
                    break;
                }
                None => {}
            }
        }
        stage.done.rows.append(&mut rows);
        Ok(())
    }

    fn freeze_set(&self, trees: Set) -> Vec<Tree> {
        let trees = match trees {
            Set::Building(trees) => trees,
            Set::Frozen(trees) => return trees,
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
}

fn pass_edges(session: &Session, from: (usize, usize)) -> impl Iterator<Item = Edge> + '_ {
    (session.own[from.0..].iter())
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
