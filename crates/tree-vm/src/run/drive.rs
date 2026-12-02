use rustc_hash::FxHashSet;

use crate::base::error::Error;
use crate::observe::Event;
use crate::program::Group;
use crate::program::Phase;
use crate::program::Pipeline;
use crate::run::Engine;
use crate::run::Input;
use crate::run::machine::{self, End, Log, Machine};
use crate::run::reindex::{RunData, Step};
use crate::run::report::Report;
use crate::sentinel::config::Position;
use crate::sentinel::{Meter, Stop};
use crate::session::{Grouped, Reindexing, Session};
use crate::tree::{Building, Edge, Set, Tree};

#[derive(Clone, Copy)]
pub(crate) struct Resumed {
    pub(crate) pass: usize,
    pub(crate) from: (usize, usize),
}

type WholeSets = (Vec<Set>, Session<Reindexing>, Vec<Stop>);

impl Engine {
    pub(crate) fn run_tree(
        &self,
        tree: Tree<Building>,
        run: &Meter,
        report: &mut Report,
    ) -> Result<(Vec<Tree>, Vec<Edge>), Stop> {
        let label = tree.label.clone();
        let log = Log::new(self.image.config.log && Report::KEEPS);
        let state = Machine::start(self, &log, &label, machine::Run::Phases);
        let ran = self.tree_phases(tree, run, &log, report);
        state.end(match ran {
            Ok(_) => machine::Run::Done,
            Err(_) => machine::Run::Failed,
        });
        report.log(log.take());
        ran
    }

    fn tree_phases(
        &self,
        tree: Tree<Building>,
        run: &Meter,
        log: &Log,
        report: &mut Report,
    ) -> Result<(Vec<Tree>, Vec<Edge>), Stop> {
        let (own, _) = self.image.pipeline.split();
        let input = self.image.declared.input_set().index();
        let mut sets: Vec<Set> = self
            .image
            .declared
            .tree_sets
            .iter()
            .map(|_| Set::frozen(Vec::new()))
            .collect();
        sets[input] = Set::Building(vec![tree]);
        let mut edges = Vec::new();
        let (builds, rest) = own.split_at(Pipeline::frozen(own));
        let mut walk = |phases: &[Phase], sets: &mut [Set]| {
            for phase in phases {
                let mut end = self.walker.phase(phase, sets, &[], self, run, log)?;
                report.counters.add(&end.out().counters);
                match end {
                    End::Killed { killed, .. } => return Err(killed),
                    End::Capped { out, cut } => {
                        report.cuts.push(cut);
                        edges.extend(out.edges);
                    }
                    End::Stable(out) => edges.extend(out.edges),
                }
            }
            Ok(())
        };
        walk(builds, &mut sets)?;
        let trees = std::mem::replace(&mut sets[input], Set::frozen(Vec::new()));
        sets[input] = Set::frozen(self.freeze_input(trees));
        walk(rest, &mut sets)?;
        Ok((sets.swap_remove(input).into_frozen(), edges))
    }

    pub(crate) fn group_phases(
        &self,
        data: RunData,
        run: &Meter,
    ) -> Result<(Session<Grouped>, Report), Stop> {
        let log = Log::new(self.image.config.log && Report::KEEPS);
        let state = Machine::start(self, &log, "", machine::Run::Phases);
        let RunData { session, done, .. } = data;
        let ran = self
            .whole_sets(session, run)
            .and_then(|(sets, session, cuts)| {
                let mut done = done;
                done.cuts.extend(cuts);
                let data = RunData {
                    sets,
                    session,
                    done,
                };
                self.phases_from(self.image.pipeline.split().0.len(), None, data, &log, run)
            });
        state.end(match ran {
            Ok(_) => machine::Run::Done,
            Err(_) => machine::Run::Failed,
        });
        let (session, mut done) = ran?;
        done.log(log.take());
        Ok((session, done))
    }

    pub(crate) fn resume_phases(
        &self,
        data: RunData,
        at: Position,
        from: (usize, usize),
        run: &Meter,
    ) -> Result<(Session<Grouped>, Report), Error> {
        let group = self
            .image
            .pipeline
            .groups
            .iter()
            .find(|g| g.name == at.group)
            .ok_or_else(|| Error::new("unknown_group", format!("no group {}", at.group)))?;
        let log = Log::new(self.image.config.log && Report::KEEPS);
        let state = Machine::start(self, &log, "", machine::Run::Phases);
        let resumed = Resumed {
            pass: at.pass,
            from,
        };
        let ran = self.phases_from(group.phases.start, Some(resumed), data, &log, run);
        state.end(match ran {
            Ok(_) => machine::Run::Done,
            Err(_) => machine::Run::Failed,
        });
        let (session, mut done) = ran.map_err(|killed| Error::new("killed", killed.to_string()))?;
        done.log(log.take());
        Ok((session, done))
    }

    fn whole_sets(&self, mut session: Session<Reindexing>, run: &Meter) -> Result<WholeSets, Stop> {
        let input = self.image.declared.input_set().index();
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
        let mut built: Vec<Option<Tree<Building>>> = Vec::new();
        let mut cuts = Vec::new();
        for set in 0..self.image.declared.tree_sets.len() {
            let Some(name) = self.sets[set] else {
                built.push(None);
                continue;
            };
            let (crate::tree::TreeBuilder(tree), limit) = self.frontend.build(
                crate::run::Route::Set(name),
                &all,
                self.vocab(),
                &self.image.config,
                run,
            )?;
            cuts.extend(limit);
            built.push(Some(tree));
        }
        drop(all);
        let sets = built
            .into_iter()
            .enumerate()
            .map(|(set, tree)| match set == input {
                true => Set::frozen(std::mem::take(&mut session.trees)),
                false => Set::Building(tree.into_iter().collect()),
            })
            .collect();
        Ok((sets, session, cuts))
    }

    fn phases_from(
        &self,
        mut at: usize,
        mut resumed: Option<Resumed>,
        mut state: RunData,
        log: &Log,
        run: &Meter,
    ) -> Result<(Session<Grouped>, Report), Stop> {
        while at < self.image.pipeline.phases.len() {
            match self.image.pipeline.group_at(at) {
                Some(group) => {
                    self.run_loop(group, resumed.take(), &mut state, log, run)?;
                    at = group.phases.end;
                }
                None => {
                    let mut end =
                        self.step(&self.image.pipeline.phases[at], &mut state, log, run)?;
                    let done = &mut state.done;
                    done.rows.append(&mut end.out().rows);
                    match end {
                        End::Killed { killed, .. } => done.kills.push(killed),
                        End::Capped { cut, .. } => done.cuts.push(cut),
                        End::Stable(_) => {}
                    }
                    at += 1;
                }
            }
        }
        let RunData {
            sets,
            mut session,
            done,
        } = state;
        let input = self.image.declared.input_set().index();
        let mut sets = sets;
        let trees = std::mem::replace(&mut sets[input], Set::frozen(Vec::new()));
        session.trees = self.freeze_input(trees);
        session.sets = sets.into_iter().map(Set::into_frozen).collect();
        session.input = input;
        let (_, group) = self.image.pipeline.split();
        let walked = group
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
        Ok((session.grouped(), done))
    }

    fn step(
        &self,
        phase: &Phase,
        state: &mut RunData,
        log: &Log,
        run: &Meter,
    ) -> Result<End, Stop> {
        let input = self.image.declared.input_set();
        for (at, set) in state.sets.iter_mut().enumerate() {
            let walked = phase.walks.has(crate::base::id::Id::new(at as u32));
            let moved = match std::mem::replace(set, Set::frozen(Vec::new())) {
                frozen @ Set::Frozen { .. } if phase.builds() && walked => frozen.thaw(),
                Set::Building(trees) if !phase.builds() && at == input.index() => {
                    Set::frozen(self.freeze_input(Set::Building(trees)))
                }
                Set::Building(trees) if !phase.builds() => {
                    Set::frozen(Set::Building(trees).into_frozen())
                }
                kept => kept,
            };
            *set = moved;
        }
        let mounts = phase.builds() && phase.walks.has(input);
        let session = &mut state.session;
        let mut end = match mounts {
            true => {
                let before = hosts(&state.sets);
                let end = self
                    .walker
                    .phase(phase, &mut state.sets, &[], self, run, log)?;
                let after = hosts(&state.sets);
                if before != after {
                    let to = |ti: crate::base::id::Id<Tree>| {
                        let g = before.partition_point(|&s| s <= ti.get()) - 1;
                        crate::base::id::Id::new(after[g] + ti.get() - before[g])
                    };
                    let data: &mut crate::session::SessionData = session;
                    for e in data.own.iter_mut().chain(&mut data.group) {
                        (e.from_tree, e.to_tree) = (to(e.from_tree), to(e.to_tree));
                    }
                }
                let mut end = end;
                let known: FxHashSet<Edge> = session.edges().copied().collect();
                end.out().edges.retain(|e| !known.contains(e));
                end
            }
            false => self.walker.phase(
                phase,
                &mut state.sets,
                &[&session.own, &session.group],
                self,
                run,
                log,
            )?,
        };
        let edges = &mut end.out().edges;
        match phase.per_tree() {
            true => session.own.append(edges),
            false => session.group.append(edges),
        }
        state.done.counters.add(&end.out().counters);
        Ok(end)
    }

    fn freeze_input(&self, trees: Set) -> Vec<Tree> {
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
        resumed: Option<Resumed>,
        state: &mut RunData,
        log: &Log,
        run: &Meter,
    ) -> Result<(), Stop> {
        let mut machine = Machine::start(self, log, &group.name, machine::Group::Start);
        let from = resumed.map_or((state.session.own.len(), state.session.group.len()), |r| {
            r.from
        });
        let mut n = resumed.map_or(0, |r| r.pass);
        let mut rows = Vec::new();
        let mut before: FxHashSet<Edge> = pass_edges(&state.session, from).into_iter().collect();
        let end = loop {
            let at = Position {
                group: group.name.clone(),
                pass: n,
            };
            if Report::KEEPS
                && resumed.is_none_or(|r| r.pass != n)
                && self.image.config.checkpoints.keeps(&at)
            {
                let kept = Step::kept(self, at, from, state);
                state.done.keep(kept);
            }
            machine.go(machine::Group::Pass(n));
            rows.clear();
            let mut killed = None;
            for phase in &self.image.pipeline.phases[group.phases.clone()] {
                let mut end = self.step(phase, state, log, run)?;
                rows.append(&mut end.out().rows);
                match end {
                    End::Killed { killed: k, .. } => {
                        killed = Some(k);
                        break;
                    }
                    End::Capped { cut, .. } => state.done.cuts.push(cut),
                    End::Stable(_) => {}
                }
            }
            let edges = pass_edges(&state.session, from);
            self.on(Event::Checkpoint {
                machine: "group",
                of: &group.name,
                at: n,
                dirty: 0,
                edges: edges.len(),
            });
            n += 1;
            let now: FxHashSet<Edge> = edges.into_iter().collect();
            let stable = now == before;
            before = now;
            match killed {
                Some(k) => {
                    state.done.kills.push(k);
                    break machine::Group::Killed;
                }
                None if stable => break machine::Group::Stable,
                None if n == group.max_passes => {
                    state.done.cuts.push(Stop::cut(
                        group.name.clone(),
                        "",
                        n as u64,
                        group.max_passes as u64,
                    ));
                    break machine::Group::Capped;
                }
                None => {}
            }
        };
        state.done.rows.append(&mut rows);
        machine.end(end);
        Ok(())
    }
}

fn pass_edges(session: &Session<Reindexing>, from: (usize, usize)) -> Vec<Edge> {
    session.own[from.0..]
        .iter()
        .chain(&session.group[from.1..])
        .copied()
        .collect()
}

fn hosts(sets: &[Set]) -> Vec<u32> {
    let parts: Vec<crate::tree::Part> = sets.iter().map(Set::part).collect();
    let trees = crate::tree::Trees::Sets(&parts, u64::MAX);
    let all: usize = parts.iter().map(|p| p.len()).sum();
    (0..all as u32)
        .filter(|&ti| trees.get(crate::base::id::Id::new(ti)).mount.is_none())
        .collect()
}
