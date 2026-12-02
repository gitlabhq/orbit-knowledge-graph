//! The two runs a client drives: one input's per-tree phases, and the
//! group-wide phases after them over a whole session.

use rustc_hash::FxHashSet;

use crate::checkpoint::Checkpoint;
use crate::config::Position;
use crate::machine::{self, End, Log, Machine, Mark, Transition};
use crate::program::Group;
use crate::sentinel::{Cut, Killed, Sentinel};
use crate::session::{Grouped, Reindexing, Session};
use crate::tree::{Building, Edge, Set, Tree};
use crate::{Counters, Engine, Error, Input, Phase, Pipeline, Row, run_phase};

/// What the group-wide phases produced.
#[derive(Default)]
pub struct GroupRun {
    /// Per tree set, the trees of the whole sets, the input set's left empty.
    pub sets: Vec<Vec<Tree>>,
    pub rows: Vec<Row>,
    /// The runs a phase stopped.
    pub skipped: Vec<Killed>,
    /// The limits the whole sets' sources reached.
    pub cuts: Vec<Cut>,
    pub log: Vec<Transition>,
    pub checkpoints: Vec<Checkpoint>,
    pub counters: Counters,
}

/// What the per-tree phases produced over one input.
pub struct InputRun {
    pub trees: Vec<Tree>,
    pub edges: Vec<Edge>,
    /// The phases that reached their round cap.
    pub cuts: Vec<Cut>,
    pub log: Vec<Transition>,
    pub counters: Counters,
}

pub(crate) struct Phases<'s> {
    pub(crate) sets: Vec<Set>,
    pub(crate) session: Session<Reindexing>,
    pub(crate) done: GroupRun,
    log: &'s Log,
}

#[derive(Clone, Copy)]
pub(crate) struct Resumed {
    pub(crate) pass: usize,
    pub(crate) from: usize,
}

type WholeSets = (Vec<Set>, Session<Reindexing>, Vec<Cut>);

impl Engine {
    /// Runs the per-tree phases over the tree built from one input; the
    /// trees of its group, frozen, their edges, and the phases that reached
    /// their round cap. A kill drops them all.
    pub fn run_tree(&self, tree: Tree<Building>, run: &Sentinel) -> Result<InputRun, Killed> {
        let label = tree.label.clone();
        let log = Log::new(self.config.log);
        let state = Machine::start(self, &log, &label, machine::Run::Phases);
        let ran = self.tree_phases(tree, run, &log);
        state.end(match ran {
            Ok(_) => machine::Run::Done,
            Err(_) => machine::Run::Failed,
        });
        let mut ran = ran?;
        ran.log = log.take();
        Ok(ran)
    }

    fn tree_phases(
        &self,
        tree: Tree<Building>,
        run: &Sentinel,
        log: &Log,
    ) -> Result<InputRun, Killed> {
        let (own, _) = self.pipeline.split();
        let input = self.symbols.input_set().index();
        let mut sets: Vec<Set> = self
            .symbols
            .tree_sets()
            .iter()
            .map(|_| Set::Frozen(Vec::new()))
            .collect();
        sets[input] = Set::Building(vec![tree]);
        let (mut edges, mut cuts) = (Vec::new(), Vec::new());
        let mut counters = Counters::default();
        let (builds, rest) = own.split_at(Pipeline::frozen(own));
        let mut walk = |phases: &[Phase], sets: &mut [Set]| {
            for phase in phases {
                let mut end = run_phase(phase, sets, &[], self, run, log)?;
                counters.add(&end.out().counters);
                match end {
                    End::Killed { killed, .. } => return Err(killed),
                    End::Capped { out, cut } => {
                        cuts.push(cut);
                        edges.extend(out.edges);
                    }
                    End::Stable(out) => edges.extend(out.edges),
                }
            }
            Ok(())
        };
        walk(builds, &mut sets)?;
        let mut group = match std::mem::replace(&mut sets[input], Set::Frozen(Vec::new())) {
            Set::Building(trees) => crate::tree::freeze_group(trees, &self.symbols),
            Set::Frozen(trees) => trees,
        };
        self.frontend.frozen(&mut group, &self.symbols);
        sets[input] = Set::Frozen(group);
        walk(rest, &mut sets)?;
        Ok(InputRun {
            trees: sets.swap_remove(input).into_frozen(),
            edges,
            cuts,
            log: Vec::new(),
            counters,
        })
    }

    /// Runs the group-wide phases over `session`'s trees and
    /// the whole sets their sources build from those trees and `inputs`.
    pub fn run_group(
        &self,
        session: Session<Reindexing>,
        inputs: &[Input<'_>],
        run: &Sentinel,
    ) -> Result<(Session<Grouped>, GroupRun), Killed> {
        let log = Log::new(self.config.log);
        let state = Machine::start(self, &log, "", machine::Run::Phases);
        let ran = self
            .whole_sets(session, inputs, run)
            .and_then(|(sets, session, cuts)| {
                let phases = Phases {
                    sets,
                    session,
                    done: GroupRun {
                        cuts,
                        ..GroupRun::default()
                    },
                    log: &log,
                };
                self.phases_from(self.pipeline.split().0.len(), None, phases, run)
            });
        state.end(match ran {
            Ok(_) => machine::Run::Done,
            Err(_) => machine::Run::Failed,
        });
        let (session, mut done) = ran?;
        done.log = log.take();
        Ok((session, done))
    }

    pub fn resume(
        &self,
        checkpoint: Checkpoint,
        run: &Sentinel,
    ) -> Result<(Session<Grouped>, GroupRun), Error> {
        if checkpoint.program != self.program_hash {
            return Err(Error(
                "a checkpoint resumes only the program that kept it".into(),
            ));
        }
        let group = self
            .pipeline
            .groups
            .iter()
            .find(|g| g.name == checkpoint.at.group)
            .ok_or_else(|| Error(format!("no group {}", checkpoint.at.group)))?;
        let log = Log::new(self.config.log);
        let state = Machine::start(self, &log, "", machine::Run::Phases);
        let (sets, session, done, resumed) = checkpoint.restore();
        let phases = Phases {
            sets,
            session,
            done,
            log: &log,
        };
        let ran = self.phases_from(group.phases.start, Some(resumed), phases, run);
        state.end(match ran {
            Ok(_) => machine::Run::Done,
            Err(_) => machine::Run::Failed,
        });
        let (session, mut done) = ran.map_err(|killed| Error(killed.to_string()))?;
        done.log = log.take();
        Ok((session, done))
    }

    fn whole_sets(
        &self,
        mut session: Session<Reindexing>,
        inputs: &[Input<'_>],
        run: &Sentinel,
    ) -> Result<WholeSets, Killed> {
        let input = self.symbols.input_set().index();
        let all: Vec<Input> = session
            .trees
            .iter()
            .map(|tree| Input {
                label: &tree.label,
                text: None,
            })
            .chain(inputs.iter().copied())
            .collect();
        let mut built: Vec<Option<Tree<Building>>> = Vec::new();
        let mut cuts = Vec::new();
        for set in 0..self.symbols.tree_sets().len() {
            let Some(source) = self.set_source(crate::Id::new(set as u32)) else {
                built.push(None);
                continue;
            };
            let (tree, limit) = source.build(&all, &self.symbols, &self.config, run)?;
            cuts.extend(limit);
            built.push(Some(tree));
        }
        drop(all);
        let sets = built
            .into_iter()
            .enumerate()
            .map(|(set, tree)| match set == input {
                true => Set::Frozen(std::mem::take(&mut session.trees)),
                false => Set::Building(tree.into_iter().collect()),
            })
            .collect();
        Ok((sets, session, cuts))
    }

    fn phases_from(
        &self,
        mut at: usize,
        mut resumed: Option<Resumed>,
        mut state: Phases<'_>,
        run: &Sentinel,
    ) -> Result<(Session<Grouped>, GroupRun), Killed> {
        while at < self.pipeline.phases.len() {
            match self.pipeline.group_at(at) {
                Some(group) => {
                    self.run_loop(group, resumed.take(), &mut state, run)?;
                    at = group.phases.end;
                }
                None => {
                    let mut end = self.step(&self.pipeline.phases[at], &mut state, run)?;
                    let done = &mut state.done;
                    done.rows.append(&mut end.out().rows);
                    match end {
                        End::Killed { killed, .. } => done.skipped.push(killed),
                        End::Capped { cut, .. } => done.cuts.push(cut),
                        End::Stable(_) => {}
                    }
                    at += 1;
                }
            }
        }
        let Phases {
            sets,
            mut session,
            mut done,
            ..
        } = state;
        let input = self.symbols.input_set().index();
        let mut sets: Vec<Vec<Tree>> = sets.into_iter().map(Set::into_frozen).collect();
        session.trees = std::mem::take(&mut sets[input]);
        done.sets = sets;
        Ok((session.grouped(), done))
    }

    fn step(&self, phase: &Phase, state: &mut Phases<'_>, run: &Sentinel) -> Result<End, Killed> {
        for (at, set) in state.sets.iter_mut().enumerate() {
            let walked = phase.walks.has(crate::Id::new(at as u32));
            let moved = match std::mem::replace(set, Set::Frozen(Vec::new())) {
                Set::Frozen(trees) if phase.builds() && walked => Set::Frozen(trees).thaw(),
                Set::Building(trees) if !phase.builds() => {
                    Set::Frozen(Set::Building(trees).into_frozen())
                }
                kept => kept,
            };
            *set = moved;
        }
        let session = &state.session;
        let mut end = run_phase(
            phase,
            &mut state.sets,
            &[&session.own, &session.group],
            self,
            run,
            state.log,
        )?;
        state.session.group.append(&mut end.out().edges);
        state.done.counters.add(&end.out().counters);
        Ok(end)
    }

    fn run_loop(
        &self,
        group: &Group,
        resumed: Option<Resumed>,
        state: &mut Phases<'_>,
        run: &Sentinel,
    ) -> Result<(), Killed> {
        let mut machine = Machine::start(self, state.log, &group.name, machine::Group::Start);
        let from = resumed.map_or(state.session.group.len(), |r| r.from);
        let mut n = resumed.map_or(0, |r| r.pass);
        let mut rows = Vec::new();
        let mut before: FxHashSet<Edge> = state.session.group[from..].iter().copied().collect();
        let end = loop {
            let at = Position {
                group: group.name.clone(),
                pass: n,
            };
            if resumed.is_none_or(|r| r.pass != n) && self.config.checkpoints.keeps(&at) {
                let kept = Checkpoint::keep(self, at, from, state);
                state.done.checkpoints.push(kept);
            }
            machine.go(machine::Group::Pass(n));
            rows.clear();
            let mut killed = None;
            for phase in &self.pipeline.phases[group.phases.clone()] {
                let mut end = self.step(phase, state, run)?;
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
            machine.checkpoint(Mark {
                machine: "group",
                of: &group.name,
                at: n,
                dirty: &[],
                edges: &state.session.group[from..],
            });
            n += 1;
            let now: FxHashSet<Edge> = state.session.group[from..].iter().copied().collect();
            let stable = now == before;
            before = now;
            match killed {
                Some(k) => {
                    state.done.skipped.push(k);
                    break machine::Group::Killed;
                }
                None if stable => break machine::Group::Stable,
                None if n == group.max_passes => {
                    state
                        .done
                        .cuts
                        .push(Cut::new(group.name.clone(), "", n, group.max_passes));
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
