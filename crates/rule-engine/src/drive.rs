//! The two runs a client drives: one input's per-tree phases, and the
//! group-wide phases after them over a whole session.

use rustc_hash::FxHashSet;

use crate::machine::{self, Checkpoint, End, Machine};
use crate::program::Group;
use crate::sentinel::{Cut, Killed, Sentinel};
use crate::session::{Grouped, Reindexing, Session};
use crate::tree::{Building, Edge, Set, Tree};
use crate::{Engine, Input, Phase, Pipeline, Row, run_phase};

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
}

/// What the per-tree phases produced over one input.
pub struct InputRun {
    pub trees: Vec<Tree>,
    pub edges: Vec<Edge>,
    /// The phases that reached their round cap.
    pub cuts: Vec<Cut>,
}

impl Engine {
    /// Runs the per-tree phases over the tree built from one input; the
    /// trees of its group, frozen, their edges, and the phases that reached
    /// their round cap. A kill drops them all.
    pub fn run_tree(&self, tree: Tree<Building>, run: &Sentinel) -> Result<InputRun, Killed> {
        let label = tree.label.clone();
        let state = Machine::start(self, &label, machine::Run::Phases);
        let ran = self.tree_phases(tree, run);
        state.end(match ran {
            Ok(_) => machine::Run::Done,
            Err(_) => machine::Run::Failed,
        });
        ran
    }

    fn tree_phases(&self, tree: Tree<Building>, run: &Sentinel) -> Result<InputRun, Killed> {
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
        let (builds, rest) = own.split_at(Pipeline::frozen(own));
        let mut walk = |phases: &[Phase], sets: &mut [Set]| {
            for phase in phases {
                match run_phase(phase, sets, &[], self, run)? {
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
        let state = Machine::start(self, "", machine::Run::Phases);
        let ran = self.group_phases(session, inputs, run);
        state.end(match ran {
            Ok(_) => machine::Run::Done,
            Err(_) => machine::Run::Failed,
        });
        ran
    }

    fn group_phases(
        &self,
        mut session: Session<Reindexing>,
        inputs: &[Input<'_>],
        run: &Sentinel,
    ) -> Result<(Session<Grouped>, GroupRun), Killed> {
        let (own, rest) = self.pipeline.split();
        let input = self.symbols.input_set().index();
        let mut done = GroupRun::default();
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
        for set in 0..self.symbols.tree_sets().len() {
            let Some(source) = self.set_source(crate::Id::new(set as u32)) else {
                built.push(None);
                continue;
            };
            let (tree, limit) = source.build(&all, &self.symbols, &self.config, run)?;
            done.cuts.extend(limit);
            built.push(Some(tree));
        }
        drop(all);
        let mut sets: Vec<Set> = built
            .into_iter()
            .enumerate()
            .map(|(set, tree)| match set == input {
                true => Set::Frozen(std::mem::take(&mut session.trees)),
                false => Set::Building(tree.into_iter().collect()),
            })
            .collect();
        let mut at = own.len();
        while at < own.len() + rest.len() {
            match self.pipeline.group_at(at) {
                Some(group) => {
                    self.run_loop(group, &mut sets, &mut session, &mut done, run)?;
                    at = group.phases.end;
                }
                None => {
                    let mut end =
                        self.step(&self.pipeline.phases[at], &mut sets, &mut session, run)?;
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
        let mut sets: Vec<Vec<Tree>> = sets.into_iter().map(Set::into_frozen).collect();
        session.trees = std::mem::take(&mut sets[input]);
        done.sets = sets;
        Ok((session.grouped(), done))
    }

    fn step(
        &self,
        phase: &Phase,
        sets: &mut [Set],
        session: &mut Session<Reindexing>,
        run: &Sentinel,
    ) -> Result<End, Killed> {
        for (at, set) in sets.iter_mut().enumerate() {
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
        let mut end = run_phase(phase, sets, &[&session.own, &session.group], self, run)?;
        let edges = &mut end.out().edges;
        match phase.per_tree() {
            true => session.own.append(edges),
            false => session.group.append(edges),
        }
        Ok(end)
    }

    fn run_loop(
        &self,
        group: &Group,
        sets: &mut [Set],
        session: &mut Session<Reindexing>,
        done: &mut GroupRun,
        run: &Sentinel,
    ) -> Result<(), Killed> {
        let mut state = Machine::start(self, &group.name, machine::Group::Start);
        let from = (session.own.len(), session.group.len());
        let mut rows = Vec::new();
        let mut n = 0;
        let mut before: FxHashSet<Edge> = FxHashSet::default();
        let end = loop {
            state.go(machine::Group::Pass(n));
            rows.clear();
            let mut killed = None;
            for phase in &self.pipeline.phases[group.phases.clone()] {
                let mut end = self.step(phase, sets, session, run)?;
                rows.append(&mut end.out().rows);
                match end {
                    End::Killed { killed: k, .. } => {
                        killed = Some(k);
                        break;
                    }
                    End::Capped { cut, .. } => done.cuts.push(cut),
                    End::Stable(_) => {}
                }
            }
            let edges: Vec<Edge> = session.own[from.0..]
                .iter()
                .chain(&session.group[from.1..])
                .copied()
                .collect();
            state.checkpoint(Checkpoint {
                machine: "group",
                of: &group.name,
                at: n,
                dirty: &[],
                edges: &edges,
            });
            n += 1;
            let now: FxHashSet<Edge> = edges.into_iter().collect();
            let stable = now == before;
            before = now;
            match killed {
                Some(k) => {
                    done.skipped.push(k);
                    break machine::Group::Killed;
                }
                None if stable => break machine::Group::Stable,
                None if n == crate::MAX_FIXPOINT_ROUNDS as usize => {
                    done.cuts.push(Cut::new(
                        group.name.clone(),
                        "",
                        n,
                        crate::MAX_FIXPOINT_ROUNDS as usize,
                    ));
                    break machine::Group::Capped;
                }
                None => {}
            }
        };
        done.rows.append(&mut rows);
        state.end(end);
        Ok(())
    }
}
