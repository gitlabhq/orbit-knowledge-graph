//! The two runs a client drives: one input's per-tree phases, and the
//! group-wide phases after them over a whole session.

use crate::sentinel::{Cut, Killed, Sentinel};
use crate::session::{Reindexing, Session};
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

impl Engine {
    /// Runs the per-tree phases over the tree built from one input; the
    /// trees of its group, frozen, and their edges. A kill drops them all.
    pub fn run_tree(
        &self,
        tree: Tree<Building>,
        run: &Sentinel,
    ) -> Result<(Vec<Tree>, Vec<Edge>), Killed> {
        let (own, _) = self.pipeline.split();
        let input = self.symbols.input_set().index();
        let mut sets: Vec<Set> = self
            .symbols
            .tree_sets()
            .iter()
            .map(|_| Set::Frozen(Vec::new()))
            .collect();
        sets[input] = Set::Building(vec![tree]);
        let mut edges = Vec::new();
        let (builds, rest) = own.split_at(Pipeline::frozen(own));
        let mut walk = |phases: &[Phase], sets: &mut [Set]| {
            for phase in phases {
                let ran = run_phase(phase, sets, &[], self, run)?;
                if let crate::machine::End::Killed(killed) = ran.end {
                    return Err(killed);
                }
                edges.extend(ran.out.edges);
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
        Ok((sets.swap_remove(input).into_frozen(), edges))
    }

    /// Runs the group-wide phases over `session`'s trees and
    /// the whole sets their sources build from those trees and `inputs`.
    pub fn run_group(
        &self,
        session: &mut Session<Reindexing>,
        inputs: &[Input<'_>],
        run: &Sentinel,
    ) -> Result<GroupRun, Killed> {
        let (_, rest) = self.pipeline.split();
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
        let (builds, after) = rest.split_at(Pipeline::frozen(rest));
        let mut walk = |phases: &[Phase], sets: &mut [Set]| -> Result<(), Killed> {
            for phase in phases {
                let ran = run_phase(phase, sets, &[&session.own, &session.group], self, run)?;
                done.skipped.extend(ran.end.killed());
                done.rows.extend(ran.out.rows);
                session.group.extend(ran.out.edges);
            }
            Ok(())
        };
        walk(builds, &mut sets)?;
        let mut sets: Vec<Set> = sets
            .into_iter()
            .map(|set| Set::Frozen(set.into_frozen()))
            .collect();
        walk(after, &mut sets)?;
        let mut sets: Vec<Vec<Tree>> = sets.into_iter().map(Set::into_frozen).collect();
        session.trees = std::mem::take(&mut sets[input]);
        done.sets = sets;
        Ok(done)
    }
}
