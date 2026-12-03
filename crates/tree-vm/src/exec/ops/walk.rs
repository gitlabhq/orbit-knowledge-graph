use std::rc::Rc;

use rustc_hash::FxHashSet;

use crate::base::id::Id;
use crate::exec::edit;
use crate::exec::ops::{Held, Op, Run, Writes};
use crate::exec::res::{Delta, Pieces, cells};
use crate::plan::{At, Res, Walk as Pass};
use crate::program::TreeSets;
use crate::program::counters::Counters;
use crate::sentinel::{Meter, Stop};
use crate::tree::value::{Loc, Val};
use crate::tree::{NodeSpec, Slot, Tree, Trees, tree_id};
use crate::vm::{TreeState, View, Vm};

/// The walk op: over one slot, each tree, its own first and then those mounted into it, runs the
/// passes its rule sets pick, and then its started modules finish.
pub(crate) struct Walk;

impl Op for Walk {
    fn partitions(&self, run: &Run<'_>, at: At) -> Vec<u32> {
        run.slots(run.node(at).fan_out)
    }

    fn call(&self, run: &Run<'_>, at: At, part: u32, held: Option<&mut Held>) -> Writes {
        task(run, at, part, held)
    }

    fn set(
        &self,
        run: &mut Run<'_>,
        at: At,
        part: u32,
        writes: Writes,
    ) -> Result<Vec<Delta>, Stop> {
        let Writes::Walk {
            done,
            edges,
            reads,
            rows,
            counters,
            ..
        } = writes
        else {
            unreachable!("a walk writes walk output")
        };
        if let Err(stop) = done {
            if run.limits.cancelled() {
                return Err(stop);
            }
            run.stopped(at, part, stop);
            return Ok(Vec::new());
        }
        run.rows.set((at, part), rows, counters);
        let owner = match run.node(at).fan_out {
            Some(Res::Parsed) => (false, part, at),
            _ => (true, at, part),
        };
        let attributes = &run.engine.image.runtime.declared.edge_attributes;
        let delta = run.session.edges.set(owner, edges, reads, attributes);
        if delta.is_some() {
            run.epochs.bump(Res::Edges);
        }
        Ok(delta.into_iter().collect())
    }
}

fn task(run: &Run<'_>, at: At, s: u32, mut held: Option<&mut (Slot, Pieces)>) -> Writes {
    let engine = run.engine;
    let node = run.node(at);
    let program = engine
        .image
        .plan
        .program(at)
        .expect("a walk node runs a program");
    let limit = engine.image.plan.limit(at);
    let scope = run.scope.as_ref().unwrap_or(run.limits);
    let read = Run::sets(&node.reads).0
        & !held
            .as_ref()
            .map_or(0, |(slot, _)| TreeSets::only(slot.set).0);
    let at_slot = Seat {
        slots: &run.session.trees.slots,
        s,
        read,
    };
    let name = at_slot.slot(&held).trees[0].name.clone();
    let meter = scope.enter(
        limit.map_or("", |l| l.label),
        limit.and_then(|l| l.tree),
        &name,
        Some(s),
    );
    let view = View {
        engine,
        program,
        meter: &meter,
        graph: run.graph.as_ref(),
        index: Some(&run.index),
        own: held.as_ref().map(|(slot, _)| slot.set),
    };
    let (mut edges, mut reads, mut rows, mut counters, mut wrote) = (
        Vec::new(),
        FxHashSet::default(),
        Vec::new(),
        Counters::default(),
        false,
    );
    let mut k = 0;
    while k < at_slot.slot(&held).trees.len() {
        let ti = tree_id(s, k);
        let mut st = TreeState::new(engine.hooks.len());
        let picks: Vec<(usize, bool)> = {
            let (trees, _) = at_slot.trees(&held);
            let tree = trees.get(ti);
            let host = tree
                .mount
                .map(|m| (engine.rules_of(trees.get(Id::new(ti.get() - m.pos))), true));
            host.into_iter()
                .chain([(engine.rules_of(tree), false)])
                .collect()
        };
        'walks: for (rules, mounted) in picks {
            for walk in program.walks(rules, mounted) {
                let mut at = Walking {
                    view: &view,
                    ti,
                    k,
                    rules,
                    walk,
                    st: &mut st,
                    wrote: &mut wrote,
                };
                if !at.run(&mut held, &at_slot) {
                    break 'walks;
                }
            }
        }
        let (trees, own_pieces) = at_slot.trees(&held);
        let rules = engine.rules_of(trees.get(ti));
        let started: Vec<usize> = (0..st.states.len())
            .filter(|&m| st.states[m].is_some())
            .collect();
        for slot in started.into_iter().rev() {
            let mut vm = Vm {
                view: &view,
                trees,
                own_pieces,
                ti,
                rules,
                st: &mut st,
            };
            (engine.hooks[slot].finish)(&mut vm, slot as u8);
        }
        let made = std::mem::take(&mut st.out);
        edges.extend(made.edges);
        rows.extend(made.rows);
        reads.extend(made.reads);
        let tree = &trees.get(ti).name;
        let registry = &engine.image.runtime.registry;
        for (id, counts) in made.counts.into_iter().enumerate() {
            if counts != Default::default() {
                let id = Id::new(id as u32);
                let function = match registry.def_of(id) {
                    Some(d) => engine.image.plan.defs[d].name.clone(),
                    None => format!("{}.{}", registry.module_of(id), registry.function(id).name),
                };
                counters
                    .entries
                    .insert((tree.clone(), node.name.clone(), function), counts);
            }
        }
        if made.fires > 0 {
            *counters.fires.entry(tree.clone()).or_default() += made.fires;
        }
        if let Some((slot, _)) = held.as_deref_mut() {
            slot.trees[k].recycle();
        }
        if let Some(stop) = meter.take() {
            return Writes::Walk {
                done: Err(stop),
                edges,
                reads,
                rows,
                counters,
                wrote,
            };
        }
        k += 1;
    }
    Writes::Walk {
        done: Ok(()),
        edges,
        reads,
        rows,
        counters,
        wrote,
    }
}

/// One walk over one tree.
struct Walking<'w, 'v> {
    view: &'w View<'v>,
    ti: Id<Tree>,
    k: usize,
    rules: usize,
    walk: &'v Pass,
    st: &'w mut TreeState,
    wrote: &'w mut bool,
}

type Seated<'h> = Option<&'h mut Held>;

/// Where a partition's trees are seen from: the held slot apart, or the shared store.
struct Seat<'r> {
    slots: &'r [Option<Slot>],
    s: u32,
    read: u64,
}

impl<'r> Seat<'r> {
    fn slot<'a>(&self, held: &'a Seated<'_>) -> &'a Slot
    where
        'r: 'a,
    {
        match held {
            Some((slot, _)) => slot,
            None => self.slots[self.s as usize].as_ref().expect("a live slot"),
        }
    }

    fn trees<'a>(&self, held: &'a Seated<'_>) -> (Trees<'a>, Option<(u32, &'a Pieces)>)
    where
        'r: 'a,
    {
        let (slots, s, read) = (self.slots, self.s, self.read);
        match held {
            Some((slot, pieces)) => (
                Trees::Store {
                    slots,
                    own: Some((s, slot)),
                    read,
                },
                Some((s, pieces)),
            ),
            None => (
                Trees::Store {
                    slots,
                    own: None,
                    read,
                },
                None,
            ),
        }
    }
}

impl Walking<'_, '_> {
    /// Runs the walk's cases at each node in order, applying a node's edits at once; a repeat walk
    /// goes again while it replaced nodes. False when the tree's meter stopped.
    fn run(&mut self, held: &mut Seated<'_>, seat: &Seat<'_>) -> bool {
        let (engine, meter) = (self.view.engine, self.view.meter);
        let cases = &self.walk.cases;
        {
            let (trees, _) = seat.trees(held);
            let tree = trees.get(self.ti);
            if let Some(mut needs) = cases.needs()
                && needs.all(|kind| tree.lacks(kind))
            {
                return true;
            }
        }
        for round in 0..self.view.program.cap {
            if round > 0 {
                self.st.order = None;
            }
            let nodes = match &self.st.order {
                Some(order) => order.clone(),
                None => {
                    let (trees, _) = seat.trees(held);
                    let order = order(trees.get(self.ti), meter);
                    self.st.order = Some(order.clone());
                    order
                }
            };
            let mut replaced = false;
            for i in 0..nodes.len() {
                let n = match self.walk.post {
                    true => nodes[nodes.len() - 1 - i],
                    false => nodes[i],
                };
                if !meter.flush() {
                    return false;
                }
                {
                    let (trees, own_pieces) = seat.trees(held);
                    let tree = trees.get(self.ti);
                    if tree.is_removed(n) || cases.of(Some(tree.node(n).kind)).is_empty() {
                        continue;
                    }
                    let mut vm = Vm {
                        view: self.view,
                        trees,
                        own_pieces,
                        ti: self.ti,
                        rules: self.rules,
                        st: &mut *self.st,
                    };
                    vm.run_cases(
                        cases,
                        &[Val::Node(Loc {
                            ti: self.ti,
                            node: n,
                        })
                        .one()],
                        true,
                    );
                }
                let edits = std::mem::take(&mut self.st.out.edits);
                if let (false, Some((slot, pieces))) = (edits.is_empty(), held.as_deref_mut()) {
                    let (shape, moved) = edit::apply(&mut slot.trees, self.k, engine, meter, edits);
                    *pieces = cells(pieces.len());
                    *self.wrote = true;
                    self.st.dirty(shape);
                    replaced |= moved;
                }
            }
            if !(replaced && self.walk.repeat) {
                break;
            }
        }
        true
    }
}

fn order(tree: &Tree, meter: &Meter) -> Rc<[Id<NodeSpec>]> {
    (tree.root().metered(meter).subtree())
        .map(|c| c.index())
        .filter(|n| !tree.mounts.contains_key(n))
        .collect()
}
