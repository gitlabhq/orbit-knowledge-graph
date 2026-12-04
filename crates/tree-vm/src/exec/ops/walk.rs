use std::rc::Rc;

use crate::base::id::Id;
use crate::exec::edit;
use crate::exec::ops::{Held, Op, Run, Writes};
use crate::exec::res::{Delta, Of};
use crate::observe::Event;
use crate::plan::{At, Res};
use crate::program::TreeSets;
use crate::sentinel::{Meter, Stop};
use crate::tree::graph::Graph;
use crate::tree::value::{Loc, Val};
use crate::tree::{NodeSpec, Slot, Tree, Trees, tree_id};
use crate::vm::{Frame, Instances, View, Vm};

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
        let Writes::Walk { done, out, .. } = writes else {
            unreachable!("a walk writes walk output")
        };
        if let Err(stop) = done {
            if run.limits.cancelled() {
                return Err(stop);
            }
            run.stopped(at, part, stop);
            return Ok(Vec::new());
        }
        run.rows.set((at, part), out.rows);
        let owner = match run.node(at).fan_out {
            Some(Res::Parsed) => (false, part, at),
            _ => (true, at, part),
        };
        let attributes = &run.engine.image.runtime.declared.edge_attributes;
        let delta = (run.session.edges).set(owner, out.edges, out.reads, attributes);
        if delta.is_some() {
            run.epochs.bump(Res::Edges);
        }
        Ok(delta.into_iter().collect())
    }
}

fn task(run: &Run<'_>, at: At, s: u32, mut held: Option<&mut Slot>) -> Writes {
    let (engine, node) = (run.engine, run.node(at));
    let program = (engine.image.plan.program(at)).expect("a walk node runs a program");
    let limit = engine.image.plan.limit(at);
    let own_set = held.as_ref().map(|slot| slot.set);
    let read = Run::sets(&node.reads).0 & !own_set.map_or(0, |set| TreeSets::only(set).0);
    let store = &run.session.trees.slots;
    let name = seen(store, s, &held, read).slot(s).trees[0].name.clone();
    let meter = (run.scope.as_ref().unwrap_or(run.limits)).enter(
        limit.map_or("", |l| l.label),
        limit.and_then(|l| l.tree),
        &name,
        Some(s),
    );
    let graph = node.reads.contains(&Res::Edges).then(|| {
        let attributes = &engine.image.runtime.declared.edge_attributes;
        let edges = &run.session.edges;
        let on = |e: Event<'_>| engine.on(e);
        (run.graph).get((), run.epochs.get(Res::Edges), (Res::Edges, 0), &on, || {
            Graph::new(attributes, edges.iter())
        })
    });
    let epoch = |of: Of| match of {
        Of::Slot(s) => run.epochs.slot(s),
        Of::Set(set) => run.epochs.get(Res::Trees {
            sets: TreeSets::only(Id::new(set)),
            shape: false,
        }),
    };
    let base = View {
        engine,
        program,
        meter: &meter,
        trees: seen(store, s, &None, read),
        graph: graph.as_ref().and_then(|g| g.get()),
        index: Some((&run.index, &epoch)),
        own: own_set.map(|set| (s, set)),
    };
    let (mut inst, mut frame) = (Instances::default(), Frame::default());
    let (mut wrote, mut done, mut k) = (false, Ok(()), 0);
    while done.is_ok() && k < seen(store, s, &held, read).slot(s).trees.len() {
        let ti = tree_id(s, k);
        let picks: Vec<(usize, bool)> = {
            let trees = seen(store, s, &held, read);
            let tree = trees.get(ti);
            let host =
                (tree.mount).map(|m| (engine.rules_of(trees.get(Id::new(ti.get() - m.pos))), true));
            host.into_iter()
                .chain([(engine.rules_of(tree), false)])
                .collect()
        };
        'walks: for (rules, mounted) in picks {
            for pass in program.walks(rules, mounted) {
                let cases = &pass.cases;
                if let Some(mut needs) = cases.needs()
                    && needs.all(|kind| seen(store, s, &held, read).get(ti).lacks(kind))
                {
                    continue;
                }
                for _ in 0..program.cap {
                    let nodes = match inst.order.get(&ti.get(), inst.shape) {
                        Some(order) => order.clone(),
                        None => {
                            let order = preorder(seen(store, s, &held, read).get(ti), &meter);
                            inst.order.set(ti.get(), inst.shape, order.clone());
                            order
                        }
                    };
                    let mut replaced = false;
                    for i in 0..nodes.len() {
                        let n = match pass.post {
                            true => nodes[nodes.len() - 1 - i],
                            false => nodes[i],
                        };
                        if !meter.flush() {
                            break 'walks;
                        }
                        let view = View {
                            trees: seen(store, s, &held, read),
                            ..base
                        };
                        let tree = view.trees.get(ti);
                        if tree.is_removed(n)
                            || cases.of(Some(tree.node(n).kind), n == tree.root).is_empty()
                        {
                            continue;
                        }
                        let mut vm = Vm {
                            view: &view,
                            ti,
                            rules,
                            inst: &mut inst,
                            frame: &mut frame,
                        };
                        vm.run_cases(cases, &[Val::Node(Loc { ti, node: n }).one()]);
                        let edits = std::mem::take(&mut frame.out.edits);
                        if let (false, Some(slot)) = (edits.is_empty(), held.as_deref_mut()) {
                            let (shape, moved) =
                                edit::apply(&mut slot.trees, k, engine, rules, &meter, edits);
                            inst.wrote(shape);
                            wrote = true;
                            replaced |= moved;
                        }
                    }
                    if !(replaced && pass.repeat) {
                        break;
                    }
                }
            }
        }
        let view = View {
            trees: seen(store, s, &held, read),
            ..base
        };
        let mut vm = Vm {
            view: &view,
            ti,
            rules: engine.rules_of(view.trees.get(ti)),
            inst: &mut inst,
            frame: &mut frame,
        };
        for m in (0..engine.hooks.len() as u8).rev() {
            if vm.inst.state.get(&m, vm.inst.shape).is_some() {
                (engine.hooks[usize::from(m)].finish)(&mut vm, m);
            }
        }
        counted(run, at, &view.trees.get(ti).name, &mut frame);
        #[cfg(feature = "profile")]
        engine.on(Event::Tree {
            node: &node.name,
            tree: &view.trees.get(ti).name,
        });
        (inst.memo, inst.state) = Default::default();
        inst.order.drop(&ti.get());
        if let Some(slot) = held.as_deref_mut() {
            slot.trees[k].recycle();
        }
        done = meter.take().map_or(Ok(()), Err);
        k += 1;
    }
    Writes::Walk {
        done,
        out: frame.out,
        wrote,
    }
}

/// Sends a tree's call counts to the observer.
fn counted(run: &Run<'_>, at: At, tree: &str, frame: &mut Frame) {
    let engine = run.engine;
    let registry = &engine.image.runtime.registry;
    for (id, counts) in frame.out.counts.drain(..).enumerate() {
        if counts == Default::default() {
            continue;
        }
        let id = Id::new(id as u32);
        let function = match registry.def_of(id) {
            Some(d) => engine.image.plan.defs[d].name.clone(),
            None => format!("{}.{}", registry.module_of(id), registry.function(id).name),
        };
        engine.on(Event::Counted {
            node: &run.node(at).name,
            tree,
            function: &function,
            counts,
        });
    }
}

/// The store as a partition sees it: the slot it holds apart, and the read sets beyond it.
fn seen<'a>(
    slots: &'a [Option<Slot>],
    s: u32,
    held: &'a Option<&mut Slot>,
    read: u64,
) -> Trees<'a> {
    Trees::Store {
        slots,
        own: held.as_deref().map(|slot| (s, slot)),
        read,
    }
}

fn preorder(tree: &Tree, meter: &Meter) -> Rc<[Id<NodeSpec>]> {
    (tree.root().metered(meter).subtree())
        .map(|c| c.index())
        .filter(|n| !tree.mounts.contains_key(n))
        .collect()
}
