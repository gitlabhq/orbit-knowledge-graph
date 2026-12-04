use std::rc::Rc;

use crate::base::id::Id;
use crate::exec::edit;
use crate::exec::ops::{Op, Shared, Sink, Writes, end};
use crate::exec::res::settle;
use crate::exec::store::{Read, Reads, SHAPE, TAG};
use crate::plan::{At, Program, Res};
use crate::program::TreeSets;
use crate::sentinel::{Meter, Stop};
use crate::tree::value::{Loc, Val};
use crate::tree::{Slot, Tree, Trees, tree_id};
use crate::vm::{Frame, Name, Staged, Value, Values, View, Vm};

/// The walk op: over one slot, each tree, its own first and then those mounted into it, runs the
/// passes its rule sets pick, and then its started modules finish.
pub(crate) struct Walk;

impl Op for Walk {
    fn partitions(&self, run: &Shared<'_>, at: At) -> Vec<u32> {
        run.slots(run.node(at).fan_out)
    }

    /// Runs over the slot, taking it from the lent slots when the node writes it: numbered for
    /// readers unless the node reshapes it. A slot without a kind the node needs is skipped.
    fn call(&self, run: &Shared<'_>, at: At, part: u32) -> Writes {
        let skip = |slot| Writes::Walk {
            done: Ok(()),
            out: Staged::default(),
            wrote: false,
            slot,
        };
        let mut slot = match run.owns(at) {
            true => run.trees.lent.lock().expect("lent slots").remove(&part),
            false => None,
        };
        let held = match &slot {
            Some(slot) => run.holds(at, slot),
            None => run
                .trees
                .slots
                .get(part as usize)
                .and_then(Option::as_ref)
                .is_none_or(|slot| run.holds(at, slot)),
        };
        if !held {
            return skip(slot);
        }
        if let Some(slot) = &mut slot {
            match run
                .node(at)
                .writes
                .iter()
                .any(|w| matches!(w, Res::Trees { shape: true, .. }))
            {
                true => slot.trees.iter_mut().for_each(Tree::reopen),
                false => settle(slot, run.trees.input, run.engine.vocab()),
            }
        }
        let mut item = Item::new(run, at, part, slot.as_mut());
        let done = item.run();
        let Item { frame, wrote, .. } = item;
        Writes::Walk {
            done,
            out: frame.out,
            wrote,
            slot,
        }
    }

    fn set(
        &self,
        run: &Shared<'_>,
        sink: &mut Sink,
        at: At,
        part: u32,
        writes: Writes,
    ) -> Result<Reads, Stop> {
        let Writes::Walk { done, out, .. } = writes else {
            unreachable!("a walk writes walk output")
        };
        if let Err(stop) = done {
            if run.limits.cancelled() {
                return Err(stop);
            }
            run.stopped(sink, at, part, out.name, stop);
            return Ok(Reads::new());
        }
        sink.rows.set((at, part), out.rows);
        let owner = match run.node(at).fan_out {
            Some(Res::Parsed) => (false, part, at),
            _ => (true, at, part),
        };
        sink.edges.set(owner, out.edges);
        Ok(out.reads.into_iter().map(end).collect())
    }
}

/// One walk item: the slot it walks, held when the node writes it, and the slot's one store of
/// values. A write to the slot drops what read its trees; the end of a tree's visit releases them.
struct Item<'r, 'a> {
    run: &'r Shared<'a>,
    at: At,
    s: u32,
    held: Option<&'r mut Slot>,
    read: u64,
    program: &'r Program,
    meter: Meter,
    values: Values,
    frame: Frame,
    wrote: bool,
}

impl<'r, 'a> Item<'r, 'a> {
    fn new(run: &'r Shared<'a>, at: At, s: u32, held: Option<&'r mut Slot>) -> Self {
        let node = run.node(at);
        let own = held.as_ref().map_or(0, |slot| TreeSets::only(slot.set).0);
        let read = Shared::sets(&node.reads).0 & !own;
        let name = match &held {
            Some(slot) => slot.trees[0].name.clone(),
            None => run.trees.slots[s as usize]
                .as_ref()
                .expect("a live slot")
                .trees[0]
                .name
                .clone(),
        };
        let limit = node.limit.as_ref();
        let scope = run.scopes.get(&at).unwrap_or(run.limits);
        let meter = scope.enter(
            limit.map_or("", |l| l.label),
            limit.and_then(|l| l.tree),
            &name,
            Some(s),
        );
        let mut frame = Frame::default();
        frame.out.name = Some(name);
        let program = run
            .engine
            .image
            .plan
            .program(at)
            .expect("a walk node runs a program");
        Item {
            run,
            at,
            s,
            held,
            read,
            program,
            meter,
            values: Values::default(),
            frame,
            wrote: false,
        }
    }

    fn trees(&self) -> Trees<'_> {
        trees(self.run, &self.held, self.s, self.read)
    }

    fn run(&mut self) -> Result<(), Stop> {
        let mut k = 0;
        while k < self.trees().slot(self.s).trees.len() {
            self.visit(k);
            let reads = [Read::part(TAG, self.s), Read::part(SHAPE, self.s)];
            self.values.drop(&reads);
            if let Some(slot) = self.held.as_deref_mut() {
                slot.trees[k].recycle();
            }
            if let Some(stop) = self.meter.take() {
                return Err(stop);
            }
            k += 1;
        }
        Ok(())
    }

    /// One tree: the passes of its host's rules when mounted, then its own, then the started modules.
    fn visit(&mut self, k: usize) {
        let (engine, ti) = (self.run.engine, tree_id(self.s, k));
        let rules = |trees: Trees<'_>, ti| engine.rules_of(trees.get(ti));
        let mount = self.trees().get(ti).mount;
        let host = mount.map(|m| (rules(self.trees(), Id::new(ti.get() - m.pos)), true));
        let own = (rules(self.trees(), ti), false);
        for (set, mounted) in host.into_iter().chain([own]) {
            for pass in self.program.walks(set, mounted) {
                if !self.pass(k, set, pass) {
                    break;
                }
            }
        }
        let view = view(
            self.run,
            self.at,
            self.program,
            &self.meter,
            &self.held,
            self.s,
            self.read,
        );
        let mut vm = Vm {
            view: &view,
            ti,
            rules: own.0,
            values: &mut self.values,
            frame: &mut self.frame,
        };
        for m in (0..engine.hooks.len() as u8).rev() {
            if vm.values.get(&Name::State(m)).is_some() {
                (engine.hooks[usize::from(m)].finish)(&mut vm, m);
            }
        }
        self.counted(&self.trees().get(ti).name.clone());
        #[cfg(feature = "profile")]
        engine.on(crate::observe::Event::Tree {
            node: &self.run.node(self.at).name,
            tree: &self.trees().get(ti).name,
        });
    }

    /// A pass over a tree's preorder, again while a repeating pass replaced nodes; false when the
    /// meter ran out.
    fn pass(&mut self, k: usize, rules: usize, pass: &crate::plan::Walk) -> bool {
        let ti = tree_id(self.s, k);
        if let Some(needs) = pass.cases.needs()
            && needs.iter().all(|&kind| self.trees().get(ti).lacks(kind))
        {
            return true;
        }
        for _ in 0..self.program.cap {
            let nodes = self.order(ti);
            let mut replaced = false;
            for i in 0..nodes.len() {
                let n = nodes[if pass.post { nodes.len() - 1 - i } else { i }];
                if !self.meter.flush() {
                    return false;
                }
                if self.trees().get(ti).is_removed(n) {
                    continue;
                }
                {
                    let view = view(
                        self.run,
                        self.at,
                        self.program,
                        &self.meter,
                        &self.held,
                        self.s,
                        self.read,
                    );
                    let mut vm = Vm {
                        view: &view,
                        ti,
                        rules,
                        values: &mut self.values,
                        frame: &mut self.frame,
                    };
                    vm.visit();
                    vm.run_cases(&pass.cases, &[Val::Node(Loc { ti, node: n }).one()]);
                }
                let edits = std::mem::take(&mut self.frame.out.edits);
                if let (false, Some(slot)) = (edits.is_empty(), self.held.as_deref_mut()) {
                    let (shape, moved) = edit::apply(
                        &mut slot.trees,
                        k,
                        self.run.engine,
                        rules,
                        &self.meter,
                        edits,
                    );
                    let tag = Read::part(TAG, self.s);
                    match shape {
                        true => self.values.drop(&[tag, Read::part(SHAPE, self.s)]),
                        false => self.values.drop(&[tag]),
                    }
                    self.wrote = true;
                    replaced |= moved;
                }
            }
            if !(replaced && pass.repeat) {
                break;
            }
        }
        true
    }

    /// A tree's preorder, kept until its shape moves.
    fn order(&mut self, ti: Id<Tree>) -> Rc<[Id<crate::tree::NodeSpec>]> {
        if let Some((_, Value::Order(order))) = self.values.get(&Name::Order(ti.get())) {
            return order.clone();
        }
        let tree = self.trees().get(ti);
        let order: Rc<[_]> = (tree.root().metered(&self.meter).subtree())
            .map(|c| c.index())
            .filter(|n| !tree.mounts.contains_key(n))
            .collect();
        let reads = Reads::from_slice(&[Read::part(SHAPE, self.s)]);
        self.values
            .put(&reads, Name::Order(ti.get()), Value::Order(order.clone()));
        order
    }

    /// Sends a tree's call counts to the observer.
    fn counted(&mut self, tree: &str) {
        let engine = self.run.engine;
        let registry = &engine.image.runtime.registry;
        for (id, counts) in self.frame.out.counts.drain(..).enumerate() {
            if counts == Default::default() {
                continue;
            }
            let id = Id::new(id as u32);
            let function = match registry.def_of(id) {
                Some(d) => engine.image.plan.defs[d].name.clone(),
                None => format!("{}.{}", registry.module_of(id), registry.function(id).name),
            };
            let node = &self.run.node(self.at).name;
            engine.on(crate::observe::Event::Counted {
                node,
                tree,
                function: &function,
                counts,
            });
        }
    }
}

fn trees<'v>(run: &'v Shared<'_>, held: &'v Option<&mut Slot>, s: u32, read: u64) -> Trees<'v> {
    Trees::Store {
        slots: &run.trees.slots,
        own: held.as_deref().map(|slot| (s, slot)),
        read,
    }
}

fn view<'v>(
    run: &'v Shared<'_>,
    at: At,
    program: &'v Program,
    meter: &'v Meter,
    held: &'v Option<&mut Slot>,
    s: u32,
    read: u64,
) -> View<'v> {
    View {
        engine: run.engine,
        program,
        meter,
        trees: trees(run, held, s, read),
        graph: run.graph.get(&()).map(|(_, g)| &**g),
        index: Some(&run.index),
        own: held.as_deref().map(|slot| (s, slot.set)),
        at,
        wide: Some(&run.wide),
    }
}
