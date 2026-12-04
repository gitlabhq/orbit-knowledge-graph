use std::rc::Rc;

use crate::base::id::Id;
use crate::exec::edit;
use crate::exec::ops::{Context, Output, State, end};
use crate::exec::res::settle;
use crate::exec::store::{Read, Reads, SHAPE, TAG};
use crate::plan::{At, Program, Res};
use crate::program::TreeSets;
use crate::sentinel::{Meter, Stop};
use crate::tree::value::{Loc, Val};
use crate::tree::{Slot, Tree, Trees, tree_id};
use crate::vm::{Frame, Name, Staged, Value, Values, View, Vm};

/// Walks one slot: each tree, its own first and then those mounted into it, runs the passes its
/// rule sets pick, and then its started modules finish. A node that writes the slot takes it for
/// the walk, numbered for readers unless the node reshapes it; a slot without a kind the node needs
/// is skipped.
pub(super) fn call(cx: &Context<'_>, at: At, part: u32) -> Output {
    let node = cx.node(at);
    let mut slot = match node.owns() {
        true => cx.trees.take_slot(part),
        false => None,
    };
    let held = match &slot {
        Some(slot) => cx.holds(at, slot),
        None => (cx.trees.slots.get(part as usize).and_then(Option::as_ref))
            .is_none_or(|slot| cx.holds(at, slot)),
    };
    if !held {
        if node.owns() {
            cx.trees.put_slot(part, slot, false);
        }
        return Output::Walk {
            done: Ok(()),
            out: Staged::default(),
        };
    }
    if let Some(slot) = &mut slot {
        match node.reshapes() {
            true => slot.trees.iter_mut().for_each(Tree::reopen),
            false => settle(slot, cx.trees.input, cx.engine.vocab()),
        }
    }
    let mut item = Item::new(cx, at, part, slot.as_mut());
    let done = item.run();
    let Item { frame, wrote, .. } = item;
    if node.owns() {
        let lost = matches!(&done, Err(stop) if cx.fails(at, part, stop) && !cx.limits.cancelled());
        cx.trees.put_slot(part, slot.filter(|_| !lost), wrote);
    }
    Output::Walk {
        done,
        out: frame.out,
    }
}

/// Records the item's rows and edges; a tree's stop fails its input, a scope's stop over settled
/// sets ends the node.
pub(super) fn apply(
    cx: &Context<'_>,
    state: &mut State,
    at: At,
    part: u32,
    done: Result<(), Stop>,
    out: Staged,
) -> Result<Reads, Stop> {
    if let Err(stop) = done {
        if cx.limits.cancelled() {
            return Err(stop);
        }
        match (cx.fails(at, part, &stop), out.name) {
            (true, Some(name)) => {
                let reason = cx.engine.reason(cx.engine.image.plan.limit(at), &stop);
                state
                    .failures
                    .insert((at, part), (name, reason, Some(stop)));
                if !cx.node(at).owns() {
                    state.drops.push(part);
                }
            }
            _ => _ = state.stops.entry(at).or_insert(stop),
        }
        return Ok(Reads::new());
    }
    state.rows.set((at, part), out.rows);
    let owner = match cx.node(at).fan_out {
        Some(Res::Parsed) => (false, part, at),
        _ => (true, at, part),
    };
    state.edges.set(owner, out.edges);
    Ok(out.reads.into_iter().map(end).collect())
}

/// What a walk item reads: its node, its slot, the tree sets it reads that are not its own, its
/// program and its meter.
struct Env<'r, 'a> {
    cx: &'r Context<'a>,
    at: At,
    s: u32,
    read: u64,
    program: &'r Program,
    meter: Meter,
}

impl<'r> Env<'r, '_> {
    fn trees<'v>(&'v self, held: Option<&'v Slot>) -> Trees<'v> {
        Trees::Store {
            slots: &self.cx.trees.slots,
            own: held.map(|slot| (self.s, slot)),
            read: self.read,
        }
    }

    fn view<'v>(&'v self, held: Option<&'v Slot>) -> View<'v> {
        let cx = self.cx;
        View {
            graph: cx.graph.get(&()).map(|(_, g)| &**g),
            index: Some(&cx.index),
            own: held.map(|slot| (self.s, slot.set)),
            memo: Some(&cx.memo),
            ..View::new(
                cx.engine,
                self.program,
                &self.meter,
                self.trees(held),
                self.at,
            )
        }
    }
}

/// One walk item: the slot it walks, held when the node writes it, and the slot's one store of
/// values. A write to the slot drops what read its trees; the end of a tree's visit releases them.
struct Item<'r, 'a> {
    env: Env<'r, 'a>,
    held: Option<&'r mut Slot>,
    values: Values,
    frame: Frame,
    wrote: bool,
}

impl<'r, 'a> Item<'r, 'a> {
    fn new(cx: &'r Context<'a>, at: At, s: u32, held: Option<&'r mut Slot>) -> Self {
        let node = cx.node(at);
        let own = held.as_ref().map_or(0, |slot| TreeSets::only(slot.set).0);
        let slot = held
            .as_deref()
            .or_else(|| cx.trees.slots[s as usize].as_ref())
            .expect("a live slot");
        let name = slot.trees[0].name.clone();
        let limit = node.limit.as_ref();
        let scope = cx.scopes.get(&at).unwrap_or(cx.limits);
        let meter = scope.enter(
            limit.map_or("", |l| l.label),
            limit.and_then(|l| l.tree),
            &name,
            Some(s),
        );
        let mut frame = Frame::default();
        frame.out.name = Some(name);
        let program = cx
            .engine
            .image
            .plan
            .program(at)
            .expect("a walk node runs a program");
        let read = crate::plan::sets(&node.reads).0 & !own;
        let env = Env {
            cx,
            at,
            s,
            read,
            program,
            meter,
        };
        Item {
            env,
            held,
            values: Values::default(),
            frame,
            wrote: false,
        }
    }

    fn trees(&self) -> Trees<'_> {
        self.env.trees(self.held.as_deref())
    }

    fn run(&mut self) -> Result<(), Stop> {
        let mut k = 0;
        while k < self.trees().slot(self.env.s).trees.len() {
            self.visit(k);
            let reads = [Read::part(TAG, self.env.s), Read::part(SHAPE, self.env.s)];
            self.values.drop(&reads);
            if let Some(slot) = self.held.as_deref_mut() {
                slot.trees[k].recycle();
            }
            if let Some(stop) = self.env.meter.take() {
                return Err(stop);
            }
            k += 1;
        }
        Ok(())
    }

    /// One tree: the passes of its host's rules when mounted, then its own, then the started modules.
    fn visit(&mut self, k: usize) {
        let (engine, ti) = (self.env.cx.engine, tree_id(self.env.s, k));
        let rules = |trees: Trees<'_>, ti| engine.rules_of(trees.get(ti));
        let mount = self.trees().get(ti).mount;
        let host = mount.map(|m| (rules(self.trees(), Id::new(ti.get() - m.pos)), true));
        let own = (rules(self.trees(), ti), false);
        for (set, mounted) in host.into_iter().chain([own]) {
            for pass in self.env.program.walks(set, mounted) {
                if !self.pass(k, set, pass) {
                    break;
                }
            }
        }
        let view = self.env.view(self.held.as_deref());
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
            node: &self.env.cx.node(self.env.at).name,
            tree: &self.trees().get(ti).name,
        });
    }

    /// A pass over a tree's preorder, again while a repeating pass replaced nodes; false when the
    /// meter ran out.
    fn pass(&mut self, k: usize, rules: usize, pass: &crate::plan::Walk) -> bool {
        let ti = tree_id(self.env.s, k);
        if let Some(needs) = pass.cases.needs()
            && needs.iter().all(|&kind| self.trees().get(ti).lacks(kind))
        {
            return true;
        }
        for _ in 0..self.env.program.cap {
            let nodes = self.order(ti);
            let mut replaced = false;
            for i in 0..nodes.len() {
                let n = nodes[if pass.post { nodes.len() - 1 - i } else { i }];
                if !self.env.meter.flush() {
                    return false;
                }
                if self.trees().get(ti).is_removed(n) {
                    continue;
                }
                {
                    let view = self.env.view(self.held.as_deref());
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
                        self.env.cx.engine,
                        rules,
                        &self.env.meter,
                        edits,
                    );
                    let tag = Read::part(TAG, self.env.s);
                    let reads = [tag, Read::part(SHAPE, self.env.s)];
                    self.values.drop(&reads[..1 + usize::from(shape)]);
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
        let order: Rc<[_]> = (tree.root().metered(&self.env.meter).subtree())
            .map(|c| c.index())
            .filter(|n| !tree.mounts.contains_key(n))
            .collect();
        let reads = Reads::from_slice(&[Read::part(SHAPE, self.env.s)]);
        self.values
            .put(&reads, Name::Order(ti.get()), Value::Order(order.clone()));
        order
    }

    /// Sends a tree's call counts to the observer.
    fn counted(&mut self, tree: &str) {
        let engine = self.env.cx.engine;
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
            let node = &self.env.cx.node(self.env.at).name;
            engine.on(crate::observe::Event::Counted {
                node,
                tree,
                function: &function,
                counts,
            });
        }
    }
}
