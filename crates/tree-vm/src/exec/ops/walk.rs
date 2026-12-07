use std::sync::Arc;

use crate::base::id::Id;
use crate::exec::edit;
use crate::exec::ops::{Context, Output, State, wrote};
use crate::exec::res::settle;
use crate::exec::store::{EDGES, Effects, Key, Read, Reads, Record, SHAPE, SHAPES, TAG, Value};
use crate::plan::{At, Item};
use crate::sentinel::Stop;
use crate::tree::value::{Loc, Val};
use crate::tree::{NodeSpec, Slot, Tree, Trees, tree_id};
use crate::vm::{Frame, Staged, View, Vm};

/// Walks one slot: each tree, its own first and then those mounted into it, runs the passes its
/// rule sets pick, and then its started modules finish. A node that writes the slot holds it for
/// the walk, numbered for readers unless the node reshapes it, and returns it; a slot without a
/// kind the node needs is skipped. A write to the slot drops the rows that read its trees; the end
/// of a tree's visit releases them.
pub(super) fn call(cx: &Context<'_>, at: At, s: u32, mut held: Option<Slot>) -> Output {
    let node = cx.node(at);
    let live = held
        .as_ref()
        .or_else(|| cx.trees.slots.get(s as usize).and_then(Option::as_ref));
    if live.is_none_or(|slot| !cx.holds(at, slot)) {
        return Output::Walk {
            done: Ok(()),
            out: Staged::default(),
            slot: held,
            wrote: false,
        };
    }
    if let Some(slot) = &mut held {
        match (node.writes.iter()).any(|w| (SHAPES..EDGES).contains(&w.res)) {
            true => slot.trees.iter_mut().for_each(Tree::reopen),
            false => settle(slot, cx.trees.input, cx.engine.vocab()),
        }
    }
    let engine = cx.engine;
    let program = (engine.image.plan.program(at)).expect("a walk node runs a program");
    let reads: Vec<Read> = (node.reads.iter())
        .filter(|&&r| !super::written_own(node, r))
        .copied()
        .collect();
    macro_rules! trees {
        () => {
            Trees::Store {
                slots: &cx.trees.slots,
                own: held.as_ref().map(|slot| (s, slot)),
                reads: Some(&reads),
            }
        };
    }
    let name = trees!().slot(s).trees[0].name.clone();
    let limit = node.limit.as_ref();
    let meter = cx.scopes.get(&at).unwrap_or(cx.limits).enter(
        limit.map_or("", |l| l.label),
        limit.and_then(|l| l.tree),
        &name,
        Some(s),
    );
    let graph = cx.store.get(&Key::Graph, |row| match &row.value {
        Value::Graph(graph) => graph.clone(),
        _ => unreachable!("a graph row"),
    });
    macro_rules! view {
        () => {
            View {
                graph: graph.as_deref(),
                own: held.as_ref().map(|slot| (s, slot.set)),
                ..View::new(engine, program, &meter, trees!(), &cx.store, at)
            }
        };
    }
    let mut frame = Frame::default();
    frame.out.name = Some(name);
    let (mut changed, mut done) = (false, Ok(()));
    let (tag, shape) = (Read::part(TAG, s), Read::part(SHAPE, s));
    let mut k = 0;
    while k < trees!().slot(s).trees.len() {
        let ti = tree_id(s, k);
        let tree = trees!().get(ti);
        let own = engine.rules_of(tree);
        let host = (tree.mount).map(|m| engine.rules_of(trees!().get(Id::new(ti.get() - m.pos))));
        for (rules, mounted) in host.map(|h| (h, true)).into_iter().chain([(own, false)]) {
            'passes: for pass in program.walks(rules, mounted) {
                if let Some(needs) = pass.cases.needs()
                    && needs.iter().all(|&kind| trees!().get(ti).lacks(kind))
                {
                    continue;
                }
                for _ in 0..program.cap {
                    let known = cx.store.open(|t| match t.get(&Key::Order(ti.get())) {
                        Some(Record {
                            value: Value::Order(order),
                            ..
                        }) => Some(order.clone()),
                        _ => None,
                    });
                    let order = match known {
                        Some(order) => order,
                        None => {
                            let tree = trees!().get(ti);
                            let order: Arc<[Id<NodeSpec>]> = (tree.root().metered(&meter))
                                .subtree()
                                .map(|c| c.index())
                                .filter(|n| !tree.mounts.contains_key(n))
                                .collect();
                            let value = Value::Order(order.clone());
                            let row =
                                Record::new(value, Reads::from_slice(&[shape]), Effects::default());
                            cx.store.put(Key::Order(ti.get()), row);
                            order
                        }
                    };
                    let mut replaced = false;
                    for i in 0..order.len() {
                        let n = order[if pass.post { order.len() - 1 - i } else { i }];
                        if !meter.flush() {
                            break 'passes;
                        }
                        if trees!().get(ti).is_removed(n) {
                            continue;
                        }
                        {
                            let view = view!();
                            let mut vm = Vm {
                                view: &view,
                                ti,
                                rules,
                                frame: &mut frame,
                            };
                            vm.visit();
                            vm.run_cases(&pass.cases, &[Val::Node(Loc { ti, node: n }).one()]);
                        }
                        let edits = std::mem::take(&mut frame.out.edits);
                        if let (false, Some(slot)) = (edits.is_empty(), held.as_mut()) {
                            let (reshaped, moved) =
                                edit::apply(&mut slot.trees, k, engine, rules, &meter, edits);
                            cx.store
                                .open(|t| t.drop(&[tag, shape][..1 + usize::from(reshaped)]));
                            if reshaped {
                                frame.states.clear();
                            }
                            changed = true;
                            replaced |= moved;
                        }
                    }
                    if !(replaced && pass.repeat) {
                        break;
                    }
                }
            }
        }
        {
            let view = view!();
            let mut vm = Vm {
                view: &view,
                ti,
                rules: own,
                frame: &mut frame,
            };
            for m in (0..engine.hooks.len() as u8).rev() {
                if vm
                    .frame
                    .states
                    .get(usize::from(m))
                    .is_some_and(Option::is_some)
                {
                    (engine.hooks[usize::from(m)].finish)(&mut vm, m);
                }
            }
        }
        let tree = trees!().get(ti).name.clone();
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
            engine.on(crate::observe::Event::Counted {
                node: &node.name,
                tree: &tree,
                function: &function,
                counts,
            });
        }
        #[cfg(feature = "profile")]
        engine.on(crate::observe::Event::Tree {
            node: &node.name,
            tree: &tree,
        });
        cx.store.open(|t| t.drop(&[tag, shape]));
        frame.states.clear();
        if let Some(slot) = held.as_mut() {
            slot.trees[k].recycle();
        }
        if let Some(stop) = meter.take() {
            done = Err(stop);
            break;
        }
        k += 1;
    }
    cx.store.drop_slot(s, engine.hooks.len());
    for stop in &frame.out.effects.cuts {
        engine.on(crate::observe::Event::Killed(stop));
    }
    Output::Walk {
        done,
        out: frame.out,
        slot: held,
        wrote: changed,
    }
}

/// Returns the held slot and records the item's rows and edges; a tree's stop fails its input and
/// drops its slot, a scope's stop over settled sets ends the node.
#[allow(clippy::too_many_arguments)]
pub(super) fn apply(
    cx: &Context<'_>,
    state: &mut State,
    at: At,
    part: u32,
    done: Result<(), Stop>,
    out: Staged,
    slot: Option<Slot>,
    changed: bool,
) -> Result<Reads, Stop> {
    if let Some(slot) = slot {
        if changed {
            state.delta.extend(wrote(part, slot.set));
        }
        state.held.insert(part, slot);
    }
    if let Err(stop) = done {
        if cx.limits.cancelled() {
            return Err(stop);
        }
        match (cx.fails(at, part, &stop), out.name) {
            (true, Some(name)) => {
                let reason = cx.engine.reason(cx.engine.image.plan.limit(at), &stop);
                state
                    .failures
                    .insert(Item { at, part }, (name, reason, Some(stop)));
                state.drops.push(part);
            }
            _ => _ = state.stops.entry(at).or_insert(stop),
        }
        return Ok(Reads::new());
    }
    (state.chunks.set(Item { at, part }, out.effects.bytes)).expect("output spills to a temp file");
    state.edges.set(Item { at, part }, out.effects.edges);
    Ok(out.reads)
}
