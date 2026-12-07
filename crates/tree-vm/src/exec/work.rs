use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::mpsc;
use std::time::Instant;

use std::hash::BuildHasher as _;

use rustc_hash::{FxBuildHasher, FxHashSet};

use crate::exec::ops::{Context, State};
use crate::exec::store::{Effects, Key, NODE, Read, Record, Value, add};
use crate::observe::Event;
use crate::plan::{At, Item, Plan};
use crate::sentinel::Stop;

/// Runs the plan's SCCs in order, a run of acyclic ones as one: each pass runs the pending items,
/// a node once those it waits on are done, and a write requeues the items whose reads it meets, in
/// this pass when their node has not opened yet and in the next otherwise. Only a cycle records
/// reads; it stops after the plan's pass cap.
pub(crate) fn run(plan: &Plan, cx: &mut Context<'_>, state: &mut State) -> Result<(), Stop> {
    for (at, node) in plan.nodes.iter().enumerate() {
        cx.on(Event::Plan {
            at: at as u32,
            name: &node.name,
        });
    }
    let mut sccs = plan.sccs.iter().peekable();
    while let Some(scc) = sccs.next() {
        let mut nodes = scc.nodes.clone();
        while !scc.cyclic
            && let Some(next) = sccs.next_if(|s| !s.cyclic)
        {
            nodes.end = next.nodes.end;
        }
        let mut pending: BTreeMap<At, Option<BTreeSet<u32>>> =
            nodes.clone().map(|n| (n, None)).collect();
        for pass in 0.. {
            if pass == plan.passes.max(1) {
                let name = plan.nodes[nodes.start as usize].name.clone();
                cx.on(Event::Killed(&Stop::cut(
                    name,
                    "",
                    pass as u64,
                    pass as u64,
                )));
                break;
            }
            let waits = |n: At| {
                plan.nodes[n as usize]
                    .waits
                    .iter()
                    .filter(|(w, _)| nodes.contains(w))
            };
            let mut next: BTreeMap<At, Option<BTreeSet<u32>>> = BTreeMap::new();
            let mut parts = BTreeMap::<At, Vec<u32>>::new();
            let mut left = FxHashSet::<Item>::default();
            let mut done = BTreeSet::new();
            let mut stopped = false;
            while pending.keys().any(|n| !done.contains(n)) {
                for (&n, only) in &pending {
                    let closed = |w: &At| !pending.contains_key(w) || done.contains(w);
                    if !parts.contains_key(&n)
                        && waits(n).all(|(w, part)| closed(w) || *part && parts.contains_key(w))
                    {
                        #[cfg(feature = "profile")]
                        cx.on(Event::Started {
                            node: n,
                            step: "open",
                        });
                        let opened = cx.open(state, n, only.as_ref())?;
                        left.extend(opened.iter().map(|&part| Item { at: n, part }));
                        parts.insert(n, opened);
                    }
                }
                let ready = |i: Item, left: &FxHashSet<Item>| {
                    left.contains(&i)
                        && waits(i.at).all(|&(w, _)| {
                            !left.contains(&Item {
                                at: w,
                                part: i.part,
                            })
                        })
                };
                let mut todo: Vec<Item> =
                    left.iter().copied().filter(|&i| ready(i, &left)).collect();
                todo.sort_unstable();
                let mut started: FxHashSet<Item> = todo.iter().copied().collect();
                let shared: &Context<'_> = cx;
                let (tx, rx) = mpsc::channel();
                let mut result = Ok(());
                cx.engine.pool.in_place_scope(|s| {
                    let mut running = 0;
                    loop {
                        for Item { at, part } in todo.drain(..) {
                            let (tx, slot) = (tx.clone(), shared.owned(state, at, part));
                            running += 1;
                            s.spawn(move |_| {
                                #[cfg(feature = "profile")]
                                shared.on(Event::Started {
                                    node: at,
                                    step: "call",
                                });
                                let start = Instant::now();
                                let output = std::panic::catch_unwind(AssertUnwindSafe(|| {
                                    shared.call(at, part, slot)
                                }));
                                let ns = start.elapsed().as_nanos() as u64;
                                shared.on(Event::Ran {
                                    node: at,
                                    part,
                                    pass: pass as u32,
                                    ns,
                                });
                                _ = tx.send((at, part, output));
                            });
                        }
                        if running == 0 {
                            break;
                        }
                        let (at, part, output) =
                            rx.recv().expect("a running item sends its output");
                        let output =
                            output.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
                        running -= 1;
                        #[cfg(feature = "profile")]
                        shared.on(Event::Started {
                            node: at,
                            step: "apply",
                        });
                        match shared.apply(state, at, part, output) {
                            Ok(mut reads) if scc.cyclic => {
                                add(&mut reads, Read::part(NODE, at));
                                let row = Record::new(Value::None, reads, Effects::default());
                                shared.store.put(Key::Reader(Item { at, part }), row);
                            }
                            Ok(_) => {}
                            Err(stop) => result = Err(stop),
                        }
                        left.remove(&Item { at, part });
                        let next = (parts.iter())
                            .filter(|&(&n, ps)| n > at && ps.contains(&part))
                            .map(|(&n, _)| Item { at: n, part });
                        todo.extend(
                            next.filter(|&i| {
                                result.is_ok() && ready(i, &left) && started.insert(i)
                            }),
                        );
                    }
                });
                result?;
                let finished: Vec<At> = (parts.keys().copied())
                    .filter(|n| !done.contains(n) && !left.iter().any(|i| i.at == *n))
                    .collect();
                for at in finished {
                    done.insert(at);
                    #[cfg(feature = "profile")]
                    cx.on(Event::Started {
                        node: at,
                        step: "close",
                    });
                    let (met, s) = cx.close(state, at);
                    stopped |= s;
                    let met = met.into_iter().filter(|i| nodes.contains(&i.at));
                    for Item { at: node, part } in met {
                        let later = node > at && !parts.contains_key(&node);
                        let (queue, pass) = match later {
                            true if pass == 0 => continue,
                            true => (&mut pending, pass),
                            false => (&mut next, pass + 1),
                        };
                        let parts = queue.entry(node).or_insert_with(|| Some(BTreeSet::new()));
                        if parts.get_or_insert_default().insert(part) {
                            cx.on(Event::Requeued {
                                node,
                                part,
                                pass: pass as u32,
                            });
                        }
                    }
                }
            }
            pending = next;
            if stopped || pending.is_empty() {
                break;
            }
        }
        #[cfg(feature = "profile")]
        cx.on(Event::Started {
            node: nodes.start,
            step: "drop",
        });
        let finished: Vec<Read> = nodes.map(|n| Read::part(NODE, n)).collect();
        let mut released = BTreeMap::<At, usize>::new();
        let calls = cx.store.drop(&finished, |k| match k {
            Key::Call(node, ..) => Some((*node, FxBuildHasher.hash_one(k))),
            _ => None,
        });
        for (node, _) in calls.into_iter().collect::<FxHashSet<_>>() {
            *released.entry(node).or_default() += 1;
        }
        for (node, rows) in released {
            cx.on(Event::Released { node, rows });
        }
    }
    Ok(())
}
