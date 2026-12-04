use std::rc::Rc;
use std::sync::Mutex;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::store::{Read, Reads, Store, merge};
#[cfg(feature = "profile")]
use crate::observe::{Event, MemoOp};
use crate::program::host::{Arg, Entry};
use crate::program::{Cache, Key};
use crate::tree::value::Vals;
use crate::vm::{Name, Value, Vm};

/// Cycle rounds a call read, shared copy-on-write: a hit inside a large cycle replays its whole set.
#[derive(Clone, Default)]
struct Rounds(Rc<FxHashSet<u32>>);

impl Rounds {
    fn insert(&mut self, round: u32) {
        if !self.0.contains(&round) {
            Rc::make_mut(&mut self.0).insert(round);
        }
    }

    fn merge(&mut self, other: &Rounds) {
        match (
            self.0.is_empty(),
            other.0.is_empty() || Rc::ptr_eq(&self.0, &other.0),
        ) {
            (_, true) => {}
            (true, false) => *self = other.clone(),
            (false, false) => other.0.iter().for_each(|&r| self.insert(r)),
        }
    }

    fn remove(&mut self, round: u32) -> bool {
        self.0.contains(&round) && Rc::make_mut(&mut self.0).remove(&round)
    }
}

/// A call's result, and the cycle rounds it read while they were open.
pub(crate) struct Kept {
    vals: Vals,
    within: Option<Rounds>,
}

/// The calls open on a call stack, each with its partial result and its current round. A round is
/// live while its call is open, settled once its head converged, and dead otherwise; an entry that
/// read a dead round is not replayed.
#[derive(Default)]
pub(crate) struct Cycle {
    open: FxHashMap<Key, (Vals, u32)>,
    reads: Rounds,
    live: FxHashSet<u32>,
    settled: FxHashSet<u32>,
    reinvoking: FxHashSet<Key>,
    next: u32,
}

impl Cycle {
    fn round(&mut self) -> u32 {
        self.next += 1;
        self.live.insert(self.next);
        self.next
    }

    /// The live rounds an entry read, or None when one of them is dead.
    fn pending(&self, within: &Rounds) -> Option<Rounds> {
        let mut live = Rounds::default();
        for &r in within.0.iter() {
            match (self.live.contains(&r), self.settled.contains(&r)) {
                (true, _) => live.insert(r),
                (false, true) => {}
                (false, false) => return None,
            }
        }
        Some(live)
    }
}

/// Memo entries shared across the run: those published at the last barrier, and one segment per worker that only
/// that worker writes, so no write contends. A barrier drops what its writes met and moves the
/// segments into the published part.
pub(crate) struct RunMemo {
    published: Store<Name, Vals>,
    segments: Box<[Mutex<Store<Name, Vals>>]>,
}

impl Default for RunMemo {
    fn default() -> Self {
        let segments = (0..=rayon::current_num_threads())
            .map(|_| Mutex::default())
            .collect();
        RunMemo {
            published: Store::default(),
            segments,
        }
    }
}

impl RunMemo {
    fn segment(&self) -> &Mutex<Store<Name, Vals>> {
        let last = self.segments.len() - 1;
        &self.segments[rayon::current_thread_index().map_or(last, |i| i.min(last))]
    }

    fn get(&self, name: &Name) -> Option<(Reads, Vals)> {
        let found = |(r, v): (&Reads, &Vals)| (r.clone(), v.clone());
        (self.published.get(name).map(found)).or_else(|| {
            self.segment()
                .lock()
                .expect("unpoisoned")
                .get(name)
                .map(found)
        })
    }

    fn put(&self, reads: &Reads, name: Name, vals: Vals) {
        self.segment()
            .lock()
            .expect("unpoisoned")
            .put(reads, name, vals);
    }

    pub(crate) fn merge(&mut self, delta: &[Read]) {
        self.published.drop(delta);
        for segment in self.segments.iter_mut() {
            let segment = segment.get_mut().expect("unpoisoned");
            segment.drop(delta);
            segment.move_into(&mut self.published);
        }
    }
}

impl Vm<'_> {
    /// One call through the memo: a call on the stack returns its partial result and marks the cycle;
    /// a present entry replays its result and its reads; else the body runs, again while it heads a
    /// cycle whose result grew, and its result is kept under what it read.
    pub(crate) fn cached(&mut self, callee: Id<Entry>, args: SmallVec<[Vals; 3]>) -> Vals {
        if !self.view.meter.tick() {
            return Vals::new();
        }
        let engine = self.view.engine;
        let registry = &engine.image.runtime.registry;
        let def = registry.def_of(callee).map(|d| &engine.image.plan.defs[d]);
        #[cfg(feature = "profile")]
        let label = match def {
            Some(d) => d.name.as_str(),
            None => registry.function(callee).name,
        };
        #[cfg(feature = "profile")]
        let module = def.map_or_else(|| registry.module_of(callee), |_| "");
        #[cfg(feature = "profile")]
        let call = |begin| {
            engine.on(Event::Call {
                module,
                name: label,
                begin,
            })
        };
        #[cfg(feature = "profile")]
        let memo = |key: &Key, op| {
            use std::hash::BuildHasher as _;
            engine.on(Event::Memo {
                name: label,
                key: rustc_hash::FxBuildHasher.hash_one(key),
                op,
            })
        };
        let cache = match def {
            Some(d) => d.cache,
            None if registry.function(callee).cache => Cache::On,
            None => {
                self.count(callee, |c| c.calls += 1);
                #[cfg(feature = "profile")]
                call(true);
                let found = self.invoke(callee, &args);
                #[cfg(feature = "profile")]
                call(false);
                return found;
            }
        };
        let key = key(
            callee,
            &args,
            def.is_none().then(|| registry.function(callee)),
        );
        if let Some((partial, round)) = self.frame.cycle.open.get(&key) {
            if def.is_none() && self.frame.cycle.reinvoking.insert(key.clone()) {
                let found = self.invoke(callee, &args);
                self.frame.cycle.reinvoking.remove(&key);
                return found;
            }
            #[cfg(feature = "profile")]
            memo(&key, MemoOp::Busy);
            let (found, round) = (partial.clone(), *round);
            self.frame.cycle.reads.insert(round);
            return found;
        }
        let cycle = &self.frame.cycle;
        let name = Name::Memo(key);
        let hit = (self.values.get(&name)).and_then(|(reads, kept)| {
            let Value::Memo(kept) = kept else { return None };
            let live = match &kept.within {
                None => None,
                Some(w) => Some(cycle.pending(w)?),
            };
            Some((kept.vals.clone(), reads.clone(), live))
        });
        if let Some((found, reads, live)) = hit {
            merge(self.frame.reads.get_mut(), &reads);
            if let Some(live) = live {
                if live.0.is_empty()
                    && let Some(Value::Memo(kept)) = self.values.get_mut(&name)
                {
                    kept.within = None;
                }
                self.frame.cycle.reads.merge(&live);
            }
            self.count(callee, |c| c.hits += 1);
            #[cfg(feature = "profile")]
            if let Name::Memo(key) = &name {
                memo(key, MemoOp::Hit);
            }
            return found;
        }
        let Name::Memo(key) = name else {
            unreachable!("a memo name")
        };
        let run_memo = (self.view.memo).map(|w| {
            (
                w,
                Name::RunMemo(self.view.at, self.rules as u8, key.clone()),
            )
        });
        if let Some((w, name)) = &run_memo
            && let Some((reads, found)) = w.get(name)
        {
            merge(self.frame.reads.get_mut(), &reads);
            self.count(callee, |c| c.hits += 1);
            return found;
        }
        self.count(callee, |c| {
            c.misses += 1;
            c.calls += 1;
        });
        #[cfg(feature = "profile")]
        (memo(&key, MemoOp::Miss), call(true));
        let mut round = self.frame.cycle.round();
        self.frame
            .cycle
            .open
            .insert(key.clone(), (Vals::new(), round));
        let outer = std::mem::take(&mut self.frame.cycle.reads);
        let reads_before = std::mem::take(self.frame.reads.get_mut());
        self.frame.last.set(u32::MAX);
        let written = self.frame.written;
        let mut rounds = 0;
        let (found, killed, settled) = loop {
            let found = stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, || match def {
                Some(d) => self.run_cases(&d.cases, &args),
                None => self.invoke(callee, &args),
            });
            let killed = self.view.meter.killed();
            let cycle = &mut self.frame.cycle;
            let head = cycle.reads.remove(round);
            let alone = head && cycle.reads.0.is_empty();
            let grew = !killed
                && alone
                && (cycle.open.get(&key)).is_some_and(|(p, _)| {
                    !(found.len() == p.len() && found.iter().all(|v| p.contains(v)))
                });
            if !grew || rounds == self.view.program.cap {
                break (found, killed, alone && !grew && !killed);
            }
            rounds += 1;
            #[cfg(feature = "profile")]
            memo(&key, MemoOp::Round(rounds as u32));
            cycle.live.remove(&round);
            round = cycle.round();
            cycle.open.insert(key.clone(), (found, round));
            self.count(callee, |c| c.cycles += 1);
        };
        #[cfg(feature = "profile")]
        call(false);
        let cycle = &mut self.frame.cycle;
        cycle.open.remove(&key);
        cycle.live.remove(&round);
        if settled {
            cycle.settled.insert(round);
        }
        let within = cycle.reads.clone();
        cycle.reads.merge(&outer);
        let reads = std::mem::replace(self.frame.reads.get_mut(), reads_before);
        self.frame.last.set(u32::MAX);
        if killed {
            return Vals::new();
        }
        let own = self.slot();
        let shared = within.0.is_empty() && reads.iter().all(|r| r.part_of() != Some(own));
        let keep = written == self.frame.written && cache == Cache::On;
        if let (true, true, Some((w, name))) = (keep, shared, run_memo) {
            w.put(&reads, name, found.clone());
        } else if keep {
            let within = (!within.0.is_empty()).then_some(within);
            #[cfg(feature = "profile")]
            engine.on(Event::Stored {
                name: label,
                key: {
                    use std::hash::BuildHasher as _;
                    rustc_hash::FxBuildHasher.hash_one(&key)
                },
                bytes: [0; 5],
                deps: reads.len(),
            });
            self.values.put(
                &reads,
                Name::Memo(key),
                Value::Memo(Kept {
                    vals: found.clone(),
                    within,
                }),
            );
        }
        merge(self.frame.reads.get_mut(), &reads);
        found
    }
}

fn key(id: Id<Entry>, args: &[Vals], native: Option<&Entry>) -> Key {
    let mut key = SmallVec::new();
    for (at, arg) in args.iter().enumerate() {
        if native.is_none_or(|f| matches!(f.arg(at), Arg::Set | Arg::Rest)) {
            key.push(crate::tree::value::Val::Sym(arg.len() as u32));
        }
        key.extend_from_slice(arg);
    }
    (id, key)
}
