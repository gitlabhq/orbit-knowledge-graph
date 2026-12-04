use std::cell::Cell;
use std::collections::VecDeque;
use std::rc::Rc;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
#[cfg(feature = "profile")]
use crate::observe::{Event, MemoOp};
use crate::program::host::{Arg, Entry};
use crate::program::{Cache, Key};
use crate::tree::value::{Val, Vals};
use crate::vm::{Instances, TREE, Vm};
#[cfg(feature = "profile")]
use rustc_hash::FxBuildHasher;
#[cfg(feature = "profile")]
use std::hash::BuildHasher as _;

/// The cycle heads a call read, shared copy-on-write: a hit inside a large cycle replays its whole set.
#[derive(Clone, Default)]
struct Reads(Rc<FxHashSet<u32>>);

impl Reads {
    fn insert(&mut self, head: u32) {
        if !self.0.contains(&head) {
            Rc::make_mut(&mut self.0).insert(head);
        }
    }

    fn merge(&mut self, other: &Reads) {
        if Rc::ptr_eq(&self.0, &other.0) || other.0.is_empty() {
            return;
        }
        if self.0.is_empty() {
            *self = other.clone();
            return;
        }
        other.0.iter().for_each(|&h| self.insert(h));
    }

    fn remove(&mut self, head: u32) -> bool {
        self.0.contains(&head) && Rc::make_mut(&mut self.0).remove(&head)
    }
}

/// A kept result, the epochs it read, and the cycle rounds it read while they were open.
struct Kept {
    vals: Vals,
    read: SmallVec<[(u8, u64); 4]>,
    within: Option<Reads>,
    hit: Cell<bool>,
}

/// One tree's call results.
#[derive(Default)]
pub(crate) struct Memo {
    entries: FxHashMap<Key, Kept>,
    clocks: FxHashMap<Id<Entry>, VecDeque<Key>>,
    swept: usize,
}

/// The calls open on a call stack, each with its partial result and the id of its current round.
/// A round read inside a cycle is live while its call is open, settled once its head converged,
/// and dead otherwise, so entries that read it go stale.
#[derive(Default)]
pub(crate) struct Cycle {
    open: FxHashMap<Key, (Vals, u32)>,
    reads: Reads,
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
    fn pending(&self, within: &Reads) -> Option<Reads> {
        let mut live = Reads::default();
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

#[cfg(feature = "profile")]
impl Kept {
    fn bytes(&self, key: &Key) -> [usize; 5] {
        let heap = |spilled: bool, n: usize| usize::from(spilled) * n * size_of::<Val>();
        let deps = usize::from(self.read.spilled()) * self.read.capacity() * size_of::<(u8, u64)>();
        let reads = (self.within.as_ref()).map_or(0, |r| r.0.capacity() * size_of::<u32>());
        [
            size_of::<(Key, Kept)>() + 1,
            heap(key.1.spilled(), key.1.capacity()),
            heap(self.vals.spilled(), self.vals.capacity()),
            deps,
            reads,
        ]
    }
}

fn fresh(kept: &Kept, inst: &Instances, cycle: &Cycle) -> bool {
    kept.read.iter().all(|&(r, e)| inst.read(r) == Some(e))
        && (kept.within.as_ref()).is_none_or(|w| cycle.pending(w).is_some())
}

impl Memo {
    /// Drops stale entries once the table doubles since the last sweep.
    fn sweep(inst: &mut Instances, cycle: &Cycle) {
        let len = inst.memo.entries.len();
        if len < 1024 || len < 2 * inst.memo.swept {
            return;
        }
        let entries = std::mem::take(&mut inst.memo.entries);
        inst.memo.entries = (entries.into_iter())
            .filter(|(_, k)| fresh(k, inst, cycle))
            .collect();
        inst.memo.swept = inst.memo.entries.len();
    }

    /// Second-chance eviction: a hit since the last turn keeps an entry one more turn.
    fn bound(&mut self, key: Key, bound: u32) {
        let clock = self.clocks.entry(key.0).or_default();
        clock.push_back(key);
        while clock.len() > bound as usize {
            let Some(key) = clock.pop_front() else { break };
            match self.entries.get(&key) {
                Some(kept) if kept.hit.get() => {
                    kept.hit.set(false);
                    clock.push_back(key);
                }
                Some(_) => _ = self.entries.remove(&key),
                None => {}
            }
        }
    }
}

impl Vm<'_> {
    /// One call through the memo: a call on the stack returns its partial result and marks the cycle;
    /// a fresh entry returns; else the body runs, again while it heads a cycle whose result grew.
    pub(crate) fn cached(&mut self, callee: Id<Entry>, args: SmallVec<[Vals; 3]>) -> Vals {
        if !self.view.meter.tick() {
            return Vals::new();
        }
        let engine = self.view.engine;
        let registry = &engine.image.runtime.registry;
        let def = registry.def_of(callee).map(|d| &engine.image.plan.defs[d]);
        #[cfg(feature = "profile")]
        let (module, name) = match def {
            Some(d) => ("", d.name.as_str()),
            None => (registry.module_of(callee), registry.function(callee).name),
        };
        #[cfg(feature = "profile")]
        let call = |begin| {
            engine.on(Event::Call {
                module,
                name,
                begin,
            })
        };
        #[cfg(feature = "profile")]
        let memo = |key: &Key, op| {
            engine.on(Event::Memo {
                name,
                key: FxBuildHasher.hash_one(key),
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
        let inst = &mut *self.inst;
        let hit = match inst.memo.entries.get(&key) {
            Some(kept) if kept.read.iter().all(|&(r, e)| inst.read(r) == Some(e)) => {
                match kept.within.as_ref().map(|w| cycle.pending(w)) {
                    None => Some(None),
                    Some(None) => None,
                    Some(Some(live)) => Some(Some(live)),
                }
            }
            _ => None,
        };
        let hit = hit.and_then(|live| {
            let kept = inst.memo.entries.get_mut(&key)?;
            kept.hit.set(true);
            if live.as_ref().is_some_and(|l| l.0.is_empty()) {
                kept.within = None;
            }
            Some((kept.vals.clone(), kept.read.clone(), live))
        });
        if let Some((found, read, live)) = hit {
            self.frame.uses(&read);
            if let Some(live) = live {
                self.frame.cycle.reads.merge(&live);
            }
            self.count(callee, |c| c.hits += 1);
            #[cfg(feature = "profile")]
            memo(&key, MemoOp::Hit);
            return found;
        }
        self.count(callee, |c| {
            c.misses += 1;
            c.calls += 1;
        });
        #[cfg(feature = "profile")]
        (memo(&key, MemoOp::Miss), call(true));
        Memo::sweep(self.inst, &self.frame.cycle);
        let mut round = self.frame.cycle.round();
        self.frame
            .cycle
            .open
            .insert(key.clone(), (Vals::new(), round));
        let outer = std::mem::take(&mut self.frame.cycle.reads);
        let (written, used) = (self.frame.written, std::mem::take(&mut self.frame.used));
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
            let cycle = &mut self.frame.cycle;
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
        let read = cycle.reads.clone();
        cycle.reads.merge(&outer);
        let found = match killed {
            true => Vals::new(),
            false => found,
        };
        if !killed {
            let stale = written != self.frame.written || cache == Cache::Off;
            let provisional = !read.0.is_empty();
            let mut deps = std::mem::take(&mut self.frame.used);
            deps.push((TREE, self.inst.tag));
            let memo = &mut self.inst.memo;
            match stale {
                true => _ = memo.entries.remove(&key),
                false => {
                    let kept = Kept {
                        vals: found.clone(),
                        read: deps.clone(),
                        within: provisional.then_some(read),
                        hit: Cell::new(false),
                    };
                    #[cfg(feature = "profile")]
                    engine.on(Event::Stored {
                        name,
                        key: FxBuildHasher.hash_one(&key),
                        bytes: kept.bytes(&key),
                        deps: kept.read.len(),
                    });
                    memo.entries.insert(key.clone(), kept);
                    if let Cache::Lru(bound) = cache
                        && !provisional
                    {
                        memo.bound(key, bound);
                    }
                }
            }
            deps.pop();
            self.frame.used = deps;
        }
        self.frame.uses(&used);
        found
    }
}

fn key(id: Id<Entry>, args: &[Vals], native: Option<&Entry>) -> Key {
    let mut key = SmallVec::new();
    for (at, arg) in args.iter().enumerate() {
        if native.is_none_or(|f| matches!(f.arg(at), Arg::Set | Arg::Rest)) {
            key.push(Val::Sym(arg.len() as u32));
        }
        key.extend_from_slice(arg);
    }
    (id, key)
}
