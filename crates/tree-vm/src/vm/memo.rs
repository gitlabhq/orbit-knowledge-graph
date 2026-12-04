use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::store::{ROUND, Read, Shared, add, merge};
#[cfg(feature = "profile")]
use crate::observe::{Event, MemoOp};
use crate::program::host::{Arg, Entry};
use crate::program::{Cache, Key};
use crate::tree::value::Vals;
use crate::vm::{Name, Value, Vm};

/// The calls open on a call stack, each with its partial result and its round. A value computed
/// while a round is open reads it; a head that does not converge changes its round, which drops
/// those values.
#[derive(Default)]
pub(crate) struct Cycle {
    open: FxHashMap<Key, (Vals, u32)>,
    reinvoking: FxHashSet<Key>,
    next: u32,
}

impl Cycle {
    fn round(&mut self) -> u32 {
        self.next += 1;
        self.next
    }

    /// Whether a read is of a round still open other than `own`.
    fn reads_open(&self, reads: &[Read], own: u32) -> bool {
        reads
            .iter()
            .filter_map(|r| r.round())
            .any(|r| r != own && self.open.values().any(|o| o.1 == r))
    }
}

pub(crate) type RunMemo = Shared<Name, Vals>;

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
            add(self.frame.reads.get_mut(), Read::part(ROUND, round));
            return found;
        }
        let name = Name::Memo(key);
        if let Some((reads, Value::Memo(found))) = self.values.get(&name) {
            let found = found.clone();
            merge(self.frame.reads.get_mut(), &reads.clone());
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
        {
            memo(&key, MemoOp::Miss);
            call(true);
        }
        let mut round = self.frame.cycle.round();
        self.frame
            .cycle
            .open
            .insert(key.clone(), (Vals::new(), round));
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
            let own = Read::part(ROUND, round);
            let reads = self.frame.reads.get_mut();
            let head = reads.binary_search(&own).map(|at| reads.remove(at)).is_ok();
            let cycle = &mut self.frame.cycle;
            let alone = head && !cycle.reads_open(reads, round);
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
            self.values.drop(&[own]);
            let cycle = &mut self.frame.cycle;
            round = cycle.round();
            cycle.open.insert(key.clone(), (found, round));
            self.count(callee, |c| c.cycles += 1);
        };
        #[cfg(feature = "profile")]
        call(false);
        self.frame.cycle.open.remove(&key);
        if !settled {
            self.values.drop(&[Read::part(ROUND, round)]);
        }
        let reads = std::mem::replace(self.frame.reads.get_mut(), reads_before);
        self.frame.last.set(u32::MAX);
        if killed {
            return Vals::new();
        }
        let own = self.slot();
        let shared = !self.frame.cycle.reads_open(&reads, 0)
            && reads.iter().all(|r| r.part_of() != Some(own));
        let keep = written == self.frame.written && cache == Cache::On;
        if let (true, true, Some((w, name))) = (keep, shared, run_memo) {
            w.put(&reads, name, found.clone());
        } else if keep {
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
            self.values
                .put(&reads, Name::Memo(key), Value::Memo(found.clone()));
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
