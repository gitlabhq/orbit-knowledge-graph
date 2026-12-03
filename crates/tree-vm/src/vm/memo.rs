use std::cell::Cell;
use std::collections::VecDeque;
use std::rc::Rc;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::program::host::{Arg, Entry};
use crate::program::{Cache, Key};
use crate::tree::value::{Val, Vals};
use crate::vm::{TREE, Vm};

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

/// A kept result, the epochs it read, and, while a cycle settles, the round and heads it read.
struct Kept {
    vals: Vals,
    read: SmallVec<[(u8, u64); 4]>,
    within: Option<(u64, Reads)>,
    hit: Cell<bool>,
}

/// One tree's call results, and the frame of the cycles open on its call stack.
#[derive(Default)]
pub(crate) struct Memo {
    entries: FxHashMap<Key, Kept>,
    open: FxHashMap<Key, Vals>,
    clocks: FxHashMap<Id<Entry>, VecDeque<Key>>,
    swept: usize,
    cycle_reads: Reads,
    heads: FxHashMap<Key, u32>,
    reinvoking: FxHashSet<Key>,
    round: u64,
}

impl Memo {
    fn fresh(&self, kept: &Kept, epochs: &[u64]) -> bool {
        kept.read.iter().all(|&(r, e)| epochs[usize::from(r)] == e)
            && kept
                .within
                .as_ref()
                .is_none_or(|(round, _)| *round == self.round)
    }

    /// Drops stale entries once the table doubles since the last sweep.
    fn sweep(&mut self, epochs: &[u64]) {
        let len = self.entries.len();
        if len < 1024 || len < 2 * self.swept {
            return;
        }
        let entries = std::mem::take(&mut self.entries);
        self.entries = entries
            .into_iter()
            .filter(|(_, k)| self.fresh(k, epochs))
            .collect();
        self.swept = self.entries.len();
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

    fn head(&mut self, key: &Key) -> u32 {
        let next = self.heads.len() as u32;
        *self.heads.entry(key.clone()).or_insert(next)
    }
}

impl Vm<'_> {
    /// One call through the memo: a call on the stack returns its partial result and marks the cycle;
    /// a fresh entry returns; else the body runs, again while it heads a cycle whose result grew.
    pub(crate) fn cached(&mut self, callee: Id<Entry>, args: SmallVec<[Vals; 3]>) -> Vals {
        if !self.meter().tick() {
            return Vals::new();
        }
        let engine = self.view.engine;
        let registry = &engine.image.runtime.registry;
        let def = registry.def_of(callee).map(|d| &engine.image.plan.defs[d]);
        let cache = match def {
            Some(d) => d.cache,
            None if registry.function(callee).cache => Cache::On,
            None => {
                self.count(callee, |c| c.calls += 1);
                return self.invoke(callee, &args);
            }
        };
        let key = key(
            callee,
            &args,
            def.is_none().then(|| registry.function(callee)),
        );
        if let Some(partial) = self.st.memo.open.get(&key) {
            if def.is_none() && self.st.memo.reinvoking.insert(key.clone()) {
                let found = self.invoke(callee, &args);
                self.st.memo.reinvoking.remove(&key);
                return found;
            }
            let found = partial.clone();
            let head = self.st.memo.head(&key);
            self.st.memo.cycle_reads.insert(head);
            return found;
        }
        if let Some(kept) = self.st.memo.entries.get(&key)
            && self.st.memo.fresh(kept, &self.st.epochs)
        {
            kept.hit.set(true);
            let found = kept.vals.clone();
            self.st.used |= kept.read.iter().fold(0, |m, &(r, _)| m | 1 << r);
            if let Some((_, read)) = &kept.within {
                let read = read.clone();
                self.st.memo.cycle_reads.merge(&read);
            }
            self.count(callee, |c| c.hits += 1);
            return found;
        }
        self.count(callee, |c| {
            c.misses += 1;
            c.calls += 1;
        });
        self.st.memo.sweep(&self.st.epochs);
        self.st.memo.open.insert(key.clone(), Vals::new());
        let outer = std::mem::take(&mut self.st.memo.cycle_reads);
        let (written, used) = (self.st.written, std::mem::take(&mut self.st.used));
        let mut rounds = 0;
        let (found, killed) = loop {
            let found = stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, || match def {
                Some(d) => self.run_cases(&d.cases, &args, false),
                None => self.invoke(callee, &args),
            });
            let killed = self.meter().killed();
            let memo = &mut self.st.memo;
            let heads = memo
                .heads
                .get(&key)
                .is_some_and(|&h| memo.cycle_reads.remove(h));
            let grew = !killed
                && heads
                && memo.cycle_reads.0.is_empty()
                && (memo.open.get(&key)).is_some_and(|p| {
                    !(found.len() == p.len() && found.iter().all(|v| p.contains(v)))
                });
            if !grew || rounds == self.view.program.cap {
                break (found, killed);
            }
            rounds += 1;
            memo.open.insert(key.clone(), found);
            memo.round += 1;
            self.count(callee, |c| c.cycles += 1);
        };
        let memo = &mut self.st.memo;
        memo.open.remove(&key);
        let read = memo.cycle_reads.clone();
        memo.cycle_reads.merge(&outer);
        let found = match killed {
            true => Vals::new(),
            false => found,
        };
        if !killed {
            if written != self.st.written || cache == Cache::Off {
                self.st.memo.entries.remove(&key);
            } else {
                let provisional = !read.0.is_empty();
                let deps = self.st.used | 1 << TREE;
                let epochs = &self.st.epochs;
                let kept = Kept {
                    vals: found.clone(),
                    read: (0..64u8)
                        .filter(|&r| deps & (1 << r) != 0)
                        .map(|r| (r, epochs[usize::from(r)]))
                        .collect(),
                    within: provisional.then(|| (self.st.memo.round, read)),
                    hit: Cell::new(false),
                };
                self.st.memo.entries.insert(key.clone(), kept);
                if let Cache::Lru(bound) = cache
                    && !provisional
                {
                    self.st.memo.bound(key, bound);
                }
            }
        }
        self.st.used |= used;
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
