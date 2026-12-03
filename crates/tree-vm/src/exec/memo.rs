use std::cell::Cell;

use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::cases::run_cases;
use crate::exec::step::Step;
use crate::exec::store::{Kept, Reads, TREE};
use crate::plan::{Body, Op, ROUNDS};
use crate::program::counters::Counts;
use crate::program::host::{Arg, Entry};
use crate::program::{Cache, Key};
use crate::tree::value::Vals;

/// One call's memo ops, run from the callee's op range: enter, probe, open, body, settle the cycle, close, put, return.
pub(crate) fn cached(step: &mut Step<'_>, callee: Id<Entry>, args: SmallVec<[Vals; 3]>) -> Vals {
    if !step.meter.tick() {
        return Vals::new();
    }
    let plan = &step.engine.image.plan;
    let owner = plan.callee[&callee];
    let ops = plan.node(owner).ops.clone();
    if ops.is_empty() {
        count(step, callee, |c| c.calls += 1);
        return invoke(step, callee, &args);
    }
    let key = key(step, callee, &args);
    let def = step.engine.image.plan.registry.def_of(callee).is_some();
    let (mut found, mut pc, mut rounds, mut killed) = (Vals::new(), ops.start, 0, false);
    let (mut outer, mut written, mut read, mut used) = (Reads::default(), 0, Reads::default(), 0);
    loop {
        let local = &mut *step.local;
        pc = match plan.op(pc) {
            Op::MemoEnter { cycle } => match local.memos.open.get(&key) {
                Some(_) if !def && local.reinvoking.insert(key.clone()) => {
                    found = invoke(step, callee, &args);
                    step.local.reinvoking.remove(&key);
                    *cycle
                }
                Some(partial) => {
                    found = partial.clone();
                    let head = local.head(&key);
                    local.cycle_reads.insert(head);
                    *cycle
                }
                None => pc + 1,
            },
            Op::MemoGet { hit } => match fresh(step, &key) {
                Some(kept) => {
                    found = kept;
                    count(step, callee, |c| c.hits += 1);
                    *hit
                }
                None => pc + 1,
            },
            Op::Open => {
                count(step, callee, |c| c.misses += 1);
                count(step, callee, |c| c.calls += 1);
                let local = &mut *step.local;
                local.sweep();
                local.memos.open.insert(key.clone(), Vals::new());
                outer = std::mem::take(&mut local.cycle_reads);
                written = local.written;
                used = std::mem::take(&mut local.used);
                pc + 1
            }
            Op::Body => {
                found = stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, || {
                    match plan.node(owner).body {
                        Body::Def(_) => run_cases(step, owner, &args),
                        _ => invoke(step, callee, &args),
                    }
                });
                killed = step.meter.killed();
                pc + 1
            }
            Op::Settled { head } => {
                let heads = (local.heads.get(&key)).is_some_and(|&h| local.cycle_reads.remove(h));
                let grew = !killed
                    && heads
                    && local.cycle_reads.is_empty()
                    && (local.memos.open.get(&key)).is_some_and(|partial| {
                        !(found.len() == partial.len() && found.iter().all(|v| partial.contains(v)))
                    });
                match grew && rounds < ROUNDS {
                    false => pc + 1,
                    true => {
                        rounds += 1;
                        local.memos.open.insert(key.clone(), found.clone());
                        local.round += 1;
                        count(step, callee, |c| c.cycles += 1);
                        *head
                    }
                }
            }
            Op::Close => {
                local.memos.open.remove(&key);
                read = local.cycle_reads.clone();
                local.cycle_reads.merge(&outer);
                pc + 1
            }
            Op::Put => {
                let cache = match &plan.node(owner).body {
                    Body::Def(def) => def.cache,
                    _ => Cache::On,
                };
                if killed {
                    found = Vals::new();
                } else if written != local.written || cache == Cache::Off {
                    local.memos.entries.remove(&key);
                } else {
                    put(step, key.clone(), &found, std::mem::take(&mut read), cache);
                }
                step.local.used |= used;
                pc + 1
            }
            Op::Ret => return found,
            op => unreachable!("{op:?} is not a memo op"),
        };
    }
}

fn count(step: &mut Step<'_>, id: Id<Entry>, f: fn(&mut Counts)) {
    crate::program::counters::count(&mut step.local.counts, id, f);
}

fn key(step: &Step<'_>, id: Id<Entry>, args: &[Vals]) -> Key {
    let registry = &step.engine.image.plan.registry;
    let native = registry.def_of(id).is_none().then(|| registry.function(id));
    let mut key = SmallVec::new();
    for (at, arg) in args.iter().enumerate() {
        if native.is_none_or(|f| matches!(f.arg(at), Arg::Set | Arg::Rest)) {
            key.push(crate::tree::value::Val::Sym(arg.len() as u32));
        }
        key.extend_from_slice(arg);
    }
    (id, key)
}

/// A kept entry is fresh while the epochs it read are unchanged and, if provisional, its cycle round still runs.
fn fresh(step: &mut Step<'_>, key: &Key) -> Option<Vals> {
    let local = &mut *step.local;
    let kept = local.memos.entries.get(key)?;
    if local.stamp(kept.deps) != kept.stamp
        || (kept.within.as_ref()).is_some_and(|(r, _)| *r != local.round)
    {
        return None;
    }
    kept.hit.set(true);
    let (vals, deps) = (kept.vals.clone(), kept.deps);
    let within = kept.within.as_ref().map(|(_, read)| read.clone());
    local.used |= deps;
    if let Some(read) = within {
        local.cycle_reads.merge(&read);
    }
    Some(vals)
}

fn put(step: &mut Step<'_>, key: Key, found: &Vals, read: Reads, cache: Cache) {
    let local = &mut *step.local;
    let provisional = !read.is_empty();
    let deps = local.used | 1 << TREE;
    let kept = Kept {
        vals: found.clone(),
        deps,
        stamp: local.stamp(deps),
        within: provisional.then_some((local.round, read)),
        hit: Cell::new(false),
    };
    local.memos.entries.insert(key.clone(), kept);
    if let Cache::Lru(bound) = cache
        && !provisional
    {
        local.memos.bound(key, bound);
    }
}

fn invoke(step: &mut Step<'_>, id: Id<Entry>, args: &[Vals]) -> Vals {
    let f = step.engine.image.plan.registry.function(id);
    (step.engine.hooks[usize::from(f.slot)].invoke)(step, f.slot, f.index, args)
}
