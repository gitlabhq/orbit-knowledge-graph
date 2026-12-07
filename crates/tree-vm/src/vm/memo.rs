use smallvec::SmallVec;

use crate::base::id::Id;
#[cfg(feature = "profile")]
use crate::exec::store::Effects;
use crate::exec::store::{ENDS, Key, NODE, ROUND, Read, Reads, Record, Value, add, merge};
#[cfg(feature = "profile")]
use crate::observe::{Event, MemoOp};
use crate::program::Cache;
use crate::program::expr::Expr;
use crate::program::host::{Access, Arg, Entry};
use crate::tree::value::{Val, Vals};
use crate::vm::{Site, Vm};

impl<'t> Vm<'t> {
    pub(crate) fn get<T>(&mut self, k: &Key, f: impl FnOnce(&Value) -> T) -> Option<T> {
        let frame = &mut *self.frame;
        let hit = |row: &Record| {
            merge(frame.reads.get_mut(), &row.reads);
            let ends = Read::whole(ENDS);
            if row.reads.binary_search(&ends).is_ok() {
                add(&mut frame.out.reads, ends);
            }
            if let Some(effects) = &row.effects {
                frame.out.effects.extend(effects);
            }
            f(&row.value)
        };
        self.view.store.get(k, hit)
    }

    pub(crate) fn put(&mut self, k: Key, row: Record) {
        self.view.store.put(k, row);
    }

    fn open_round(&mut self, k: &Key, partial: Vals) -> u32 {
        self.frame.round += 1;
        let round = self.frame.round;
        let reads = Reads::from_slice(&[Read::part(ROUND, round)]);
        let row = Record::new(
            Value::Partial {
                vals: partial,
                entered_again: false,
            },
            reads,
            Default::default(),
        );
        self.view.store.put(k.clone(), row);
        round
    }

    fn reenter(&mut self, k: &Key, entered: bool) -> bool {
        self.view.store.open(|t| match t.get_mut(k) {
            Some(Record {
                value:
                    Value::Partial {
                        entered_again: mark,
                        ..
                    },
                ..
            }) if *mark != entered => {
                *mark = entered;
                true
            }
            _ => false,
        })
    }

    pub(crate) fn cached(
        &mut self,
        callee: Id<Entry>,
        args: SmallVec<[Vals; 3]>,
        site: Site<'t>,
        env: &mut [Vals],
    ) -> Vals {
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
            None if registry.function(callee).cache == Cache::On => Cache::On,
            None => {
                self.count(callee, |c| c.calls += 1);
                #[cfg(feature = "profile")]
                call(true);
                let found = self.invoke(callee, &args, site, env);
                #[cfg(feature = "profile")]
                call(false);
                return found;
            }
        };
        let native = def.is_none().then(|| registry.function(callee));
        let key = self.key(callee, &args, native, site, env);
        if def.is_none() && self.reenter(&key, true) {
            let found = self.invoke(callee, &args, site, env);
            self.reenter(&key, false);
            return found;
        }
        if let Some((found, open)) = self.get(&key, |v| match v {
            Value::Vals(found) => (found.clone(), false),
            Value::Partial { vals: found, .. } => (found.clone(), true),
            _ => unreachable!("a call row"),
        }) {
            #[cfg(feature = "profile")]
            memo(&key, if open { MemoOp::Busy } else { MemoOp::Hit });
            if !open {
                self.count(callee, |c| c.hits += 1);
            }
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
        let mut round = self.open_round(&key, Vals::new());
        self.frame.rounds.push(round);
        let reads_before = std::mem::take(self.frame.reads.get_mut());
        self.frame.last.set(u32::MAX);
        let written = self.frame.written;
        let effects = self.frame.out.effects.len();
        let edits = self.frame.out.edits.len();
        let mut rounds = 0;
        let (found, killed, settled) = loop {
            let found = stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, || match def {
                Some(d) => self.run_cases(&d.cases, &args),
                None => self.invoke(callee, &args, site, env),
            });
            let killed = self.view.meter.killed();
            let own = Read::part(ROUND, round);
            let reads = self.frame.reads.get_mut();
            let head = reads.binary_search(&own).map(|at| reads.remove(at)).is_ok();
            let open = &self.frame.rounds;
            let alone = head
                && !(reads.iter().filter_map(|r| r.round()))
                    .any(|r| r != round && open.contains(&r));
            let grew =
                !killed && alone && self.view.store.open(|t| {
                    matches!(t.get(&key), Some(Record { value: Value::Partial { vals: p, .. }, .. })
                    if found != *p)
                });
            if !grew || rounds == self.view.program.cap {
                break (found, killed, alone && !grew && !killed);
            }
            rounds += 1;
            #[cfg(feature = "profile")]
            memo(&key, MemoOp::Round(rounds as u32));
            self.view.store.drop_now(&[own]);
            self.frame.out.effects.truncate(effects);
            round = self.open_round(&key, found);
            *self.frame.rounds.last_mut().expect("an open round") = round;
            self.count(callee, |c| c.cycles += 1);
        };
        #[cfg(feature = "profile")]
        call(false);
        self.frame.rounds.pop();
        match settled {
            true => _ = self.view.store.open(|t| t.remove(&key)),
            false => _ = self.view.store.drop_now(&[Read::part(ROUND, round)]),
        }
        let reads = std::mem::replace(self.frame.reads.get_mut(), reads_before);
        self.frame.last.set(u32::MAX);
        if killed {
            return Vals::new();
        }
        merge(self.frame.reads.get_mut(), &reads);
        if written == self.frame.written
            && edits == self.frame.out.edits.len()
            && cache == Cache::On
        {
            let effects = self.frame.out.effects.since(effects);
            let mut reads = reads;
            add(&mut reads, Read::part(NODE, self.view.at));
            #[cfg(feature = "profile")]
            engine.on(Event::Stored {
                name: label,
                key: {
                    use std::hash::BuildHasher as _;
                    rustc_hash::FxBuildHasher.hash_one(&key)
                },
                bytes: bytes(&key, &found, &reads, &effects),
                deps: reads.len(),
            });
            self.put(key, Record::new(Value::Vals(found.clone()), reads, effects));
        }
        found
    }
}

impl<'t> Vm<'t> {
    fn key(
        &self,
        id: Id<Entry>,
        args: &[Vals],
        native: Option<&Entry>,
        site: Site<'t>,
        env: &[Vals],
    ) -> Key {
        let mut key = SmallVec::new();
        if let Some(f) = native {
            key.push(Val::Int(site.id));
            if f.reads.contains(&Access::Caller) {
                key.push(Val::Int(self.ti.get()));
            }
        }
        let lambdas = &self.view.engine.image.runtime.lambdas;
        for (k, arg) in args.iter().enumerate() {
            if let Some(Expr::Lambda(l)) = site.args.get(k) {
                key.push(Val::Int(*l));
                for &slot in &lambdas[*l as usize].reads {
                    let vals = &env[usize::from(slot)];
                    key.push(Val::Int(vals.len() as u32));
                    key.extend_from_slice(vals);
                }
                continue;
            }
            if native.is_none_or(|f| matches!(f.arg(k), Arg::Set | Arg::Rest)) {
                key.push(Val::Int(arg.len() as u32));
            }
            key.extend_from_slice(arg);
        }
        Key::Call(self.view.at, self.rules as u8, id, key)
    }
}

#[cfg(feature = "profile")]
fn bytes(key: &Key, found: &Vals, reads: &Reads, effects: &Effects) -> [usize; 5] {
    use std::mem::size_of;
    let spilled = |n: usize, spilled: bool, each: usize| if spilled { n * each } else { 0 };
    let args = match key {
        Key::Call(.., args) => spilled(args.capacity(), args.spilled(), size_of::<Val>()),
        _ => 0,
    };
    let [bytes, edges, cuts] = effects.len();
    [
        size_of::<Record>(),
        size_of::<Key>() + args,
        spilled(found.capacity(), found.spilled(), size_of::<Val>()),
        bytes + edges * size_of::<crate::tree::Edge>() + cuts * size_of::<crate::sentinel::Stop>(),
        spilled(reads.capacity(), reads.spilled(), size_of::<Read>()),
    ]
}
