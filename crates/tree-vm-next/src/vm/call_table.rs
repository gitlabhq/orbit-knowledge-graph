use std::sync::Arc;
use std::time::Duration;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::base::hash;
use crate::base::val::{Loc, Val, Vals, hash_vals_128};
use crate::program::Outcome;
use crate::session::{MemoEntry, MemoKey};
use crate::vm::view::{DepFrame, View, Writes, sample_ns};

pub(crate) struct ActiveCall {
    pub hash: u64,
    pub key: MemoKey,
    pub value: Vals,
    pub reentered: bool,
}

pub(crate) struct CycleEntry {
    pub key: MemoKey,
    pub vals: Vals,
}

pub(crate) struct MemoFrame {
    pub func: u32,
    pub call_hash: u64,
    pub depth: usize,
    pub dep: DepFrame,
    pub wrote_mark: usize,
    pub out_mark: usize,
    pub saved_low: usize,
    pub start_steps: u64,
    pub started: Option<Duration>,
    pub had_cycle: bool,
    pub cache: bool,
    pub cyclic: bool,
    pub acyclic_key: Option<MemoKey>,
}

pub(crate) struct CallTable {
    pub busy: Vec<ActiveCall>,
    pub busy_counts: Vec<u32>,
    pub busy_index: FxHashMap<u64, SmallVec<[u32; 2]>>,
    pub cycle_memo: FxHashMap<u64, CycleEntry>,
    pub local_memo: FxHashMap<u64, Arc<MemoEntry>>,
    pub cycle_floor: usize,
    pub low: usize,
}

impl Default for CallTable {
    fn default() -> Self {
        Self {
            busy: Vec::new(),
            busy_counts: Vec::new(),
            busy_index: FxHashMap::default(),
            cycle_memo: FxHashMap::default(),
            local_memo: FxHashMap::default(),
            cycle_floor: usize::MAX,
            low: usize::MAX,
        }
    }
}

pub(crate) fn memo_key(func: u32, scope: usize, phase: u16, args: &[Vals]) -> MemoKey {
    let single = args.iter().all(|a| a.len() == 1);
    let mut arg_vals: SmallVec<[Val; 2]> = SmallVec::new();
    if single {
        arg_vals.extend(args.iter().map(|a| a[0]));
    } else {
        for (pos, arg) in args.iter().enumerate() {
            if pos > 0 {
                arg_vals.push(Val::Node(Loc::new(u32::MAX, u32::MAX)));
            }
            if arg.len() <= 4 {
                arg_vals.extend_from_slice(arg);
            } else {
                let d = hash_vals_128(arg);
                arg_vals.extend_from_slice(&[
                    Val::Node(Loc::new(u32::MAX, arg.len() as u32)),
                    Val::Int(d as i64),
                    Val::Int((d >> 64) as i64),
                ]);
            }
        }
    }
    MemoKey {
        func,
        scope: scope as u32,
        phase,
        single,
        args: arg_vals,
    }
}

impl CallTable {
    pub fn clear_cycles(&mut self) {
        self.cycle_memo.clear();
        self.cycle_floor = usize::MAX;
    }

    pub fn clear_local(&mut self) {
        self.local_memo.clear();
    }

    fn lookup_memo(
        &mut self,
        view: &View<'_>,
        call_hash: u64,
        key: &MemoKey,
    ) -> Option<Arc<MemoEntry>> {
        if let Some(entry) = self.local_memo.get(&call_hash).filter(|e| e.key == *key) {
            return Some(Arc::clone(entry));
        }
        let entry = view.session.memo_get(call_hash).filter(|e| e.key == *key)?;
        if self.local_memo.len() < 1024 && entry.approx_bytes() <= 4096 {
            self.local_memo.insert(call_hash, Arc::clone(&entry));
        }
        Some(entry)
    }

    #[inline]
    fn inc_busy(&mut self, func: usize) {
        if func >= self.busy_counts.len() {
            self.busy_counts.resize(func + 1, 0);
        }
        self.busy_counts[func] += 1;
    }

    #[allow(clippy::too_many_arguments)]
    pub fn begin(
        &mut self,
        view: &View<'_>,
        writes: &mut Writes,
        func: u32,
        args: &[Vals],
        cache: bool,
        cyclic: bool,
        started: Option<Duration>,
    ) -> Result<MemoFrame, (Vals, Outcome)> {
        if !cyclic {
            let key = memo_key(func, view.scope, view.phase_idx, args);
            let call_hash = hash(&key);
            if let Some(entry) = self.lookup_memo(view, call_hash, &key) {
                view.session.note_memo_hit(func);
                writes.push_dep_memo(Arc::clone(&entry.deps));
                return Err((Vals::from_slice(&entry.vals), Outcome::Hit));
            }
            view.session.note_memo_miss(func);
            let dep = writes.push_dep_frame();
            return Ok(MemoFrame {
                func,
                call_hash,
                depth: usize::MAX,
                dep,
                wrote_mark: writes.wrote.len(),
                out_mark: writes.out.len(),
                saved_low: usize::MAX,
                start_steps: writes.steps,
                started,
                had_cycle: false,
                cache: true,
                cyclic: false,
                acyclic_key: Some(key),
            });
        }
        let active = self.busy_counts.get(func as usize).copied().unwrap_or(0);
        if !cache && self.cycle_memo.is_empty() && active == 0 {
            self.inc_busy(func as usize);
            return Ok(MemoFrame {
                func,
                call_hash: 0,
                depth: usize::MAX,
                dep: Default::default(),
                wrote_mark: 0,
                out_mark: 0,
                saved_low: usize::MAX,
                start_steps: 0,
                started,
                had_cycle: false,
                cache: false,
                cyclic: true,
                acyclic_key: None,
            });
        }
        let key = memo_key(func, view.scope, view.phase_idx, args);
        let call_hash = hash(&key);
        if active > 0
            && let Some(pos) = self.busy_index.get(&call_hash).and_then(|ps| {
                ps.iter()
                    .rev()
                    .copied()
                    .map(|p| p as usize)
                    .find(|&p| self.busy[p].key == key)
            })
        {
            view.session.note_memo_cycle(func);
            self.busy[pos].reentered = true;
            self.low = self.low.min(pos);
            return Err((self.busy[pos].value.clone(), Outcome::Cycle));
        }
        if let Some(entry) = self.cycle_memo.get(&call_hash).filter(|e| e.key == key) {
            self.low = self.low.min(self.cycle_floor);
            return Err((entry.vals.clone(), Outcome::Hit));
        }
        if cache {
            if let Some(entry) = self.lookup_memo(view, call_hash, &key) {
                view.session.note_memo_hit(func);
                writes.push_dep_memo(Arc::clone(&entry.deps));
                return Err((Vals::from_slice(&entry.vals), Outcome::Hit));
            }
            view.session.note_memo_miss(func);
        }
        let dep = writes.push_dep_frame();
        self.inc_busy(func as usize);
        let depth = self.busy.len();
        self.busy_index
            .entry(call_hash)
            .or_default()
            .push(depth as u32);
        self.busy.push(ActiveCall {
            hash: call_hash,
            key,
            value: Vals::new(),
            reentered: false,
        });
        Ok(MemoFrame {
            func,
            call_hash,
            depth,
            dep,
            wrote_mark: writes.wrote.len(),
            out_mark: writes.out.len(),
            saved_low: std::mem::replace(&mut self.low, usize::MAX),
            start_steps: writes.steps,
            started,
            had_cycle: false,
            cache,
            cyclic: true,
            acyclic_key: None,
        })
    }

    pub fn exit(&mut self, writes: &mut Writes, m: &mut MemoFrame) -> Option<MemoKey> {
        if !m.cyclic {
            writes.restore_dep_frame(m.dep);
            m.acyclic_key.take()
        } else if m.depth == usize::MAX {
            self.busy_counts[m.func as usize] -= 1;
            None
        } else {
            let active = self.busy.pop().expect("active");
            if let Some(ps) = self.busy_index.get_mut(&active.hash) {
                ps.pop();
                if ps.is_empty() {
                    self.busy_index.remove(&active.hash);
                }
            }
            self.busy_counts[active.key.func as usize] -= 1;
            writes.restore_dep_frame(m.dep);
            Some(active.key)
        }
    }

    pub fn complete(
        &mut self,
        view: &View<'_>,
        writes: &mut Writes,
        mut m: MemoFrame,
        vals: &Vals,
    ) -> (u32, Outcome, u64) {
        if let Some(key) = self.exit(writes, &mut m) {
            let pure = writes.wrote.len() == m.wrote_mark && writes.out.len() == m.out_mark;
            let cost = if m.had_cycle {
                64
            } else {
                writes.steps.saturating_sub(m.start_steps)
            };
            if m.cyclic && self.low < m.depth {
                if pure && !writes.is_cut() && writes.local_clean() && self.cycle_memo.len() < 8192
                {
                    self.cycle_floor = self.cycle_floor.min(self.low);
                    self.cycle_memo.insert(
                        m.call_hash,
                        CycleEntry {
                            key,
                            vals: vals.clone(),
                        },
                    );
                }
            } else {
                if m.cache && pure && !writes.is_cut() && writes.local_clean() && cost >= 8 {
                    let memo_deps = writes.finish_dep_frame(m.dep);
                    if m.cyclic {
                        self.low = usize::MAX;
                    }
                    let entry = Arc::new(MemoEntry {
                        key,
                        vals: vals.as_slice().into(),
                        deps: memo_deps,
                    });
                    if self.local_memo.len() < 1024 && entry.approx_bytes() <= 4096 {
                        self.local_memo.insert(m.call_hash, Arc::clone(&entry));
                    }
                    view.session.memo_put(m.call_hash, entry);
                }
                if m.cyclic && m.depth <= self.cycle_floor {
                    self.clear_cycles();
                }
            }
            if m.cyclic {
                self.low = self.low.min(m.saved_low);
            }
        }
        let outcome = if !m.cache && view.cache_memos && writes.local_clean() {
            Outcome::Gated
        } else {
            Outcome::Miss
        };
        (m.func, outcome, m.started.map_or(0, sample_ns))
    }
}
