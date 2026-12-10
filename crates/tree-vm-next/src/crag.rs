use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::rel::{DepKey, Edge};
use crate::val::{Val, Vals};

/// Memo key: `(phase, fn_id, args)` stack-allocated for up to 4 vals (99% of calls = zero heap alloc!).
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct MemoKey {
    pub phase: u16,
    pub func: u32,
    pub args: SmallVec<[Val; 4]>,
}

/// Unified dependency recorded while evaluating a memo or item.
#[derive(Clone, Default)]
pub struct Deps {
    pub keys: FxHashMap<DepKey, u32>,
    /// `memo_id -> (serial, observed_changed_at)` for Red-Green early cutoff & ABA immunity.
    pub memos: FxHashMap<u32, (u32, u32)>,
}

impl Deps {
    #[inline]
    pub fn record_key(&mut self, k: DepKey, ver: u32) {
        self.keys.entry(k).or_insert(ver);
    }
    #[inline]
    pub fn record_memo(&mut self, id: u32, serial: u32, changed_at: u32) {
        self.memos.insert(id, (serial, changed_at));
    }
    pub fn merge_from(&mut self, mut other: Deps) {
        for (k, v) in other.keys.drain() {
            self.keys.entry(k).or_insert(v);
        }
        for (id, meta) in other.memos.drain() {
            self.memos.insert(id, meta);
        }
    }
    pub fn clear(&mut self) {
        self.keys.clear();
        self.memos.clear();
    }
}

/// Side-effects accumulated during a memoized call and replayed on cache hit (Salsa Accumulator).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Effects {
    pub edges: Box<[Edge]>,
    pub out: Box<[u8]>,
}

impl Effects {
    pub fn is_empty(&self) -> bool {
        self.edges.is_empty() && self.out.is_empty()
    }
}

#[derive(Clone)]
pub struct Memo {
    pub key: MemoKey,
    pub serial: u32,
    pub val: Box<[Val]>,
    pub effects: Effects,
    pub dep_keys: Box<[(DepKey, u32)]>,
    pub dep_memos: Box<[(u32, u32, u32)]>,
    pub verified_at: u32,
    pub changed_at: u32,
}

/// Data Structure 3: Red-Green CRAG Memo Table with early cutoff (`verified_at`, `changed_at`).
#[derive(Clone, Default)]
pub struct Crag {
    rows: Vec<Memo>,
    index: FxHashMap<MemoKey, u32>,
    next_serial: u32,
}

impl Crag {
    #[inline]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    #[inline]
    pub fn find(&self, key: &MemoKey) -> Option<u32> {
        self.index.get(key).copied()
    }

    #[inline]
    pub fn get(&self, id: u32) -> Option<&Memo> {
        self.rows.get(id as usize)
    }

    #[inline]
    pub fn mark_verified(&mut self, id: u32, serial: u32, rev: u32) {
        if let Some(m) = self.rows.get_mut(id as usize)
            && m.serial == serial
        {
            m.verified_at = rev;
        }
    }

    /// Upserts a memo; preserves `(id, serial, changed_at)` when `(val, effects)` is unchanged (early cutoff!).
    pub fn upsert(
        &mut self,
        key: MemoKey,
        val: Box<[Val]>,
        effects: Effects,
        deps: &mut Deps,
        rev: u32,
    ) -> u32 {
        let dep_keys: Box<[(DepKey, u32)]> = if deps.keys.is_empty() {
            Box::default()
        } else {
            deps.keys.drain().collect()
        };
        let dep_memos: Box<[(u32, u32, u32)]> = if deps.memos.is_empty() {
            Box::default()
        } else {
            deps.memos
                .drain()
                .map(|(id, (ser, chg))| (id, ser, chg))
                .collect()
        };

        if let Some(&id) = self.index.get(&key) {
            let old = &mut self.rows[id as usize];
            let unchanged = old.val == val && old.effects == effects;
            old.val = val;
            old.effects = effects;
            old.dep_keys = dep_keys;
            old.dep_memos = dep_memos;
            old.verified_at = rev;
            if !unchanged {
                old.changed_at = rev;
            }
            return id;
        }

        self.next_serial = self.next_serial.wrapping_add(1);
        let id = self.rows.len() as u32;
        self.index.insert(key.clone(), id);
        self.rows.push(Memo {
            key,
            serial: self.next_serial,
            val,
            effects,
            dep_keys,
            dep_memos,
            verified_at: rev,
            changed_at: rev,
        });
        id
    }

    pub fn vals_of(&self, id: u32) -> Vals {
        Vals::from_slice(&self.rows[id as usize].val)
    }

    pub fn clear(&mut self) {
        self.rows.clear();
        self.index.clear();
    }

    /// Flattens `deps.memos` into their transitive leaf `DepKey`s so `deps` stays valid even if `Crag` is cleared.
    pub fn flatten_deps(&self, deps: &mut Deps) {
        if deps.memos.is_empty() {
            return;
        }
        let mut stack: Vec<u32> = deps.memos.keys().copied().collect();
        let mut seen = rustc_hash::FxHashSet::default();
        deps.memos.clear();
        while let Some(id) = stack.pop() {
            if !seen.insert(id) {
                continue;
            }
            if let Some(m) = self.get(id) {
                for &(k, v) in &m.dep_keys {
                    deps.keys.entry(k).or_insert(v);
                }
                for &(cid, _, _) in &m.dep_memos {
                    stack.push(cid);
                }
            }
        }
    }
}
