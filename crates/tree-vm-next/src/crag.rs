use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::rel::{DepKey, Edge};
use crate::val::{Val, Vals};

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct MemoKey {
    pub phase: u16,
    pub func: u32,
    pub args: SmallVec<[Val; 4]>,
}

#[derive(Clone, Default)]
pub struct Deps {
    pub keys: FxHashMap<DepKey, u32>,
    pub memos: FxHashMap<u32, u32>,
}

impl Deps {
    #[inline]
    pub fn record_key(&mut self, k: DepKey, ver: u32) {
        self.keys.entry(k).or_insert(ver);
    }
    #[inline]
    pub fn record_memo(&mut self, id: u32, serial: u32) {
        self.memos.insert(id, serial);
    }
    pub fn merge_from(&mut self, mut other: Deps) {
        for (k, v) in other.keys.drain() {
            self.keys.entry(k).or_insert(v);
        }
        self.memos.extend(other.memos.drain());
    }
    pub fn clear(&mut self) {
        self.keys.clear();
        self.memos.clear();
    }
}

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
    pub serial: u32,
    pub val: Box<[Val]>,
    pub effects: Effects,
    pub dep_keys: Box<[(DepKey, u32)]>,
    pub dep_memos: Box<[(u32, u32)]>,
    pub verified_at: u32,
}

#[derive(Clone, Default)]
pub struct Crag {
    rows: Vec<Memo>,
    index: FxHashMap<MemoKey, u32>,
    next_serial: u32,
}

impl Crag {
    pub fn len(&self) -> usize {
        self.rows.len()
    }
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
    pub fn find(&self, key: &MemoKey) -> Option<u32> {
        self.index.get(key).copied()
    }
    pub fn get(&self, id: u32) -> Option<&Memo> {
        self.rows.get(id as usize)
    }
    pub fn vals_of(&self, id: u32) -> Vals {
        Vals::from_slice(&self.rows[id as usize].val)
    }
    pub fn clear(&mut self) {
        self.rows.clear();
        self.index.clear();
    }

    pub fn mark_verified(&mut self, id: u32, serial: u32, rev: u32) {
        if let Some(m) = self.rows.get_mut(id as usize)
            && m.serial == serial
        {
            m.verified_at = rev;
        }
    }

    pub fn upsert(
        &mut self,
        key: MemoKey,
        val: &Vals,
        effects: Effects,
        deps: &mut Deps,
        rev: u32,
    ) -> u32 {
        let dep_keys: Box<[_]> = if deps.keys.is_empty() {
            Box::default()
        } else {
            deps.keys.drain().collect()
        };
        let dep_memos: Box<[_]> = if deps.memos.is_empty() {
            Box::default()
        } else {
            deps.memos.drain().collect()
        };
        self.next_serial = self.next_serial.wrapping_add(1);
        let memo = Memo {
            serial: self.next_serial,
            val: val.iter().copied().collect(),
            effects,
            dep_keys,
            dep_memos,
            verified_at: rev,
        };
        if let Some(&id) = self.index.get(&key) {
            self.rows[id as usize] = memo;
            return id;
        }
        let id = self.rows.len() as u32;
        self.index.insert(key, id);
        self.rows.push(memo);
        id
    }

    pub fn flatten_deps(&self, deps: &mut Deps) {
        if deps.memos.is_empty() {
            return;
        }
        let (mut stack, mut seen): (Vec<u32>, _) =
            (deps.memos.keys().copied().collect(), FxHashSet::default());
        deps.memos.clear();
        while let Some(id) = stack.pop() {
            if seen.insert(id)
                && let Some(m) = self.get(id)
            {
                for &(k, v) in &m.dep_keys {
                    deps.keys.entry(k).or_insert(v);
                }
                stack.extend(m.dep_memos.iter().map(|&(cid, _)| cid));
            }
        }
    }
}
