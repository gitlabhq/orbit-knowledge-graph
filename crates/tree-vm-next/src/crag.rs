use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::{Pool, Span, cap_bytes, map_bytes};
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
    pub fn record_key(&mut self, k: DepKey, ver: u32) {
        self.keys.entry(k).or_insert(ver);
    }
    pub fn record_memo(&mut self, id: u32, serial: u32) {
        self.memos.insert(id, serial);
    }
    pub fn merge_from(&mut self, mut other: Deps) {
        for (k, v) in other.keys.drain() {
            self.keys.entry(k).or_insert(v);
        }
        self.memos.extend(other.memos.drain());
    }
}

#[derive(Clone, Copy)]
pub struct Memo {
    pub serial: u32,
    pub val: Span,
    pub edges: Span,
    pub out: Span,
    pub dep_keys: Span,
    pub dep_memos: Span,
    pub verified_at: u32,
}

#[derive(Clone, Default)]
pub struct Crag {
    rows: Vec<Memo>,
    index: FxHashMap<MemoKey, u32>,
    pub vals: Pool<Val>,
    pub edges: Pool<Edge>,
    pub out: Pool<u8>,
    pub dep_keys: Pool<(DepKey, u32)>,
    pub dep_memos: Pool<(u32, u32)>,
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
    pub fn get(&self, id: u32) -> Option<Memo> {
        self.rows.get(id as usize).copied()
    }
    pub fn clear(&mut self) {
        self.rows.clear();
        self.index.clear();
        self.vals.clear();
        self.edges.clear();
        self.out.clear();
        self.dep_keys.clear();
        self.dep_memos.clear();
    }
    pub fn mark_verified(&mut self, id: u32, serial: u32, rev: u32) {
        if let Some(m) = self.rows.get_mut(id as usize)
            && m.serial == serial
        {
            m.verified_at = rev;
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub fn upsert(
        &mut self,
        key: MemoKey,
        val: &Vals,
        wrote: &[Edge],
        wrote_attrs: &Pool<Val>,
        out: &[u8],
        deps: &mut Deps,
        rev: u32,
    ) -> u32 {
        let edges = if wrote.is_empty() {
            Span::EMPTY
        } else {
            let copied: SmallVec<[Edge; 4]> = wrote
                .iter()
                .map(|&e| Edge {
                    attrs: self.vals.push(wrote_attrs.get(e.attrs)),
                    ..e
                })
                .collect();
            self.edges.push(&copied)
        };
        self.next_serial = self.next_serial.wrapping_add(1);
        let m = Memo {
            serial: self.next_serial,
            val: self.vals.push(val),
            edges,
            out: self.out.push(out),
            dep_keys: self.dep_keys.push_iter(deps.keys.drain()),
            dep_memos: self.dep_memos.push_iter(deps.memos.drain()),
            verified_at: rev,
        };
        if let Some(&id) = self.index.get(&key) {
            self.rows[id as usize] = m;
            return id;
        }
        let id = self.rows.len() as u32;
        self.index.insert(key, id);
        self.rows.push(m);
        id
    }
    pub fn flatten_deps(&self, deps: &mut Deps) {
        let (mut stack, mut seen): (Vec<u32>, _) = (
            deps.memos.drain().map(|(id, _)| id).collect(),
            FxHashSet::default(),
        );
        while let Some(id) = stack.pop() {
            if seen.insert(id)
                && let Some(m) = self.get(id)
            {
                for &(k, v) in self.dep_keys.get(m.dep_keys) {
                    deps.keys.entry(k).or_insert(v);
                }
                stack.extend(self.dep_memos.get(m.dep_memos).iter().map(|&(cid, _)| cid));
            }
        }
    }
    pub fn bytes(&self) -> (usize, usize, usize) {
        (
            cap_bytes(&self.rows) + map_bytes(&self.index),
            self.vals.bytes() + self.dep_keys.bytes() + self.dep_memos.bytes(),
            self.edges.bytes() + self.out.bytes(),
        )
    }
}
