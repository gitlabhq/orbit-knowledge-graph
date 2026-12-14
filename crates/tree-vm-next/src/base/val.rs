use std::hash::{Hash, Hasher};

use rustc_hash::{FxHashSet, FxHasher};
use smallvec::SmallVec;

pub use crate::base::symbols::{EMPTY, LABELLED, MOUNT_ROOT, NAMED, ROOT, SymbolTable};

pub const TRUE: Val = Val::Sym(crate::base::symbols::TRUE);

#[inline]
pub fn kind_bit(kind: u32) -> u64 {
    1u64 << (kind.wrapping_mul(0x9E37_79B9) >> 26)
}

#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Default,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct Loc {
    pub tree: u32,
    pub node: u32,
}

impl Loc {
    #[inline]
    pub fn new(tree: u32, node: u32) -> Self {
        Self { tree, node }
    }
}

#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum Val {
    Node(Loc),
    Marked(Loc),
    Sym(u32),
    Tmp(u32),
    Int(i64),
    Stop,
}

pub type Vals = SmallVec<[Val; 2]>;

impl Val {
    #[inline]
    pub fn one(self) -> Vals {
        smallvec::smallvec![self]
    }

    #[inline]
    pub fn loc(self) -> Option<Loc> {
        match self {
            Val::Node(loc) | Val::Marked(loc) => Some(loc),
            _ => None,
        }
    }

    #[inline]
    pub fn map_loc(self, map: impl FnOnce(Loc) -> Loc) -> Self {
        match self {
            Val::Node(loc) => Val::Node(map(loc)),
            Val::Marked(loc) => Val::Marked(map(loc)),
            other => other,
        }
    }

    #[inline]
    pub fn sym(symbols: &SymbolTable, text: &str) -> Val {
        Val::Sym(symbols.intern(text))
    }
}

pub fn dedup_by<A: smallvec::Array, K: Eq + Hash>(
    raw: &[A::Item],
    key: impl Fn(&A::Item) -> K,
) -> SmallVec<A>
where
    A::Item: Copy,
{
    if raw.len() <= 16 {
        let mut out = SmallVec::new();
        for &item in raw {
            let item_key = key(&item);
            if !out.iter().any(|existing| key(existing) == item_key) {
                out.push(item);
            }
        }
        return out;
    }
    let mut seen = FxHashSet::with_capacity_and_hasher(raw.len(), Default::default());
    raw.iter()
        .copied()
        .filter(|item| seen.insert(key(item)))
        .collect()
}

pub fn dedup(vals: Vals) -> Vals {
    if vals.len() <= 1 {
        vals
    } else {
        dedup_by(&vals, |&item| item)
    }
}

#[inline]
pub fn live(mut vals: Vals) -> Vals {
    if vals.contains(&Val::Stop) {
        vals.retain(|item| *item != Val::Stop);
    }
    vals
}

pub fn preorder<T: Copy>(start: T, mut next: impl FnMut(T, &mut Vec<T>)) -> Vec<T> {
    let mut out = Vec::new();
    let mut stack = vec![start];
    while let Some(node) = stack.pop() {
        out.push(node);
        let mark = stack.len();
        next(node, &mut stack);
        stack[mark..].reverse();
    }
    out
}

pub fn hash_vals_128(vals: &[Val]) -> u128 {
    let mut first = FxHasher::default();
    let mut second = FxHasher::default();
    vals.hash(&mut first);
    0x9E37_79B9_7F4A_7C15u64.hash(&mut second);
    vals.hash(&mut second);
    ((first.finish() as u128) << 64) | (second.finish() as u128)
}
