use std::hash::BuildHasher;
use std::sync::{OnceLock, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap};
use smallvec::SmallVec;

const SHARDS: usize = 64;
const SHARD_MASK: usize = SHARDS - 1;
const SHARD_BITS: u32 = 6;

#[derive(Default)]
struct Shard {
    map: FxHashMap<&'static str, u32>,
    vec: Vec<&'static str>,
}

struct Interner {
    shards: [RwLock<Shard>; SHARDS],
}

fn interner() -> &'static Interner {
    static I: OnceLock<Interner> = OnceLock::new();
    I.get_or_init(|| Interner {
        shards: std::array::from_fn(|_| RwLock::new(Shard::default())),
    })
}

pub const NAMED: u32 = 1;
pub const LABELLED: u32 = 2;
pub const TRUE: Val = Val::Sym(3);

#[inline]
pub fn intern(s: &str) -> u32 {
    match s {
        "" => return 0,
        "named" => return NAMED,
        "labelled" => return LABELLED,
        "true" => return 3,
        _ => {}
    }
    let si = (FxBuildHasher.hash_one(s) as usize) & SHARD_MASK;
    let lock = &interner().shards[si];
    if let Some(&id) = lock.read().expect("intern").map.get(s) {
        return id;
    }
    let mut g = lock.write().expect("intern");
    if let Some(&id) = g.map.get(s) {
        return id;
    }
    let leaked: &'static str = Box::leak(s.to_owned().into_boxed_str());
    let local = g.vec.len() as u32;
    let id = ((local + 1) << SHARD_BITS) | (si as u32);
    g.vec.push(leaked);
    g.map.insert(leaked, id);
    id
}

#[inline]
pub fn resolve(s: u32) -> &'static str {
    match s {
        0 => "",
        NAMED => "named",
        LABELLED => "labelled",
        3 => "true",
        id => {
            let si = (id as usize) & SHARD_MASK;
            let local = ((id >> SHARD_BITS) - 1) as usize;
            interner().shards[si].read().expect("resolve").vec[local]
        }
    }
}

/// 1-bit bloom mask per node kind; bitwise-OR is an exact superset filter.
#[inline]
pub fn kind_bit(k: u32) -> u64 {
    1u64 << (k.wrapping_mul(0x9E37_79B9) >> 26)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct Loc {
    pub tree: u32,
    pub node: u32,
}

impl Loc {
    #[inline]
    pub fn new(tree: u32, node: u32) -> Self {
        Loc { tree, node }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Val {
    Node(Loc),
    Type(Loc),
    Sym(u32),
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
            Val::Node(l) | Val::Type(l) => Some(l),
            _ => None,
        }
    }
    #[inline]
    pub fn sym(s: &str) -> Val {
        Val::Sym(intern(s))
    }
}

pub fn dedup(v: Vals) -> Vals {
    if v.len() <= 1 {
        return v;
    }
    if v.len() <= 16 {
        let mut out = Vals::new();
        for x in v {
            if !out.contains(&x) {
                out.push(x);
            }
        }
        return out;
    }
    let mut seen = rustc_hash::FxHashSet::with_capacity_and_hasher(v.len(), Default::default());
    let mut out = Vals::with_capacity(v.len());
    for x in v {
        if seen.insert(x) {
            out.push(x);
        }
    }
    out
}

pub fn live(v: &Vals) -> Vals {
    v.iter().copied().filter(|x| *x != Val::Stop).collect()
}

pub fn preorder<T: Copy>(start: T, mut next: impl FnMut(T, &mut Vec<T>)) -> Vec<T> {
    let mut out = Vec::new();
    let mut stack = vec![start];
    while let Some(n) = stack.pop() {
        out.push(n);
        let at = stack.len();
        next(n, &mut stack);
        stack[at..].reverse();
    }
    out
}

pub fn hash_vals_128(vals: &[Val]) -> u128 {
    use std::hash::{Hash, Hasher};
    let mut h1 = rustc_hash::FxHasher::default();
    let mut h2 = std::collections::hash_map::DefaultHasher::new();
    vals.hash(&mut h1);
    vals.hash(&mut h2);
    ((h1.finish() as u128) << 64) | (h2.finish() as u128)
}
