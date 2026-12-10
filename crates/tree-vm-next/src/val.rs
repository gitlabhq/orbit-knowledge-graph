use std::collections::hash_map::DefaultHasher;
use std::hash::{BuildHasher, Hash, Hasher};
use std::mem::size_of;
use std::sync::{OnceLock, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet, FxHasher};
use smallvec::SmallVec;

use crate::arena::{Layout, Segs};

const SHARDS: usize = 64;
pub const NAMED: u32 = 1;
pub const LABELLED: u32 = 2;
pub const TRUE: Val = Val::Sym(3);

struct InternShard {
    buf: Segs<u8>,
    vec: Segs<&'static str>,
    map: RwLock<FxHashMap<&'static str, u32>>,
}

impl InternShard {
    fn new() -> Self {
        let l = Layout::single();
        Self {
            buf: Segs::new(l),
            vec: Segs::new(l),
            map: RwLock::default(),
        }
    }
}

fn shards() -> &'static [InternShard; SHARDS] {
    static S: OnceLock<[InternShard; SHARDS]> = OnceLock::new();
    S.get_or_init(|| std::array::from_fn(|_| InternShard::new()))
}

#[inline]
pub fn intern(s: &str) -> u32 {
    match s {
        "" => return 0,
        "named" => return NAMED,
        "labelled" => return LABELLED,
        "true" => return 3,
        _ => {}
    }
    let si = (FxBuildHasher.hash_one(s) as usize) & (SHARDS - 1);
    let shard = &shards()[si];
    if let Some(&id) = shard.map.read().expect("intern").get(s) {
        return id;
    }
    let mut g = shard.map.write().expect("intern");
    if let Some(&id) = g.get(s) {
        return id;
    }
    let start = shard.buf.append(0, s.as_bytes());
    let text = std::str::from_utf8(shard.buf.slice(0, start, s.len())).expect("utf8");
    let slot = shard.vec.push_at(0, text);
    let id = ((slot + 1) << 6) | (si as u32);
    g.insert(text, id);
    id
}

#[inline]
pub fn resolve(s: u32) -> &'static str {
    match s {
        0 => "",
        NAMED => "named",
        LABELLED => "labelled",
        3 => "true",
        id => shards()[(id as usize) & (SHARDS - 1)]
            .vec
            .get_slot(0, (id >> 6) - 1),
    }
}

pub fn symbol_bytes() -> usize {
    shards()
        .iter()
        .map(|s| {
            let m = s.map.read().expect("intern");
            s.buf.bytes()
                + s.vec.bytes()
                + m.capacity() * (size_of::<&str>() + size_of::<u32>() + 1)
        })
        .sum()
}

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
        Self { tree, node }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Val {
    Node(Loc),
    Type(Loc),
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
            Val::Node(l) | Val::Type(l) => Some(l),
            _ => None,
        }
    }
    #[inline]
    pub fn sym(s: &str) -> Val {
        Val::Sym(intern(s))
    }
}

pub fn dedup_by<A, K>(raw: &[A::Item], key: impl Fn(&A::Item) -> K) -> SmallVec<A>
where
    A: smallvec::Array,
    A::Item: Copy,
    K: Eq + Hash,
{
    let mut out = SmallVec::new();
    if raw.len() <= 16 {
        for &x in raw {
            let k = key(&x);
            if !out.iter().any(|y| key(y) == k) {
                out.push(x);
            }
        }
        return out;
    }
    let mut seen = FxHashSet::with_capacity_and_hasher(raw.len(), Default::default());
    for &x in raw {
        if seen.insert(key(&x)) {
            out.push(x);
        }
    }
    out
}

pub fn dedup(v: Vals) -> Vals {
    if v.len() <= 1 {
        return v;
    }
    dedup_by(&v, |&x| x)
}

pub fn live(v: &Vals) -> Vals {
    v.iter().copied().filter(|x| *x != Val::Stop).collect()
}

pub fn preorder<T: Copy>(start: T, mut next: impl FnMut(T, &mut Vec<T>)) -> Vec<T> {
    let (mut out, mut stack) = (Vec::new(), vec![start]);
    while let Some(n) = stack.pop() {
        out.push(n);
        let at = stack.len();
        next(n, &mut stack);
        stack[at..].reverse();
    }
    out
}

pub fn hash_vals_128(vals: &[Val]) -> u128 {
    let (mut h1, mut h2) = (FxHasher::default(), DefaultHasher::new());
    vals.hash(&mut h1);
    vals.hash(&mut h2);
    ((h1.finish() as u128) << 64) | (h2.finish() as u128)
}
