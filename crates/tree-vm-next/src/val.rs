use std::collections::hash_map::DefaultHasher;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{OnceLock, RwLock};

use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet, FxHasher};
use smallvec::SmallVec;

const SHARDS: usize = 64;
pub const NAMED: u32 = 1;
pub const LABELLED: u32 = 2;
pub const TRUE: Val = Val::Sym(3);

#[derive(Default)]
struct Shard {
    map: FxHashMap<&'static str, u32>,
    vec: Vec<&'static str>,
}

fn shards() -> &'static [RwLock<Shard>; SHARDS] {
    static S: OnceLock<[RwLock<Shard>; SHARDS]> = OnceLock::new();
    S.get_or_init(|| std::array::from_fn(|_| RwLock::new(Shard::default())))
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
    let lock = &shards()[si];
    if let Some(&id) = lock.read().expect("intern").map.get(s) {
        return id;
    }
    let mut g = lock.write().expect("intern");
    if let Some(&id) = g.map.get(s) {
        return id;
    }
    let leaked: &'static str = Box::leak(s.to_owned().into_boxed_str());
    let id = (((g.vec.len() as u32) + 1) << 6) | (si as u32);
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
            shards()[(id as usize) & (SHARDS - 1)]
                .read()
                .expect("resolve")
                .vec[((id >> 6) - 1) as usize]
        }
    }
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
    let mut seen = FxHashSet::with_capacity_and_hasher(v.len(), Default::default());
    v.into_iter().filter(|&x| seen.insert(x)).collect()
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
