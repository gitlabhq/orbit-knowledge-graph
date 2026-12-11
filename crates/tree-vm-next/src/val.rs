use std::cell::RefCell;
use std::hash::{Hash, Hasher};
use std::sync::{OnceLock, RwLock};

use rustc_hash::{FxHashMap, FxHashSet, FxHasher};
use smallvec::SmallVec;

use crate::arena::{Layout, Segs, hash, map_bytes};

const SHARDS: usize = 64;
pub const NAMED: u32 = 1;
pub const LABELLED: u32 = 2;
pub const TRUE: Val = Val::Sym(3);

struct InternShard {
    buf: Segs<u8>,
    vec: Segs<&'static str>,
    map: RwLock<FxHashMap<&'static str, u32>>,
}

fn shards() -> &'static [InternShard; SHARDS] {
    static S: OnceLock<[InternShard; SHARDS]> = OnceLock::new();
    S.get_or_init(|| {
        std::array::from_fn(|_| InternShard {
            buf: Segs::new(Layout::single()),
            vec: Segs::new(Layout::single()),
            map: RwLock::default(),
        })
    })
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
    thread_local! {
        static TL: RefCell<FxHashMap<&'static str, u32>> = RefCell::default();
    }
    if let Some(id) = TL.with(|c| c.borrow().get(s).copied()) {
        return id;
    }
    let si = (hash(s) as usize) & (SHARDS - 1);
    let shard = &shards()[si];
    let (text, id) = if let Some((&t, &id)) = shard.map.read().expect("intern").get_key_value(s) {
        (t, id)
    } else {
        let mut g = shard.map.write().expect("intern");
        if let Some((&t, &id)) = g.get_key_value(s) {
            (t, id)
        } else {
            let start = shard.buf.append(0, s.as_bytes());
            let text = std::str::from_utf8(shard.buf.slice(0, start, s.len())).expect("utf8");
            let id = ((shard.vec.push_at(0, text) + 1) << 6) | (si as u32);
            g.insert(text, id);
            (text, id)
        }
    };
    TL.with(|c| {
        let mut m = c.borrow_mut();
        if m.len() >= 65_536 {
            m.clear();
        }
        m.insert(text, id);
    });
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
        .map(|s| s.buf.bytes() + s.vec.bytes() + map_bytes(&s.map.read().expect("intern")))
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
    pub fn map_loc(self, f: impl FnOnce(Loc) -> Loc) -> Self {
        match self {
            Val::Node(l) => Val::Node(f(l)),
            Val::Type(l) => Val::Type(f(l)),
            other => other,
        }
    }
    #[inline]
    pub fn sym(s: &str) -> Val {
        Val::Sym(intern(s))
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
        for &x in raw {
            let k = key(&x);
            if !out.iter().any(|y| key(y) == k) {
                out.push(x);
            }
        }
        return out;
    }
    let mut seen = FxHashSet::with_capacity_and_hasher(raw.len(), Default::default());
    raw.iter()
        .copied()
        .filter(|x| seen.insert(key(x)))
        .collect()
}

pub fn dedup(v: Vals) -> Vals {
    if v.len() <= 1 {
        v
    } else {
        dedup_by(&v, |&x| x)
    }
}

#[inline]
pub fn live(mut v: Vals) -> Vals {
    if v.contains(&Val::Stop) {
        v.retain(|x| *x != Val::Stop);
    }
    v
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
    let (mut h1, mut h2) = (FxHasher::default(), FxHasher::default());
    vals.hash(&mut h1);
    0x9E37_79B9_7F4A_7C15u64.hash(&mut h2);
    vals.hash(&mut h2);
    ((h1.finish() as u128) << 64) | (h2.finish() as u128)
}
