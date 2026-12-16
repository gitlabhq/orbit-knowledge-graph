pub mod cache;
pub mod symbols;
pub mod val;

pub use cache::{Cache, CacheSnapshot};

use std::hash::{BuildHasher, Hash};
use std::mem::size_of;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

pub const NONE: u32 = u32::MAX;

#[inline]
pub fn hash<T: Hash + ?Sized>(value: &T) -> u64 {
    rustc_hash::FxBuildHasher.hash_one(value)
}

#[inline]
pub fn cap_bytes<T>(vec: &Vec<T>) -> usize {
    vec.capacity() * size_of::<T>()
}

#[inline]
pub fn map_bytes<K, V>(map: &FxHashMap<K, V>) -> usize {
    map.capacity() * (size_of::<K>() + size_of::<V>() + 1)
}

pub fn map_spill_bytes<K, A: smallvec::Array>(map: &FxHashMap<K, SmallVec<A>>) -> usize {
    map_bytes(map)
        + map
            .values()
            .filter(|vals| vals.spilled())
            .map(|vals| vals.capacity() * size_of::<A::Item>())
            .sum::<usize>()
}
