pub mod symbols;
pub mod val;

use std::hash::{BuildHasher, Hash};
use std::mem::size_of;

use rustc_hash::FxHashMap;

pub use symbols::{Sym, SymStr};
pub use val::{Loc, TRUE, Val, Vals};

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
