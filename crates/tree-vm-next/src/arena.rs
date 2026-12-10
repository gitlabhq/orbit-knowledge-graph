#![allow(unsafe_code)]

use std::hash::{BuildHasher, Hash};
use std::mem::{MaybeUninit, size_of};
use std::ptr::null_mut;
use std::sync::atomic::{AtomicPtr, AtomicU32, Ordering::*};

pub const NONE: u32 = u32::MAX;
const MIN_SHIFT: u32 = 6;
const BASE: usize = 1 << MIN_SHIFT;
const SLABS: usize = 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Id(pub u32);

impl Id {
    pub const NONE: Self = Self(NONE);
    #[inline]
    pub fn is_none(self) -> bool {
        self.0 == NONE
    }
}

#[derive(Clone, Copy)]
pub struct Layout {
    pub segs: usize,
    slot_bits: u32,
}

impl Default for Layout {
    fn default() -> Self {
        Self::new(rayon::current_num_threads().max(1))
    }
}

impl Layout {
    pub fn new(threads: usize) -> Self {
        let segs = threads + 1;
        Self {
            segs,
            slot_bits: 32 - segs.next_power_of_two().trailing_zeros(),
        }
    }
    #[inline]
    pub fn id(self, seg: usize, slot: u32) -> Id {
        let raw = ((seg as u64) << self.slot_bits) | slot as u64;
        assert!(raw < NONE as u64, "arena id space exhausted");
        Id(raw as u32)
    }
    #[inline]
    pub fn split(self, id: Id) -> (usize, u32) {
        let mask = (1u64 << self.slot_bits) - 1;
        (
            (id.0 as u64 >> self.slot_bits) as usize,
            (id.0 as u64 & mask) as u32,
        )
    }
    #[inline]
    pub fn writer(self) -> usize {
        let w = rayon::current_thread_index().map_or(0, |i| i + 1);
        assert!(w < self.segs, "writer thread past store layout");
        w
    }
}

#[inline]
pub fn hash<T: Hash + ?Sized>(t: &T) -> u64 {
    rustc_hash::FxBuildHasher.hash_one(t)
}

#[inline]
fn slab_of(slot: u32) -> (usize, usize, usize) {
    let x = slot as usize + BASE;
    let slab = x.ilog2() as usize - MIN_SHIFT as usize;
    let cap = BASE << slab;
    (slab, x - cap, cap)
}

#[inline]
fn place(mut start: u32, n: usize) -> u32 {
    loop {
        let (slab, off, cap) = slab_of(start);
        if off + n <= cap {
            return start;
        }
        start = ((BASE << (slab + 1)) - BASE) as u32;
    }
}

pub struct Segs<T> {
    slabs: Box<[AtomicPtr<T>]>,
    lens: Box<[AtomicU32]>,
    l: Layout,
}

// SAFETY: each segment has one writer (its rayon worker); readers only access slots below the release-published len.
unsafe impl<T: Send + Sync> Sync for Segs<T> {}
// SAFETY: Segs owns its T values like Vec<T>.
unsafe impl<T: Send> Send for Segs<T> {}

impl<T> Drop for Segs<T> {
    fn drop(&mut self) {
        for seg in 0..self.l.segs {
            for k in 0..SLABS {
                let p = *self.slabs[seg * SLABS + k].get_mut();
                if !p.is_null() {
                    let raw =
                        std::ptr::slice_from_raw_parts_mut(p as *mut MaybeUninit<T>, BASE << k);
                    // SAFETY: allocated by Box::<[T]>::new_uninit_slice(BASE << k) in ensure_slab.
                    unsafe { drop(Box::from_raw(raw)) };
                }
            }
        }
    }
}

impl<T> Segs<T> {
    pub fn new(l: Layout) -> Self {
        const { assert!(!std::mem::needs_drop::<T>()) };
        Self {
            slabs: (0..l.segs * SLABS)
                .map(|_| AtomicPtr::new(null_mut()))
                .collect(),
            lens: (0..l.segs).map(|_| AtomicU32::new(0)).collect(),
            l,
        }
    }

    fn ensure_slab(&self, seg: usize, slab: usize) -> *mut T {
        let cell = &self.slabs[seg * SLABS + slab];
        let p = cell.load(Acquire);
        if !p.is_null() {
            return p;
        }
        let raw = Box::into_raw(Box::<[T]>::new_uninit_slice(BASE << slab)) as *mut T;
        cell.store(raw, Release);
        raw
    }

    pub fn append(&self, seg: usize, items: &[T]) -> u32 {
        let start = place(self.lens[seg].load(Relaxed), items.len());
        assert!(
            ((start as u64) + (items.len() as u64)) >> self.l.slot_bits == 0,
            "arena id space exhausted"
        );
        if !items.is_empty() {
            let (slab, off, _) = slab_of(start);
            let dst = self.ensure_slab(seg, slab).wrapping_add(off);
            // SAFETY: unique writer per seg, run fits in one slab, T has no drop glue.
            unsafe { std::ptr::copy_nonoverlapping(items.as_ptr(), dst, items.len()) };
        }
        self.lens[seg].store(start + items.len() as u32, Release);
        start
    }

    #[inline]
    pub fn push(&self, item: T) -> Id {
        let seg = self.l.writer();
        let slot = self.append(seg, std::slice::from_ref(&item));
        self.l.id(seg, slot)
    }

    #[inline]
    pub fn slice(&self, seg: usize, start: u32, n: usize) -> &[T] {
        if n == 0 {
            return &[];
        }
        debug_assert!(start as usize + n <= self.lens[seg].load(Acquire) as usize);
        let (slab, off, cap) = slab_of(start);
        debug_assert!(off + n <= cap);
        let p = self.slabs[seg * SLABS + slab].load(Acquire);
        // SAFETY: append wrote [off, off + n) and published ptr + len with Release.
        unsafe { std::slice::from_raw_parts(p.add(off), n) }
    }

    #[inline]
    pub fn get(&self, id: Id) -> &T {
        let (seg, slot) = self.l.split(id);
        &self.slice(seg, slot, 1)[0]
    }

    pub fn len(&self) -> usize {
        (0..self.l.segs)
            .map(|s| self.lens[s].load(Acquire) as usize)
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        let mut total =
            self.slabs.len() * size_of::<AtomicPtr<T>>() + self.lens.len() * size_of::<AtomicU32>();
        for seg in 0..self.l.segs {
            for k in 0..SLABS {
                if !self.slabs[seg * SLABS + k].load(Relaxed).is_null() {
                    total += (BASE << k) * size_of::<T>();
                }
            }
        }
        total
    }
}

#[derive(Clone, Copy)]
struct Span(u32, u32);

pub struct Pool<T: Copy + Send + Sync> {
    elems: Segs<T>,
    spans: Segs<Span>,
}

impl<T: Copy + Send + Sync> Pool<T> {
    pub fn new(l: Layout) -> Self {
        Self {
            elems: Segs::new(l),
            spans: Segs::new(l),
        }
    }
    #[inline]
    pub fn push(&self, run: &[T]) -> Id {
        if run.is_empty() {
            return Id::NONE;
        }
        let seg = self.elems.l.writer();
        let start = self.elems.append(seg, run);
        self.spans.push(Span(start, run.len() as u32))
    }
    #[inline]
    pub fn get(&self, id: Id) -> &[T] {
        if id.is_none() {
            return &[];
        }
        let Span(start, len) = *self.spans.get(id);
        self.elems
            .slice(self.elems.l.split(id).0, start, len as usize)
    }
    pub fn bytes(&self) -> usize {
        self.elems.bytes() + self.spans.bytes()
    }
}
