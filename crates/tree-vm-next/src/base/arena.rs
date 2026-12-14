#![allow(unsafe_code)]

use std::hash::{BuildHasher, Hash};
use std::mem::{MaybeUninit, size_of};
use std::ptr::null_mut;
use std::sync::atomic::{AtomicPtr, AtomicU32, Ordering::*};

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

pub const NONE: u32 = u32::MAX;
const MIN_SHIFT: u32 = 6;
const BASE: usize = 1 << MIN_SHIFT;
const SLABS: usize = 24;

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct Id(pub u32);
impl Id {
    pub const NONE: Self = Self(NONE);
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
    pub fn single() -> Self {
        Self {
            segs: 1,
            slot_bits: 32,
        }
    }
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
        (
            (id.0 as u64 >> self.slot_bits) as usize,
            (id.0 as u64 & ((1u64 << self.slot_bits) - 1)) as u32,
        )
    }
    #[inline]
    pub fn writer(self) -> usize {
        if self.segs == 1 {
            return 0;
        }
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
pub fn cap_bytes<T>(v: &Vec<T>) -> usize {
    v.capacity() * size_of::<T>()
}
#[inline]
pub fn map_bytes<K, V>(m: &FxHashMap<K, V>) -> usize {
    m.capacity() * (size_of::<K>() + size_of::<V>() + 1)
}
pub fn map_spill_bytes<K, A: smallvec::Array>(m: &FxHashMap<K, SmallVec<A>>) -> usize {
    map_bytes(m)
        + m.values()
            .filter(|v| v.spilled())
            .map(|v| v.capacity() * size_of::<A::Item>())
            .sum::<usize>()
}

#[inline]
fn slab_of(slot: u32) -> (usize, usize, usize) {
    let x = slot as usize + BASE;
    let slab = x.ilog2() as usize - MIN_SHIFT as usize;
    let cap = BASE << slab;
    (slab, x - cap, cap)
}

pub struct Segs<T> {
    slabs: Box<[AtomicPtr<T>]>,
    lens: Box<[AtomicU32]>,
    l: Layout,
}

// SAFETY: each segment has one writer; readers only access slots below release-published len.
unsafe impl<T: Send + Sync> Sync for Segs<T> {}
// SAFETY: Segs owns its T values like Vec<T>.
unsafe impl<T: Send> Send for Segs<T> {}

impl<T> Drop for Segs<T> {
    fn drop(&mut self) {
        for (i, cell) in self.slabs.iter_mut().enumerate() {
            let p = *cell.get_mut();
            if !p.is_null() {
                let raw = std::ptr::slice_from_raw_parts_mut(
                    p as *mut MaybeUninit<T>,
                    BASE << (i % SLABS),
                );
                // SAFETY: allocated by Box::<[T]>::new_uninit_slice(BASE << slab) in append.
                unsafe { drop(Box::from_raw(raw)) };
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
    pub(crate) fn append(&self, seg: usize, items: &[T]) -> u32 {
        let mut start = self.lens[seg].load(Relaxed);
        let (slab, off) = loop {
            let (slab, off, cap) = slab_of(start);
            if off + items.len() <= cap {
                break (slab, off);
            }
            start = ((BASE << (slab + 1)) - BASE) as u32;
        };
        assert!(
            ((start as u64) + (items.len() as u64)) >> self.l.slot_bits == 0,
            "arena id space exhausted"
        );
        if !items.is_empty() {
            let cell = &self.slabs[seg * SLABS + slab];
            let mut p = cell.load(Acquire);
            if p.is_null() {
                p = Box::into_raw(Box::<[T]>::new_uninit_slice(BASE << slab)) as *mut T;
                cell.store(p, Release);
            }
            // SAFETY: unique writer per seg, run fits in one slab, T has no drop glue.
            unsafe { std::ptr::copy_nonoverlapping(items.as_ptr(), p.add(off), items.len()) };
        }
        self.lens[seg].store(start + items.len() as u32, Release);
        start
    }
    #[inline]
    pub fn push(&self, item: T) -> Id {
        let seg = self.l.writer();
        self.l.id(seg, self.push_at(seg, item))
    }
    #[inline]
    pub(crate) fn push_at(&self, seg: usize, item: T) -> u32 {
        self.append(seg, std::slice::from_ref(&item))
    }
    #[inline]
    pub fn slice(&self, seg: usize, start: u32, n: usize) -> &[T] {
        if n == 0 {
            return &[];
        }
        let len = self.lens[seg].load(Acquire) as usize;
        assert!(start as usize + n <= len);
        let (slab, off, cap) = slab_of(start);
        assert!(off + n <= cap);
        let p = self.slabs[seg * SLABS + slab].load(Acquire);
        // SAFETY: append wrote [off, off + n) and published ptr + len with Release.
        unsafe { std::slice::from_raw_parts(p.add(off), n) }
    }
    #[inline]
    pub fn get(&self, id: Id) -> &T {
        let (seg, slot) = self.l.split(id);
        self.get_slot(seg, slot)
    }
    #[inline]
    pub fn get_slot(&self, seg: usize, slot: u32) -> &T {
        &self.slice(seg, slot, 1)[0]
    }
    #[inline]
    pub fn get_mut_slot(&mut self, seg: usize, slot: u32) -> &mut T {
        assert!(slot < *self.lens[seg].get_mut());
        let (slab, off, _) = slab_of(slot);
        let p = *self.slabs[seg * SLABS + slab].get_mut();
        // SAFETY: exclusive &mut self and slot < len guarantees initialized element.
        unsafe { &mut *p.add(off) }
    }
    pub fn seg_len(&self, seg: usize) -> u32 {
        self.lens[seg].load(Acquire)
    }
    pub fn len(&self) -> usize {
        self.lens.iter().map(|l| l.load(Acquire) as usize).sum()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn bytes(&self) -> usize {
        self.slabs.len() * size_of::<AtomicPtr<T>>()
            + self.lens.len() * size_of::<AtomicU32>()
            + self
                .slabs
                .iter()
                .enumerate()
                .filter(|(_, c)| !c.load(Relaxed).is_null())
                .map(|(i, _)| (BASE << (i % SLABS)) * size_of::<T>())
                .sum::<usize>()
    }
}

#[derive(Clone, Copy)]
pub struct StrSpan {
    start: u32,
    len: u32,
}

impl StrSpan {
    #[inline]
    pub fn len(self) -> u32 {
        self.len
    }

    #[inline]
    pub fn is_empty(self) -> bool {
        self.len == 0
    }
}

pub struct StrSegs(Segs<u8>);

impl StrSegs {
    pub fn new(layout: Layout) -> Self {
        Self(Segs::new(layout))
    }

    #[inline]
    pub(crate) fn append(&self, seg: usize, text: &str) -> StrSpan {
        StrSpan {
            start: self.0.append(seg, text.as_bytes()),
            len: text.len() as u32,
        }
    }

    #[inline]
    pub fn slice(&self, seg: usize, span: StrSpan) -> &str {
        // SAFETY: StrSegs only appends bytes from valid UTF-8 &str slices and StrSpan is opaque.
        unsafe { std::str::from_utf8_unchecked(self.0.slice(seg, span.start, span.len as usize)) }
    }

    #[inline]
    pub fn slice_bytes(&self, seg: usize, span: StrSpan) -> &[u8] {
        self.0.slice(seg, span.start, span.len as usize)
    }

    pub fn bytes(&self) -> usize {
        self.0.bytes()
    }
}

pub struct Pool<T: Copy + Send + Sync> {
    elems: Segs<T>,
    spans: Segs<(u32, u32)>,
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
        self.spans
            .l
            .id(seg, self.spans.push_at(seg, (start, run.len() as u32)))
    }
    #[inline]
    pub fn get(&self, id: Id) -> &[T] {
        if id == Id::NONE {
            return &[];
        }
        let (start, len) = *self.spans.get(id);
        self.elems
            .slice(self.elems.l.split(id).0, start, len as usize)
    }
    pub fn span_count(&self) -> u32 {
        debug_assert_eq!(self.spans.l.segs, 1);
        self.spans.seg_len(0)
    }
    #[inline]
    pub fn get_single(&self, slot: u32) -> &[T] {
        let (start, len) = *self.spans.get_slot(0, slot);
        self.elems.slice(0, start, len as usize)
    }
    #[inline]
    pub fn push_single(&self, run: &[T]) -> Id {
        let start = self.elems.append(0, run);
        self.spans
            .l
            .id(0, self.spans.push_at(0, (start, run.len() as u32)))
    }
    pub fn bytes(&self) -> usize {
        self.elems.bytes() + self.spans.bytes()
    }
}

pub struct Table<T> {
    vals: Segs<T>,
    next: Segs<u32>,
    heads: Vec<u32>,
    live: usize,
}

impl<T> Default for Table<T> {
    fn default() -> Self {
        let l = Layout::single();
        Self {
            vals: Segs::new(l),
            next: Segs::new(l),
            heads: Vec::new(),
            live: 0,
        }
    }
}

impl<T> Table<T> {
    #[inline]
    pub fn get(&self, id: u32) -> &T {
        self.vals.get_slot(0, id)
    }
    #[inline]
    pub fn get_mut(&mut self, id: u32) -> &mut T {
        self.vals.get_mut_slot(0, id)
    }
    pub fn push(
        &mut self,
        v: T,
        h: u64,
        key_hash: impl Fn(&T) -> u64,
        alive: impl Fn(&T) -> bool,
    ) -> u32 {
        if self.live >= self.heads.len() * 2 {
            let cap = (self.heads.len() * 2).max(64);
            self.heads.clear();
            self.heads.resize(cap, NONE);
            for i in 0..self.vals.len() as u32 {
                let v = self.vals.get_slot(0, i);
                if alive(v) {
                    let b = (key_hash(v) as usize) & (cap - 1);
                    *self.next.get_mut_slot(0, i) = self.heads[b];
                    self.heads[b] = i;
                }
            }
        }
        let b = (h as usize) & (self.heads.len() - 1);
        let id = self.vals.push_at(0, v);
        self.next.push_at(0, self.heads[b]);
        self.heads[b] = id;
        self.live += 1;
        id
    }
    pub fn remove(&mut self, id: u32, h: u64) {
        if self.heads.is_empty() {
            return;
        }
        let b = (h as usize) & (self.heads.len() - 1);
        let (mut prev, mut cur) = (NONE, self.heads[b]);
        while cur != NONE {
            let nxt = *self.next.get_slot(0, cur);
            if cur == id {
                if prev == NONE {
                    self.heads[b] = nxt;
                } else {
                    *self.next.get_mut_slot(0, prev) = nxt;
                }
                self.live -= 1;
                return;
            }
            (prev, cur) = (cur, nxt);
        }
    }
    pub fn find<'a>(
        &'a self,
        h: u64,
        same: impl Fn(&T) -> bool + 'a,
    ) -> impl Iterator<Item = u32> + 'a {
        let start = if self.heads.is_empty() {
            NONE
        } else {
            self.heads[(h as usize) & (self.heads.len() - 1)]
        };
        std::iter::successors((start != NONE).then_some(start), move |&id| {
            let n = *self.next.get_slot(0, id);
            (n != NONE).then_some(n)
        })
        .filter(move |&id| same(self.vals.get_slot(0, id)))
    }
    pub fn len(&self) -> usize {
        self.vals.seg_len(0) as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn bytes(&self) -> usize {
        self.vals.bytes() + self.next.bytes() + cap_bytes(&self.heads)
    }
}
