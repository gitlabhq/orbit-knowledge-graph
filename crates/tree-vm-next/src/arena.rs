#![allow(unsafe_code)]

use std::hash::{BuildHasher, Hash};
use std::marker::PhantomData;
use std::mem::{MaybeUninit, size_of};
use std::ptr::null_mut;
use std::sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, Ordering::*, fence};

use smallvec::SmallVec;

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
        let slabs = (0..l.segs * SLABS)
            .map(|_| AtomicPtr::new(null_mut()))
            .collect();
        let lens = (0..l.segs).map(|_| AtomicU32::new(0)).collect();
        Self { slabs, lens, l }
    }

    #[inline]
    pub fn len(&self, seg: usize) -> u32 {
        self.lens[seg].load(Acquire)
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
    pub fn slice(&self, seg: usize, start: u32, n: usize) -> &[T] {
        if n == 0 {
            return &[];
        }
        debug_assert!(start as usize + n <= self.len(seg) as usize);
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

    #[inline]
    pub fn get_mut(&mut self, id: Id) -> &mut T {
        let (seg, slot) = self.l.split(id);
        debug_assert!(slot < *self.lens[seg].get_mut());
        let (slab, off, _) = slab_of(slot);
        let p = *self.slabs[seg * SLABS + slab].get_mut();
        // SAFETY: slot < len is initialized and &mut self is exclusive.
        unsafe { &mut *p.add(off) }
    }

    pub fn clear(&mut self) {
        for seg in 0..self.l.segs {
            *self.lens[seg].get_mut() = 0;
        }
    }

    pub fn count(&self) -> usize {
        (0..self.l.segs).map(|s| self.len(s) as usize).sum()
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

pub struct Slot<T, L> {
    pub val: T,
    pub dead: bool,
    pub link: L,
}

type Slots<T, L> = Segs<Slot<T, L>>;

pub trait Index<T>: Send + Sync + Sized {
    type Link: Send + Sync;
    fn new(l: Layout) -> Self;
    fn link(t: &T) -> Self::Link;
    fn insert(&self, _: Id, _: &Slots<T, Self::Link>) {}
    fn remove(&mut self, _: Id, _: &Slots<T, Self::Link>) {}
    fn clear(&mut self) {}
    fn bytes(&self) -> usize {
        0
    }
}

impl<T> Index<T> for () {
    type Link = ();
    fn new(_: Layout) {}
    fn link(_: &T) {}
}

pub struct Link {
    hash: u64,
    next: AtomicU32,
}

pub struct HashIndex<T> {
    heads: Segs<AtomicU32>,
    count: Box<[AtomicU32]>,
    seq: Box<[AtomicU32]>,
    active: AtomicU64,
    l: Layout,
    _t: PhantomData<fn(&T)>,
}

#[inline]
fn bucket(n: u32, hash: u64) -> u32 {
    let m = n.next_power_of_two();
    let b = (hash >> 32) as u32 & (m - 1);
    if b >= n { b - m / 2 } else { b }
}

impl<T> HashIndex<T> {
    #[inline]
    fn head(&self, seg: usize, n: u32, hash: u64) -> &AtomicU32 {
        &self.heads.slice(seg, bucket(n, hash), 1)[0]
    }

    fn split(&self, seg: usize, links: &Slots<T, Link>) {
        let n = self.heads.len(seg);
        let from = n - (n + 1).next_power_of_two() / 2;
        let s = self.seq[seg].load(Relaxed);
        self.seq[seg].store(s + 1, Relaxed);
        fence(Release);
        self.heads.append(seg, &[AtomicU32::new(NONE)]);
        let mut stay = &self.heads.slice(seg, from, 1)[0];
        let mut moved = &self.heads.slice(seg, n, 1)[0];
        let mut at = stay.load(Relaxed);
        while at != NONE {
            let link = &links.get(self.l.id(seg, at)).link;
            let next = link.next.load(Relaxed);
            let to = if bucket(n + 1, link.hash) == n {
                &mut moved
            } else {
                &mut stay
            };
            to.store(at, Relaxed);
            *to = &link.next;
            at = next;
        }
        stay.store(NONE, Relaxed);
        moved.store(NONE, Relaxed);
        self.seq[seg].store(s + 2, Release);
    }

    fn walk(&self, hash: u64, links: &Slots<T, Link>) -> SmallVec<[Id; 8]> {
        let mut out = SmallVec::new();
        'all: loop {
            out.clear();
            let mut mask = self.active.load(Acquire);
            while mask != 0 {
                let seg = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let s = self.seq[seg].load(Acquire);
                let n = self.heads.len(seg);
                let cap = self.count[seg].load(Relaxed) as usize + 1;
                let mut at = if n == 0 || s & 1 == 1 {
                    NONE
                } else {
                    self.head(seg, n, hash).load(Acquire)
                };
                let mut steps = 0;
                while at != NONE && steps <= cap {
                    let id = self.l.id(seg, at);
                    let link = &links.get(id).link;
                    if link.hash == hash {
                        out.push(id);
                    }
                    (at, steps) = (link.next.load(Acquire), steps + 1);
                }
                fence(Acquire);
                if s & 1 == 1 || self.seq[seg].load(Relaxed) != s {
                    std::hint::spin_loop();
                    continue 'all;
                }
            }
            return out;
        }
    }
}

impl<T: Hash> Index<T> for HashIndex<T> {
    type Link = Link;
    fn new(l: Layout) -> Self {
        Self {
            heads: Segs::new(l),
            count: (0..l.segs).map(|_| AtomicU32::new(0)).collect(),
            seq: (0..l.segs).map(|_| AtomicU32::new(0)).collect(),
            active: AtomicU64::new(0),
            l,
            _t: PhantomData,
        }
    }
    fn link(t: &T) -> Link {
        Link {
            hash: hash(t),
            next: AtomicU32::new(NONE),
        }
    }
    fn insert(&self, id: Id, links: &Slots<T, Link>) {
        let (seg, slot) = self.l.split(id);
        let link = &links.get(id).link;
        if self.heads.len(seg) == 0 {
            self.heads.append(seg, &[AtomicU32::new(NONE)]);
            self.active.fetch_or(1u64 << seg, Release);
        }
        let n = self.heads.len(seg);
        let head = self.head(seg, n, link.hash);
        link.next.store(head.load(Relaxed), Relaxed);
        head.store(slot, Release);
        let c = self.count[seg].load(Relaxed) + 1;
        self.count[seg].store(c, Relaxed);
        if c > 2 * n {
            self.split(seg, links);
        }
    }
    fn remove(&mut self, id: Id, links: &Slots<T, Link>) {
        let (seg, slot) = self.l.split(id);
        let link = &links.get(id).link;
        let mut at = self.head(seg, self.heads.len(seg), link.hash);
        loop {
            match at.load(Relaxed) {
                NONE => return,
                s if s == slot => break at.store(link.next.load(Relaxed), Relaxed),
                s => at = &links.get(self.l.id(seg, s)).link.next,
            }
        }
        *self.count[seg].get_mut() -= 1;
    }
    fn clear(&mut self) {
        self.heads.clear();
        *self.active.get_mut() = 0;
        for seg in 0..self.l.segs {
            *self.count[seg].get_mut() = 0;
        }
    }
    fn bytes(&self) -> usize {
        self.heads.bytes()
    }
}

pub struct Arena<T: Copy + Send + Sync, I: Index<T> = ()> {
    items: Slots<T, I::Link>,
    index: I,
}

impl<T: Copy + Send + Sync, I: Index<T>> Arena<T, I> {
    pub fn new(l: Layout) -> Self {
        Self {
            items: Segs::new(l),
            index: I::new(l),
        }
    }
    pub fn push(&self, val: T) -> Id {
        let seg = self.items.l.writer();
        let slot = self.items.append(
            seg,
            &[Slot {
                link: I::link(&val),
                val,
                dead: false,
            }],
        );
        let id = self.items.l.id(seg, slot);
        self.index.insert(id, &self.items);
        id
    }
    #[inline]
    pub fn get(&self, id: Id) -> &T {
        &self.items.get(id).val
    }
    #[inline]
    pub fn get_mut(&mut self, id: Id) -> &mut T {
        &mut self.items.get_mut(id).val
    }
    #[inline]
    pub fn is_live(&self, id: Id) -> bool {
        !self.items.get(id).dead
    }
    pub fn remove(&mut self, id: Id) {
        if !std::mem::replace(&mut self.items.get_mut(id).dead, true) {
            self.index.remove(id, &self.items);
        }
    }
    pub fn clear(&mut self) {
        self.items.clear();
        self.index.clear();
    }
    pub fn len(&self) -> usize {
        self.items.count()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn iter(&self) -> impl Iterator<Item = (Id, &T)> + '_ {
        let l = self.items.l;
        (0..l.segs).flat_map(move |seg| {
            (0..self.items.len(seg)).filter_map(move |slot| {
                let id = l.id(seg, slot);
                self.is_live(id).then(|| (id, self.get(id)))
            })
        })
    }
    pub fn bytes(&self) -> [usize; 2] {
        [self.items.bytes(), self.index.bytes()]
    }
}

impl<T: Copy + Send + Sync + Hash> Arena<T, HashIndex<T>> {
    pub fn find<'a, K: Hash + ?Sized, F: Fn(&T) -> bool + 'a>(
        &'a self,
        key: &K,
        same: F,
    ) -> impl Iterator<Item = Id> + use<'a, T, K, F> {
        self.index
            .walk(hash(key), &self.items)
            .into_iter()
            .filter(move |&id| self.is_live(id) && same(self.get(id)))
    }
}

#[derive(Clone, Copy)]
struct Span(u32, u32);

pub struct Pool<T: Copy + Send + Sync> {
    elems: Segs<T>,
    spans: Arena<Span>,
}

impl<T: Copy + Send + Sync> Pool<T> {
    pub fn new(l: Layout) -> Self {
        Self {
            elems: Segs::new(l),
            spans: Arena::new(l),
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
    pub fn clear(&mut self) {
        self.elems.clear();
        self.spans.clear();
    }
    pub fn bytes(&self) -> usize {
        self.elems.bytes() + self.spans.bytes()[0]
    }
}
