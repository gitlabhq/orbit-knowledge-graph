//! A global allocator that counts live bytes and allocations per tag and size class, and records a backtrace for each allocation at or above a threshold (1 GiB by default).

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering::Relaxed};

pub const TAGS: usize = 512;
pub const CLASSES: usize = 48;
const THREADS: usize = 64;
const CELLS: usize = TAGS * CLASSES;

struct Counts([[AtomicI64; 4]; CELLS]);

static COUNTS: [Counts; THREADS] =
    [const { Counts([const { [const { AtomicI64::new(0) }; 4] }; CELLS]) }; THREADS];
static NEXT: AtomicUsize = AtomicUsize::new(0);
static BIG: Mutex<Vec<String>> = Mutex::new(Vec::new());
static BIG_AT: AtomicUsize = AtomicUsize::new(1 << 30);

thread_local! {
    static SLOT: Cell<usize> = const { Cell::new(usize::MAX) };
    static TAG: Cell<u16> = const { Cell::new(0) };
    static INSIDE: Cell<bool> = const { Cell::new(false) };
}

/// Tags the calling thread's later allocations.
pub fn set_tag(tag: u16) {
    let _ = TAG.try_with(|t| t.set(tag.min(TAGS as u16 - 1)));
}

/// Live bytes and allocations per (tag, size class) with any nonzero count; class `c` holds sizes below `2^c`.
pub fn live() -> Vec<(u16, u8, i64, i64)> {
    let mut out = Vec::new();
    for cell in 0..CELLS {
        let [b, n] = [0, 1].map(|i| {
            COUNTS
                .iter()
                .map(|c| c.0[cell][i].load(Relaxed))
                .sum::<i64>()
        });
        if b != 0 || n != 0 {
            out.push(((cell / CLASSES) as u16, (cell % CLASSES) as u8, b, n));
        }
    }
    out
}

/// Bytes live now, then allocations made so far and their bytes, live or freed, per tag.
pub fn totals() -> Vec<[i64; 3]> {
    let mut out = vec![[0; 3]; TAGS];
    for c in &COUNTS {
        for (cell, x) in c.0.iter().enumerate() {
            let t = &mut out[cell / CLASSES];
            [0, 2, 3]
                .iter()
                .zip(t.iter_mut())
                .for_each(|(&i, o)| *o += x[i].load(Relaxed));
        }
    }
    out
}

/// Takes the backtraces recorded since the last call, each led by the allocation size.
/// Records a backtrace for each later allocation of at least `bytes`.
pub fn trace_from(bytes: usize) {
    BIG_AT.store(bytes, Relaxed);
}

pub fn take_big() -> Vec<String> {
    std::mem::take(&mut *BIG.lock().unwrap_or_else(|e| e.into_inner()))
}

pub struct Counting;

fn header(layout: Layout) -> usize {
    layout.align().max(16)
}

fn count(tag: u16, size: usize, sign: i64) {
    let slot = SLOT
        .try_with(|s| {
            if s.get() == usize::MAX {
                s.set(NEXT.fetch_add(1, Relaxed).min(THREADS - 1));
            }
            s.get()
        })
        .unwrap_or(THREADS - 1);
    let class = (usize::BITS - size.leading_zeros()) as usize;
    let cell = &COUNTS[slot].0[tag as usize * CLASSES + class.min(CLASSES - 1)];
    cell[0].fetch_add(sign * size as i64, Relaxed);
    cell[1].fetch_add(sign, Relaxed);
    if sign > 0 {
        cell[2].fetch_add(1, Relaxed);
        cell[3].fetch_add(size as i64, Relaxed);
    }
}

fn big(tag: u16, size: usize) {
    if size >= BIG_AT.load(Relaxed) && INSIDE.try_with(|i| !i.replace(true)).unwrap_or(false) {
        let trace = format!(
            "{size} tag {tag}\n{}",
            std::backtrace::Backtrace::force_capture()
        );
        BIG.lock().unwrap_or_else(|e| e.into_inner()).push(trace);
        let _ = INSIDE.try_with(|i| i.set(false));
    }
}

#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let h = header(layout);
        let Ok(full) = Layout::from_size_align(layout.size() + h, layout.align()) else {
            return std::ptr::null_mut();
        };
        let base = unsafe { System.alloc(full) };
        if base.is_null() {
            return base;
        }
        let tag = TAG.try_with(Cell::get).unwrap_or(0);
        unsafe { base.cast::<u16>().write(tag) };
        count(tag, layout.size(), 1);
        big(tag, layout.size());
        unsafe { base.add(h) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let h = header(layout);
        let base = unsafe { ptr.sub(h) };
        count(unsafe { base.cast::<u16>().read() }, layout.size(), -1);
        unsafe {
            System.dealloc(
                base,
                Layout::from_size_align_unchecked(layout.size() + h, layout.align()),
            )
        };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let h = header(layout);
        let base = unsafe { ptr.sub(h) };
        let tag = unsafe { base.cast::<u16>().read() };
        let full = unsafe { Layout::from_size_align_unchecked(layout.size() + h, layout.align()) };
        let moved = unsafe { System.realloc(base, full, new_size + h) };
        if moved.is_null() {
            return moved;
        }
        count(tag, layout.size(), -1);
        count(tag, new_size, 1);
        big(tag, new_size);
        unsafe { moved.add(h) }
    }
}
