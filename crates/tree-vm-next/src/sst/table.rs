use std::collections::{BTreeMap, btree_map::Range};
use std::io;
use std::ops::Bound;
use std::sync::Arc;

use rayon::prelude::*;

use crate::sst::budget::{TableMetrics, TableStats};
use crate::sst::segment::{
    PartWriter, SstIter, SstReader, SstWriter, decode_entry, prefix_upper_bound,
};

const MEM_ENTRY_OVERHEAD: usize = 48;

fn write_parts<T: Sync>(
    writer: &mut SstWriter,
    items: &[T],
    build: impl Fn(&T, &mut PartWriter) -> io::Result<()> + Sync,
) -> io::Result<bool> {
    let prefix_filter = writer.prefix_filter();
    for batch in items.chunks(16) {
        let built: io::Result<Vec<PartWriter>> = batch
            .par_iter()
            .map(|item| {
                let mut pw = PartWriter::with_filter(prefix_filter);
                build(item, &mut pw)?;
                Ok(pw.finish())
            })
            .collect();
        for part in built? {
            writer.append_part(part)?;
        }
    }
    Ok(writer.entry_count() > 0)
}

pub(crate) fn merge_for_each(
    mut mem: Option<Range<'_, Vec<u8>, Option<Vec<u8>>>>,
    mut ssts: Vec<SstIter>,
    drop_tombstones: bool,
    mut visit: impl FnMut(&[u8], Option<&[u8]>) -> io::Result<()>,
) -> io::Result<()> {
    let mut mem_cur = mem.as_mut().and_then(Iterator::next);
    loop {
        let mut best: Option<(usize, &[u8])> = mem_cur.map(|(k, _)| (0, k.as_slice()));
        for (i, iter) in ssts.iter().enumerate() {
            if let Some((k, _)) = iter.peek()
                && best.is_none_or(|(_, bk)| k < bk)
            {
                best = Some((i + 1, k));
            }
        }
        let Some((winner, _)) = best else {
            return Ok(());
        };
        if winner == 0 {
            let (key, val) = mem_cur.expect("winner");
            if !drop_tombstones || val.is_some() {
                visit(key, val.as_deref())?;
            }
            for iter in &mut ssts {
                if iter.peek().is_some_and(|(k, _)| k == key.as_slice()) {
                    iter.advance()?;
                }
            }
            mem_cur = mem.as_mut().and_then(Iterator::next);
        } else {
            let (left, right) = ssts.split_at_mut(winner);
            let cur = &mut left[winner - 1];
            let (key, raw) = cur.peek().expect("winner");
            let val = decode_entry(raw);
            if !drop_tombstones || val.is_some() {
                visit(key, val)?;
            }
            for iter in right {
                if iter.peek().is_some_and(|(k, _)| k == key) {
                    iter.advance()?;
                }
            }
            cur.advance()?;
        }
    }
}

pub struct LsmTable {
    levels: Vec<Arc<SstReader>>,
    mem: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    mem_bytes: usize,
    metrics: TableMetrics,
    profiling: bool,
}

impl LsmTable {
    pub(crate) fn new(levels: Vec<Arc<SstReader>>) -> Self {
        Self {
            levels,
            mem: BTreeMap::new(),
            mem_bytes: 0,
            metrics: TableMetrics::default(),
            profiling: false,
        }
    }

    pub(crate) fn is_mem_empty(&self) -> bool {
        self.mem.is_empty()
    }

    pub(crate) fn level_count(&self) -> usize {
        self.levels.len()
    }

    pub(crate) fn set_profiling(&mut self, on: bool) {
        self.profiling = on;
    }

    pub(crate) fn commit_flush(&mut self, reader: Arc<SstReader>) {
        self.levels.insert(0, reader);
        self.mem.clear();
        self.mem_bytes = 0;
        self.metrics
            .spills
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn commit_compaction(
        &mut self,
        range: std::ops::Range<usize>,
        replacement: Option<Arc<SstReader>>,
    ) {
        if let Some(reader) = replacement {
            self.levels.splice(range, [reader]);
        } else {
            self.levels.drain(range);
        }
        self.metrics
            .compactions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn write_mem(&mut self, key: Vec<u8>, val: Option<Vec<u8>>) {
        let (klen, vlen) = (key.len(), val.as_ref().map_or(0, Vec::len));
        match self.mem.insert(key, val) {
            Some(old) => self.mem_bytes = self.mem_bytes - old.as_ref().map_or(0, Vec::len) + vlen,
            None => self.mem_bytes += klen + vlen + MEM_ENTRY_OVERHEAD,
        }
    }

    pub fn put(&mut self, key: Vec<u8>, val: Vec<u8>) {
        self.write_mem(key, Some(val));
    }

    pub fn delete(&mut self, key: Vec<u8>) {
        self.write_mem(key, None);
    }

    pub fn get_mem_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        self.mem.get(key).and_then(|e| e.as_deref().map(f))
    }

    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> io::Result<Option<R>> {
        if let Some(entry) = self.mem.get(key) {
            self.metrics.inc(self.profiling, &self.metrics.mem_hits);
            return Ok(entry.as_deref().map(f));
        }
        let mut f = Some(f);
        for level in &self.levels {
            if let Some(found) = level.get_with(key, |raw| {
                decode_entry(raw).map(|s| f.take().expect("once")(s))
            })? {
                self.metrics.inc(self.profiling, &self.metrics.sst_hits);
                return Ok(found);
            }
        }
        self.metrics.inc(self.profiling, &self.metrics.misses);
        Ok(None)
    }

    pub fn contains_key(&self, key: &[u8]) -> io::Result<bool> {
        Ok(self.get_with(key, |_| ())?.is_some())
    }

    pub fn for_each_range(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        mut f: impl FnMut(&[u8], &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        if end.is_some_and(|e| start >= e) {
            return Ok(());
        }
        let upper = end.map_or(Bound::Unbounded, Bound::Excluded);
        let start_opt = (!start.is_empty()).then_some(start);
        let mut ssts = Vec::new();
        let mut skipped = 0u64;
        for level in &self.levels {
            if level.may_contain_range(start_opt, end) {
                ssts.push(level.scan(start_opt, end)?);
            } else {
                skipped += 1;
            }
        }
        if self.profiling && skipped > 0 {
            self.metrics
                .bloom_skips
                .fetch_add(skipped, std::sync::atomic::Ordering::Relaxed);
        }
        if ssts.is_empty() && self.mem.is_empty() {
            return Ok(());
        }
        let mem = (!self.mem.is_empty())
            .then(|| self.mem.range::<[u8], _>((Bound::Included(start), upper)));
        merge_for_each(mem, ssts, true, |key, val| f(key, val.expect("live")))
    }

    pub fn for_each_prefix(
        &self,
        prefix: &[u8],
        f: impl FnMut(&[u8], &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        let end = prefix_upper_bound(prefix);
        self.for_each_range(prefix, end.as_deref(), f)
    }

    pub(crate) fn write_segment(
        &self,
        writer: &mut SstWriter,
        merge_levels: std::ops::Range<usize>,
        include_mem: bool,
        drop_tombstones: bool,
    ) -> io::Result<bool> {
        let has_mem = include_mem && !self.mem.is_empty();
        if !has_mem && merge_levels.is_empty() {
            return Ok(false);
        }
        if has_mem && merge_levels.is_empty() && self.mem.len() >= 1024 {
            let entries: Vec<(&[u8], Option<&[u8]>)> = self
                .mem
                .iter()
                .filter(|(_, v)| !drop_tombstones || v.is_some())
                .map(|(k, v)| (k.as_slice(), v.as_deref()))
                .collect();
            if entries.is_empty() {
                return Ok(false);
            }
            let total_w: usize = entries
                .iter()
                .map(|(k, v)| k.len() + v.map_or(0, <[u8]>::len) + 32)
                .sum();
            let target = (total_w / 32).max(1);
            let mut slices = Vec::with_capacity(32);
            let (mut start, mut acc) = (0usize, 0usize);
            for (i, (k, v)) in entries.iter().enumerate() {
                acc += k.len() + v.map_or(0, <[u8]>::len) + 32;
                if acc >= target && i + 1 < entries.len() && slices.len() < 31 {
                    slices.push(&entries[start..=i]);
                    start = i + 1;
                    acc = 0;
                }
            }
            slices.push(&entries[start..]);
            return write_parts(writer, &slices, |slice, pw| {
                for &(key, val) in *slice {
                    pw.add_entry(key, val)?;
                }
                Ok(())
            });
        }
        if !has_mem && merge_levels.len() >= 2 {
            let levels = &self.levels[merge_levels.clone()];
            let mut keys: Vec<&[u8]> = levels.iter().flat_map(|l| l.block_keys()).collect();
            if keys.len() >= 64 {
                keys.sort_unstable();
                keys.dedup();
                let parts = (keys.len() / 8).clamp(2, 64);
                let splits: Vec<&[u8]> = (1..parts).map(|i| keys[i * keys.len() / parts]).collect();
                let ranges: Vec<_> = (0..parts)
                    .map(|i| (i.checked_sub(1).map(|p| splits[p]), splits.get(i).copied()))
                    .collect();
                return write_parts(writer, &ranges, |&(lo, hi), pw| {
                    let ssts = levels
                        .iter()
                        .filter(|l| l.may_contain_range(lo, hi))
                        .map(|l| l.scan_with(lo, hi, false))
                        .collect::<io::Result<Vec<_>>>()?;
                    merge_for_each(None, ssts, drop_tombstones, |k, v| pw.add_entry(k, v))
                });
            }
        }
        let ssts = self.levels[merge_levels]
            .iter()
            .map(|l| l.scan_with(None, None, false))
            .collect::<io::Result<Vec<_>>>()?;
        let mem = has_mem.then(|| {
            self.mem
                .range::<[u8], _>((Bound::Unbounded, Bound::Unbounded))
        });
        merge_for_each(mem, ssts, drop_tombstones, |key, val| {
            writer.add_entry(key, val)
        })?;
        Ok(writer.entry_count() > 0)
    }

    pub fn mem_bytes(&self) -> usize {
        self.mem_bytes
    }

    pub fn stats(&self) -> TableStats {
        let trailer: usize = self.levels.iter().map(|l| l.trailer_bytes()).sum();
        let disk: u64 = self.levels.iter().map(|l| l.file_bytes()).sum();
        self.metrics.snapshot(
            "kv".to_owned(),
            self.mem_bytes + trailer,
            disk,
            self.levels.len(),
        )
    }
}
