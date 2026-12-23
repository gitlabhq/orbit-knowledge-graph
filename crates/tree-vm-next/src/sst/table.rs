use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, btree_map::Range};
use std::io;
use std::ops::Bound;
use std::sync::Arc;

use crate::sst::budget::{TableMetrics, TableStats};
use crate::sst::segment::{PackWriter, SstIter, SstReader, TableProfile, prefix_upper_bound};

const MEM_ENTRY_OVERHEAD: usize = 48;

pub(crate) fn write_entry(
    writer: &mut PackWriter,
    buf: &mut Vec<u8>,
    key: &[u8],
    val: Option<&[u8]>,
) -> io::Result<()> {
    let Some(bytes) = val else {
        return writer.add(key, &[]);
    };
    buf.clear();
    buf.push(1);
    buf.extend_from_slice(bytes);
    writer.add(key, buf)
}

type MergeHeap = BinaryHeap<Reverse<(Vec<u8>, usize, Option<Vec<u8>>)>>;

pub(crate) fn merge_for_each(
    mut mem: Option<Range<'_, Vec<u8>, Option<Vec<u8>>>>,
    mut ssts: Vec<SstIter>,
    drop_tombstones: bool,
    mut visit: impl FnMut(&[u8], Option<&[u8]>) -> io::Result<()>,
) -> io::Result<()> {
    if ssts.is_empty() {
        for (key, val) in mem.into_iter().flatten() {
            if !drop_tombstones || val.is_some() {
                visit(key, val.as_deref())?;
            }
        }
        return Ok(());
    }
    let sst_count = ssts.len();
    let mut heap: MergeHeap = BinaryHeap::with_capacity(1 + sst_count);
    let mut push = |rank: usize, heap: &mut MergeHeap| -> io::Result<()> {
        let next = if rank == 0 {
            mem.as_mut()
                .and_then(Iterator::next)
                .map(|(k, v)| (k.clone(), v.clone()))
        } else {
            match ssts[rank - 1].next() {
                Some(res) => {
                    let (key, raw) = res?;
                    Some((key, raw.strip_prefix(&[1]).map(<[u8]>::to_vec)))
                }
                None => None,
            }
        };
        if let Some((key, val)) = next {
            heap.push(Reverse((key, rank, val)));
        }
        Ok(())
    };
    for rank in 0..=sst_count {
        push(rank, &mut heap)?;
    }
    while let Some(Reverse((key, rank, val))) = heap.pop() {
        push(rank, &mut heap)?;
        while heap.peek().is_some_and(|next| next.0.0 == key) {
            let Reverse((_, dup, _)) = heap.pop().expect("peeked");
            push(dup, &mut heap)?;
        }
        if !drop_tombstones || val.is_some() {
            visit(&key, val.as_deref())?;
        }
    }
    Ok(())
}

pub struct LsmTable {
    pub(crate) name: String,
    pub(crate) profile: TableProfile,
    pub(crate) levels: Vec<Arc<SstReader>>,
    pub(crate) mem: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    pub(crate) mem_bytes: usize,
    pub(crate) metrics: TableMetrics,
    pub(crate) profiling: bool,
}

impl LsmTable {
    pub(crate) fn new(name: String, profile: TableProfile, levels: Vec<Arc<SstReader>>) -> Self {
        Self {
            name,
            profile,
            levels,
            mem: BTreeMap::new(),
            mem_bytes: 0,
            metrics: TableMetrics::default(),
            profiling: false,
        }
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
                raw.strip_prefix(&[1]).map(|s| f.take().expect("once")(s))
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
        for level in &self.levels {
            if level.may_contain_range(start_opt, end) {
                ssts.push(level.scan(start_opt, end)?);
            } else {
                self.metrics.inc(self.profiling, &self.metrics.bloom_skips);
            }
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

    pub(crate) fn write_pack_section(
        &self,
        writer: &mut PackWriter,
        merge_levels: usize,
        include_mem: bool,
        drop_tombstones: bool,
    ) -> io::Result<bool> {
        let has_mem = include_mem && !self.mem.is_empty();
        if !has_mem && merge_levels == 0 {
            return Ok(false);
        }
        let ssts = self.levels[..merge_levels]
            .iter()
            .map(|l| l.scan_uncached())
            .collect::<io::Result<Vec<_>>>()?;
        writer.begin_section(self.name.clone(), self.profile)?;
        let mut buf = Vec::new();
        let mem = has_mem.then(|| {
            self.mem
                .range::<[u8], _>((Bound::Unbounded, Bound::Unbounded))
        });
        merge_for_each(mem, ssts, drop_tombstones, |key, val| {
            write_entry(writer, &mut buf, key, val)
        })?;
        writer.end_section()
    }

    pub fn mem_bytes(&self) -> usize {
        self.mem_bytes
    }

    pub fn is_empty(&self) -> bool {
        self.mem.is_empty() && self.levels.is_empty()
    }

    pub fn disk_bytes(&self) -> u64 {
        self.levels.iter().map(|l| l.section_bytes()).sum()
    }

    pub fn trailer_bytes(&self) -> usize {
        self.levels.iter().map(|l| l.trailer_bytes()).sum()
    }

    pub fn stats(&self) -> TableStats {
        self.metrics.snapshot(
            self.name.clone(),
            self.mem_bytes + self.trailer_bytes(),
            self.disk_bytes(),
            self.levels.len(),
        )
    }
}
