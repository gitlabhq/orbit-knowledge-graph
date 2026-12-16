use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, btree_map::Range};
use std::fs;
use std::io::{self, Write};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use twox_hash::XxHash64;

use crate::sst::file::{
    BlockCache, SstIter, SstReader, SstWriter, TableProfile, invalid, prefix_upper_bound,
};

const MEM_ENTRY_OVERHEAD: usize = 48;
const MANIFEST_MAGIC: [u8; 8] = *b"TVMMAN04";
const MANIFEST_FILE: &str = "MANIFEST";
const AUTO_COMPACT_LEVELS: usize = 8;

fn sst_path(dir: &Path, name: &str, sst_id: u64) -> PathBuf {
    dir.join(format!("{name}.{sst_id:06}.sst"))
}

fn take_id(next_sst_id: &mut u64) -> u64 {
    let id = *next_sst_id;
    *next_sst_id += 1;
    id
}

fn write_entry(
    writer: &mut SstWriter,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryBudget {
    pub total_bytes: usize,
    pub max_threads: usize,
    pub wave_size: usize,
}

impl Default for MemoryBudget {
    fn default() -> Self {
        Self::from_total_bytes(2 * 1024 * 1024 * 1024)
    }
}

impl MemoryBudget {
    pub fn from_total_bytes(total_bytes: usize) -> Self {
        let wave_size = match total_bytes {
            n if n >= 1024 * 1024 * 1024 => 1024,
            n if n >= 512 * 1024 * 1024 => 256,
            _ => 128,
        };
        Self {
            total_bytes,
            max_threads: rayon::current_num_threads().max(1),
            wave_size,
        }
    }

    pub fn tree_cache_bytes(&self) -> usize {
        self.total_bytes * 40 / 100
    }

    pub fn cold_cache_bytes(&self) -> usize {
        self.total_bytes * 12 / 100
    }

    pub fn memo_bytes(&self) -> usize {
        self.total_bytes * 15 / 100
    }

    pub fn ephemeral_bytes(&self) -> usize {
        self.total_bytes * 10 / 100
    }

    pub fn memtable_bytes(&self) -> usize {
        self.total_bytes * 10 / 100
    }

    pub fn block_cache_bytes(&self) -> usize {
        self.total_bytes * 5 / 100
    }

    pub fn subtree_cache_bytes(&self) -> usize {
        self.total_bytes * 3 / 100
    }

    pub fn string_cache_bytes(&self) -> usize {
        self.total_bytes * 5 / 100
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format_version: u32,
    pub program_hash: u64,
    pub completed_phase: u32,
    pub next_sst_id: u64,
    pub tables: BTreeMap<String, Vec<u64>>,
    pub meta: BTreeMap<String, Vec<u8>>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            format_version: 1,
            program_hash: 0,
            completed_phase: 0,
            next_sst_id: 1,
            tables: BTreeMap::new(),
            meta: BTreeMap::new(),
        }
    }
}

fn write_atomic_file(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let mut tmp = NamedTempFile::new_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(dir.join(name)).map_err(|e| e.error)?;
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub struct SstOp {
    pub table: String,
    pub op: &'static str,
    pub levels: usize,
    pub bytes: u64,
    pub ns: u64,
}

impl Manifest {
    fn write_atomic(&self, dir: &Path) -> io::Result<u64> {
        let body = postcard::to_allocvec(self).map_err(|e| invalid(e.to_string()))?;
        let mut out = Vec::with_capacity(16 + body.len());
        out.extend_from_slice(&MANIFEST_MAGIC);
        out.extend_from_slice(&body);
        out.extend_from_slice(&XxHash64::oneshot(0, &out).to_le_bytes());
        write_atomic_file(dir, MANIFEST_FILE, &out)?;
        Ok(out.len() as u64)
    }
}

type MergeHeap = BinaryHeap<Reverse<(Vec<u8>, usize, Option<Vec<u8>>)>>;

fn merge_for_each(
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
    name: String,
    profile: TableProfile,
    levels: Vec<Arc<SstReader>>,
    mem: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    mem_bytes: usize,
    cache: Arc<BlockCache>,
}

impl LsmTable {
    pub fn new(name: String, profile: TableProfile, cache: Arc<BlockCache>) -> Self {
        Self::from_levels(name, profile, Vec::new(), cache)
    }

    pub fn from_levels(
        name: String,
        profile: TableProfile,
        levels: Vec<Arc<SstReader>>,
        cache: Arc<BlockCache>,
    ) -> Self {
        Self {
            name,
            profile,
            levels,
            mem: BTreeMap::new(),
            mem_bytes: 0,
            cache,
        }
    }

    fn write_mem(&mut self, key: Vec<u8>, val: Option<Vec<u8>>) {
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

    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.get_with(key, <[u8]>::to_vec)
    }

    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> io::Result<Option<R>> {
        if let Some(entry) = self.mem.get(key) {
            return Ok(entry.as_deref().map(f));
        }
        let mut f = Some(f);
        for level in &self.levels {
            if let Some(found) = level.get_with(key, |raw| {
                raw.strip_prefix(&[1]).map(|s| f.take().expect("once")(s))
            })? {
                return Ok(found);
            }
        }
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
        let ssts = self
            .levels
            .iter()
            .map(|l| l.scan(start_opt, end))
            .collect::<io::Result<Vec<_>>>()?;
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

    pub fn flush(&mut self, dir: &Path, sst_id: u64) -> io::Result<Option<u64>> {
        if self.mem.is_empty() {
            return Ok(None);
        }
        self.compact_prefix(dir, sst_id, 0, true, false)?;
        Ok(Some(sst_id))
    }

    pub fn compact(&mut self, dir: &Path, sst_id: u64) -> io::Result<Vec<u64>> {
        self.compact_prefix(dir, sst_id, self.levels.len(), true, true)
    }

    pub(crate) fn compact_prefix(
        &mut self,
        dir: &Path,
        sst_id: u64,
        merge_count: usize,
        include_mem: bool,
        drop_tombstones: bool,
    ) -> io::Result<Vec<u64>> {
        let has_mem = include_mem && !self.mem.is_empty();
        if !has_mem && merge_count == 0 {
            return Ok(Vec::new());
        }
        let ssts = self.levels[..merge_count]
            .iter()
            .map(|l| l.scan(None, None))
            .collect::<io::Result<Vec<_>>>()?;
        let path = sst_path(dir, &self.name, sst_id);
        let mut writer: Option<SstWriter> = None;
        let mut buf = Vec::new();
        let mem = has_mem.then(|| {
            self.mem
                .range::<[u8], _>((Bound::Unbounded, Bound::Unbounded))
        });
        merge_for_each(mem, ssts, drop_tombstones, |key, val| {
            let w = match writer.as_mut() {
                Some(w) => w,
                None => writer.insert(SstWriter::create(&path, self.profile)?),
            };
            write_entry(w, &mut buf, key, val)
        })?;
        let old_ids: Vec<u64> = self.levels[..merge_count].iter().map(|l| l.id()).collect();
        let mut next = Vec::with_capacity(1 + self.levels.len() - merge_count);
        if let Some(w) = writer {
            w.finish()?;
            next.push(SstReader::open(&path, sst_id, Arc::clone(&self.cache))?);
        }
        next.extend(self.levels.drain(merge_count..));
        self.levels = next;
        if include_mem {
            self.mem.clear();
            self.mem_bytes = 0;
        }
        Ok(old_ids)
    }

    pub fn level_ids(&self) -> Vec<u64> {
        self.levels.iter().map(|level| level.id()).collect()
    }

    pub fn mem_bytes(&self) -> usize {
        self.mem_bytes
    }

    fn make_op(&self, id: u64, op: &'static str, t0: Instant) -> SstOp {
        let bytes = self
            .levels
            .first()
            .filter(|l| l.id() == id)
            .map_or(0, |l| l.file_bytes);
        SstOp {
            table: self.name.clone(),
            op,
            levels: self.levels.len(),
            bytes,
            ns: t0.elapsed().as_nanos() as u64,
        }
    }

    pub fn is_dirty(&self) -> bool {
        !self.mem.is_empty()
    }
}

pub struct SstStore {
    dir: Option<PathBuf>,
    manifest: Manifest,
    budget: MemoryBudget,
    cache: Arc<BlockCache>,
    tables: BTreeMap<String, LsmTable>,
}

impl SstStore {
    fn with_dir(dir: Option<PathBuf>, manifest: Manifest, budget: MemoryBudget) -> Self {
        Self {
            dir,
            manifest,
            budget,
            cache: Arc::new(BlockCache::new(budget.block_cache_bytes())),
            tables: BTreeMap::new(),
        }
    }

    pub fn in_memory(budget: MemoryBudget) -> Self {
        Self::with_dir(None, Manifest::default(), budget)
    }

    pub fn open_or_create(dir: &Path, budget: MemoryBudget) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let manifest = if dir.join(MANIFEST_FILE).exists() {
            Self::read_manifest(dir)?
        } else {
            Manifest::default()
        };
        Ok(Self::with_dir(Some(dir.to_path_buf()), manifest, budget))
    }

    pub fn create_fresh(dir: &Path, budget: MemoryBudget) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if path.extension().and_then(|s| s.to_str()) == Some("sst") || name == MANIFEST_FILE {
                let _ = fs::remove_file(path);
            }
        }
        Ok(Self::with_dir(
            Some(dir.to_path_buf()),
            Manifest::default(),
            budget,
        ))
    }

    pub fn read_manifest(dir: &Path) -> io::Result<Manifest> {
        let bytes = fs::read(dir.join(MANIFEST_FILE))?;
        if bytes.len() < 16 {
            return Err(invalid("manifest too short"));
        }
        let body = &bytes[..bytes.len() - 8];
        let expected = u64::from_le_bytes(bytes[bytes.len() - 8..].try_into().expect("checksum"));
        if XxHash64::oneshot(0, body) != expected || body[..8] != MANIFEST_MAGIC {
            return Err(invalid("corrupt manifest"));
        }
        postcard::from_bytes(&body[8..]).map_err(|e| invalid(e.to_string()))
    }

    pub fn dir(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn manifest_mut(&mut self) -> &mut Manifest {
        &mut self.manifest
    }

    pub fn budget(&self) -> &MemoryBudget {
        &self.budget
    }

    pub fn block_cache(&self) -> &BlockCache {
        &self.cache
    }

    pub fn memtable_bytes(&self) -> usize {
        self.tables.values().map(LsmTable::mem_bytes).sum()
    }

    pub fn sst_levels(&self) -> BTreeMap<String, usize> {
        self.tables
            .iter()
            .map(|(n, t)| (n.clone(), t.levels.len()))
            .collect()
    }

    pub fn get_table(&self, name: &str) -> Option<&LsmTable> {
        self.tables.get(name)
    }

    pub fn table(&mut self, name: &str, profile: TableProfile) -> io::Result<&mut LsmTable> {
        if !self.tables.contains_key(name) {
            let mut levels = Vec::new();
            if let Some(dir) = &self.dir {
                for &id in self.manifest.tables.get(name).into_iter().flatten() {
                    levels.push(SstReader::open(
                        &sst_path(dir, name, id),
                        id,
                        Arc::clone(&self.cache),
                    )?);
                }
            }
            self.tables.insert(
                name.to_owned(),
                LsmTable::from_levels(name.to_owned(), profile, levels, Arc::clone(&self.cache)),
            );
        }
        Ok(self.tables.get_mut(name).expect("inserted"))
    }

    fn sync_manifest_tables(&mut self) {
        for (name, tbl) in &self.tables {
            let ids = tbl.level_ids();
            if ids.is_empty() {
                self.manifest.tables.remove(name);
            } else {
                self.manifest.tables.insert(name.clone(), ids);
            }
        }
    }

    fn flush_op(tbl: &mut LsmTable, dir: &Path, id: u64) -> io::Result<SstOp> {
        let t0 = Instant::now();
        tbl.flush(dir, id)?;
        Ok(tbl.make_op(id, "flush", t0))
    }

    pub fn flush_all(&mut self) -> io::Result<Vec<SstOp>> {
        let Some(dir) = self.dir.clone() else {
            return Ok(Vec::new());
        };
        let mut dirty: Vec<_> = self
            .tables
            .values_mut()
            .filter(|t| t.is_dirty())
            .map(|t| (t, take_id(&mut self.manifest.next_sst_id)))
            .collect();
        let mut ops: Vec<SstOp> = dirty
            .par_iter_mut()
            .map(|(tbl, id)| Self::flush_op(tbl, &dir, *id))
            .collect::<io::Result<_>>()?;

        let mut compact: Vec<_> = self
            .tables
            .iter_mut()
            .filter(|(_, t)| t.levels.len() >= AUTO_COMPACT_LEVELS)
            .map(|(n, t)| (n.as_str(), t, take_id(&mut self.manifest.next_sst_id)))
            .collect();
        let compacted: Vec<(Vec<PathBuf>, SstOp)> = compact
            .par_iter_mut()
            .map(|(name, tbl, id)| {
                let t0 = Instant::now();
                let count = tbl.levels.len();
                let base = tbl.levels.last().map_or(0, |l| l.file_bytes);
                let newer: u64 = tbl.levels[..count - 1].iter().map(|l| l.file_bytes).sum();
                let (merge, drop) = if base > newer.saturating_mul(4) {
                    (count - 1, false)
                } else {
                    (count, true)
                };
                let old = tbl.compact_prefix(&dir, *id, merge, false, drop)?;
                Ok((
                    old.into_iter().map(|o| sst_path(&dir, name, o)).collect(),
                    tbl.make_op(*id, "compact", t0),
                ))
            })
            .collect::<io::Result<_>>()?;
        let mut obsolete = Vec::new();
        for (paths, op) in compacted {
            obsolete.extend(paths);
            ops.push(op);
        }
        self.sync_manifest_tables();
        let t0 = Instant::now();
        let bytes = self.manifest.write_atomic(&dir)?;
        ops.push(SstOp {
            table: MANIFEST_FILE.to_owned(),
            op: "manifest",
            levels: self.manifest.tables.values().map(Vec::len).sum(),
            bytes,
            ns: t0.elapsed().as_nanos() as u64,
        });
        for path in obsolete {
            let _ = fs::remove_file(path);
        }
        Ok(ops)
    }

    pub fn flush_if_over_budget(&mut self) -> io::Result<Vec<SstOp>> {
        let Some(dir) = self.dir.clone() else {
            return Ok(Vec::new());
        };
        let limit = self.budget.memtable_bytes();
        let mut total_mem = self.memtable_bytes();
        if total_mem <= limit {
            return Ok(Vec::new());
        }
        let mut dirty: Vec<_> = self.tables.values_mut().filter(|t| t.is_dirty()).collect();
        dirty.sort_by_key(|t| Reverse(t.mem_bytes()));
        let mut work = Vec::new();
        for tbl in dirty {
            if total_mem <= limit {
                break;
            }
            total_mem = total_mem.saturating_sub(tbl.mem_bytes());
            work.push((tbl, take_id(&mut self.manifest.next_sst_id)));
        }
        let ops = work
            .par_iter_mut()
            .map(|(tbl, id)| Self::flush_op(tbl, &dir, *id))
            .collect::<io::Result<Vec<_>>>()?;
        self.sync_manifest_tables();
        Ok(ops)
    }
}
