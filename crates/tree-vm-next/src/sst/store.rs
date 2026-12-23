use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use twox_hash::XxHash64;

use crate::sst::budget::{HotCache, MemoryBudget, TableStats};
use crate::sst::segment::{
    BlockCache, PackReader, PackWriter, SstReader, TableProfile, from_bytes, invalid, to_bytes,
};
use crate::sst::table::LsmTable;

const MANIFEST_MAGIC: [u8; 8] = *b"TVMMAN09";
const MANIFEST_FILE: &str = "MANIFEST";
const MAX_PACKS_BEFORE_COMPACT: usize = 4;

fn pack_path(dir: &Path, pack_id: u64) -> PathBuf {
    dir.join(format!("pack-{pack_id:06}.pack"))
}

fn take_id(next_id: &mut u64) -> u64 {
    let id = *next_id;
    *next_id += 1;
    id
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackRef {
    pub id: u64,
    pub bytes: u64,
    pub tables: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub program_hash: u64,
    pub completed_phase: u32,
    pub next_sst_id: u64,
    pub packs: Vec<PackRef>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            program_hash: 0,
            completed_phase: 0,
            next_sst_id: 1,
            packs: Vec::new(),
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
        let body = to_bytes(self);
        let mut out = Vec::with_capacity(16 + body.len());
        out.extend_from_slice(&MANIFEST_MAGIC);
        out.extend_from_slice(&body);
        out.extend_from_slice(&XxHash64::oneshot(0, &out).to_le_bytes());
        write_atomic_file(dir, MANIFEST_FILE, &out)?;
        Ok(out.len() as u64)
    }
}

pub struct Store {
    dir: Option<PathBuf>,
    manifest: Manifest,
    budget: MemoryBudget,
    hot: Arc<HotCache>,
    cache: Arc<BlockCache>,
    tables: BTreeMap<String, LsmTable>,
    opened_packs: BTreeMap<u64, BTreeMap<String, Arc<SstReader>>>,
    profiling: bool,
}

impl Store {
    fn with_dir(dir: Option<PathBuf>, manifest: Manifest, budget: MemoryBudget) -> Self {
        Self {
            dir,
            manifest,
            budget,
            hot: Arc::new(HotCache::new(budget.share(80))),
            cache: Arc::new(BlockCache::new(budget.share(5))),
            tables: BTreeMap::new(),
            opened_packs: BTreeMap::new(),
            profiling: false,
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
            let ext = path.extension().and_then(|s| s.to_str());
            if ext == Some("sst") || ext == Some("pack") || name == MANIFEST_FILE {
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
        from_bytes(&body[8..])
    }

    pub fn read_persisted(
        dir: &Path,
        manifest: &Manifest,
        table: &str,
        key: &[u8],
    ) -> io::Result<Option<Vec<u8>>> {
        let cache = Arc::new(BlockCache::new(64 * 1024));
        for pack in &manifest.packs {
            if !pack.tables.iter().any(|name| name == table) {
                continue;
            }
            let (_, sections) =
                PackReader::open(&pack_path(dir, pack.id), pack.id, Arc::clone(&cache))?;
            if let Some(reader) = sections.get(table)
                && let Some(val) =
                    reader.get_with(key, |raw| raw.strip_prefix(&[1]).map(<[u8]>::to_vec))?
            {
                return Ok(val);
            }
        }
        Ok(None)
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

    pub fn hot(&self) -> &HotCache {
        &self.hot
    }

    pub fn block_cache(&self) -> &BlockCache {
        &self.cache
    }

    pub fn set_profiling(&mut self, on: bool) {
        self.profiling = on;
        self.hot.set_profiling(on);
        self.cache.set_profiling(on);
        for tbl in self.tables.values_mut() {
            tbl.profiling = on;
        }
    }

    pub fn table_stats(&self) -> Vec<TableStats> {
        self.tables.values().map(LsmTable::stats).collect()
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

    fn load_pack_section(
        &mut self,
        pack_id: u64,
        table_name: &str,
    ) -> io::Result<Option<Arc<SstReader>>> {
        let Some(dir) = self.dir.clone() else {
            return Ok(None);
        };
        if !self.opened_packs.contains_key(&pack_id) {
            let (_, sections) =
                PackReader::open(&pack_path(&dir, pack_id), pack_id, Arc::clone(&self.cache))?;
            self.opened_packs.insert(pack_id, sections);
        }
        Ok(self
            .opened_packs
            .get(&pack_id)
            .and_then(|s| s.get(table_name))
            .cloned())
    }

    pub fn table(&mut self, name: &str, profile: TableProfile) -> io::Result<&mut LsmTable> {
        if !self.tables.contains_key(name) {
            let mut levels = Vec::new();
            if self.dir.is_some() {
                let pack_ids: Vec<u64> = self
                    .manifest
                    .packs
                    .iter()
                    .filter(|p| p.tables.iter().any(|t| t == name))
                    .map(|p| p.id)
                    .collect();
                for pid in pack_ids {
                    if let Some(reader) = self.load_pack_section(pid, name)? {
                        levels.push(reader);
                    }
                }
            }
            let mut tbl = LsmTable::new(name.to_owned(), profile, levels);
            tbl.profiling = self.profiling;
            self.tables.insert(name.to_owned(), tbl);
        }
        Ok(self.tables.get_mut(name).expect("inserted"))
    }

    fn flush_pack(&mut self, dir: &Path, names: &[String]) -> io::Result<Option<SstOp>> {
        if names.is_empty() {
            return Ok(None);
        }
        let t0 = Instant::now();
        let pack_id = take_id(&mut self.manifest.next_sst_id);
        let path = pack_path(dir, pack_id);
        let mut writer = PackWriter::create(&path)?;
        let mut written = Vec::new();
        for name in names {
            if let Some(tbl) = self.tables.get(name)
                && !tbl.mem.is_empty()
                && tbl.write_pack_section(&mut writer, 0, true, false)?
            {
                written.push(name.clone());
            }
        }
        if written.is_empty() {
            let _ = fs::remove_file(&path);
            return Ok(None);
        }
        let (bytes, table_names) = writer.finish()?;
        let (_, sections) = PackReader::open(&path, pack_id, Arc::clone(&self.cache))?;
        for (name, reader) in &sections {
            if let Some(tbl) = self.tables.get_mut(name) {
                tbl.levels.insert(0, Arc::clone(reader));
                tbl.mem.clear();
                tbl.mem_bytes = 0;
                tbl.metrics
                    .spills
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        self.opened_packs.insert(pack_id, sections);
        self.manifest.packs.insert(
            0,
            PackRef {
                id: pack_id,
                bytes,
                tables: table_names,
            },
        );
        Ok(Some(SstOp {
            table: format!("pack-{pack_id:06}"),
            op: "flush",
            levels: self.manifest.packs.len(),
            bytes,
            ns: t0.elapsed().as_nanos() as u64,
        }))
    }

    fn ensure_all_manifest_tables_loaded(&mut self) -> io::Result<()> {
        let names: Vec<String> = self
            .manifest
            .packs
            .iter()
            .flat_map(|p| p.tables.iter().cloned())
            .collect();
        for name in names {
            if !self.tables.contains_key(&name) {
                self.table(&name, TableProfile::default())?;
            }
        }
        Ok(())
    }

    fn compact_packs(&mut self, dir: &Path) -> io::Result<(Vec<PathBuf>, Option<SstOp>)> {
        if self.manifest.packs.len() <= MAX_PACKS_BEFORE_COMPACT {
            return Ok((Vec::new(), None));
        }
        self.ensure_all_manifest_tables_loaded()?;
        let t0 = Instant::now();
        let pack_count = self.manifest.packs.len();
        let max_keep = (MAX_PACKS_BEFORE_COMPACT - 1).min(pack_count - 2);
        let keep = (1..=max_keep)
            .rev()
            .find(|&k| {
                let merge = pack_count - k;
                let merge_bytes: u64 = self.manifest.packs[..merge].iter().map(|p| p.bytes).sum();
                let min_kept = self.manifest.packs[merge..]
                    .iter()
                    .map(|p| p.bytes)
                    .min()
                    .unwrap_or(0);
                min_kept >= 64 * 1024 * 1024 || min_kept.saturating_mul(2) > merge_bytes
            })
            .unwrap_or(0);
        let (merge_packs, drop_tombstones) = (pack_count - keep, keep == 0);
        let old_pack_ids: Vec<u64> = self.manifest.packs[..merge_packs]
            .iter()
            .map(|p| p.id)
            .collect();
        let pack_id = take_id(&mut self.manifest.next_sst_id);
        let path = pack_path(dir, pack_id);
        let mut writer = PackWriter::create(&path)?;
        let mut merged_counts: Vec<(String, usize)> = Vec::new();
        for (name, tbl) in &self.tables {
            let count = tbl
                .levels
                .iter()
                .take_while(|l| old_pack_ids.contains(&l.id()))
                .count();
            if count > 0 {
                tbl.write_pack_section(&mut writer, count, false, drop_tombstones)?;
                merged_counts.push((name.clone(), count));
            }
        }
        let (bytes, table_names) = writer.finish()?;
        let (_, sections) = PackReader::open(&path, pack_id, Arc::clone(&self.cache))?;
        for (name, count) in merged_counts {
            if let Some(tbl) = self.tables.get_mut(&name) {
                let mut next = Vec::with_capacity(1 + tbl.levels.len() - count);
                if let Some(reader) = sections.get(&name) {
                    next.push(Arc::clone(reader));
                }
                next.extend(tbl.levels.drain(count..));
                tbl.levels = next;
                tbl.metrics
                    .compactions
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        for &old_id in &old_pack_ids {
            self.opened_packs.remove(&old_id);
        }
        self.opened_packs.insert(pack_id, sections);
        self.manifest.packs.drain(..merge_packs);
        if !table_names.is_empty() {
            self.manifest.packs.insert(
                0,
                PackRef {
                    id: pack_id,
                    bytes,
                    tables: table_names,
                },
            );
        } else {
            let _ = fs::remove_file(&path);
        }
        let obsolete: Vec<PathBuf> = old_pack_ids
            .into_iter()
            .map(|id| pack_path(dir, id))
            .collect();
        let op = SstOp {
            table: format!("pack-{pack_id:06}"),
            op: "compact",
            levels: self.manifest.packs.len(),
            bytes,
            ns: t0.elapsed().as_nanos() as u64,
        };
        Ok((obsolete, Some(op)))
    }

    fn flush_dirty(&mut self, dir: &Path, limit: Option<usize>) -> io::Result<Vec<SstOp>> {
        let mut total_mem = limit.map_or(0, |_| self.memtable_bytes());
        if limit.is_some_and(|lim| total_mem <= lim) {
            return Ok(Vec::new());
        }
        let mut dirty: Vec<(String, usize)> = self
            .tables
            .iter()
            .filter(|(_, t)| !t.mem.is_empty())
            .map(|(n, t)| (n.clone(), t.mem_bytes()))
            .collect();
        if limit.is_some() {
            dirty.sort_by_key(|(_, bytes)| Reverse(*bytes));
        }
        let target = limit.map(|lim| lim / 4);
        let mut names = Vec::new();
        for (name, bytes) in dirty {
            if target.is_some_and(|tgt| total_mem <= tgt) {
                break;
            }
            total_mem = total_mem.saturating_sub(bytes);
            names.push(name);
        }
        Ok(self.flush_pack(dir, &names)?.into_iter().collect())
    }

    pub fn flush_all(&mut self) -> io::Result<Vec<SstOp>> {
        let Some(dir) = self.dir.clone() else {
            return Ok(Vec::new());
        };
        let mut ops = self.flush_dirty(&dir, None)?;
        let (obsolete, compact_op) = self.compact_packs(&dir)?;
        if let Some(op) = compact_op {
            ops.push(op);
        }
        let t0 = Instant::now();
        let bytes = self.manifest.write_atomic(&dir)?;
        ops.push(SstOp {
            table: MANIFEST_FILE.to_owned(),
            op: "manifest",
            levels: self.manifest.packs.len(),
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
        self.flush_dirty(&dir, Some(self.budget.share(10)))
    }

    pub fn release_for_export(&mut self) {
        self.tables.retain(|name, _| name == "kv");
        self.opened_packs.clear();
        self.hot.clear();
        self.cache.clear_clean();
    }
}
