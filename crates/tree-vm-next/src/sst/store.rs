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
use crate::sst::segment::{SstReader, SstWriter, decode_entry, from_bytes, invalid, to_bytes};
use crate::sst::table::LsmTable;

const MANIFEST_MAGIC: [u8; 8] = *b"TVMMAN12";
const MANIFEST_FILE: &str = "MANIFEST";
const MAX_SEGMENTS_BEFORE_COMPACT: usize = 16;

fn sst_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("sst-{id:06}.sst"))
}

fn take_id(next_id: &mut u64) -> u64 {
    let id = *next_id;
    *next_id += 1;
    id
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SstRef {
    pub id: u64,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub tag: u64,
    pub next_sst_id: u64,
    pub segments: Vec<SstRef>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            tag: 0,
            next_sst_id: 1,
            segments: Vec::new(),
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
    table: LsmTable,
    prefix_filter: Option<(u8, u16)>,
}

impl Store {
    fn with_dir(
        dir: Option<PathBuf>,
        manifest: Manifest,
        budget: MemoryBudget,
    ) -> io::Result<Self> {
        let hot = Arc::new(HotCache::new(budget.share(50)));
        let mut levels = Vec::with_capacity(manifest.segments.len());
        if let Some(dir) = &dir {
            for seg in &manifest.segments {
                levels.push(SstReader::open(
                    &sst_path(dir, seg.id),
                    seg.id,
                    Arc::clone(&hot),
                )?);
            }
        }
        Ok(Self {
            dir,
            manifest,
            budget,
            hot,
            table: LsmTable::new(levels),
            prefix_filter: None,
        })
    }

    pub fn in_memory(budget: MemoryBudget) -> Self {
        Self {
            dir: None,
            manifest: Manifest::default(),
            budget,
            hot: Arc::new(HotCache::new(budget.share(50))),
            table: LsmTable::new(Vec::new()),
            prefix_filter: None,
        }
    }

    pub fn set_prefix_filter(&mut self, tag: u8, len: u16) {
        self.prefix_filter = Some((tag, len));
    }

    pub fn manifest_path(dir: &Path) -> PathBuf {
        dir.join(MANIFEST_FILE)
    }

    pub fn exists(dir: &Path) -> bool {
        Self::manifest_path(dir).is_file()
    }

    pub fn clone_dir(src: &Path, dst: &Path) -> io::Result<()> {
        fs::create_dir_all(dst)?;
        if !Self::exists(src) {
            return Ok(());
        }
        for entry in fs::read_dir(src)? {
            let path = entry?.path();
            let Some(name) = path.file_name() else {
                continue;
            };
            let target = dst.join(name);
            if path.extension().and_then(|s| s.to_str()) == Some("sst") {
                if fs::hard_link(&path, &target).is_err() {
                    fs::copy(&path, &target)?;
                }
            } else if name == MANIFEST_FILE {
                fs::copy(&path, &target)?;
            }
        }
        Ok(())
    }

    pub fn open_or_create(dir: &Path, budget: MemoryBudget) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let manifest = if Self::exists(dir) {
            Self::read_manifest(dir)?
        } else {
            Manifest::default()
        };
        Self::with_dir(Some(dir.to_path_buf()), manifest, budget)
    }

    pub fn create_fresh(dir: &Path, budget: MemoryBudget) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
            let ext = path.extension().and_then(|s| s.to_str());
            if ext == Some("sst") || name == MANIFEST_FILE {
                let _ = fs::remove_file(path);
            }
        }
        Self::with_dir(Some(dir.to_path_buf()), Manifest::default(), budget)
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
        key: &[u8],
    ) -> io::Result<Option<Vec<u8>>> {
        let cache = Arc::new(HotCache::new(64 * 1024));
        for seg in &manifest.segments {
            let reader = SstReader::open(&sst_path(dir, seg.id), seg.id, Arc::clone(&cache))?;
            if let Some(val) = reader.get_with(key, |raw| decode_entry(raw).map(<[u8]>::to_vec))? {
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

    pub fn table(&self) -> &LsmTable {
        &self.table
    }

    pub fn table_mut(&mut self) -> &mut LsmTable {
        &mut self.table
    }

    pub fn set_profiling(&mut self, on: bool) {
        self.hot.set_profiling(on);
        self.table.set_profiling(on);
    }

    pub fn table_stats(&self) -> Vec<TableStats> {
        vec![self.table.stats()]
    }

    pub fn memtable_bytes(&self) -> usize {
        self.table.mem_bytes()
    }

    pub fn sst_levels(&self) -> BTreeMap<String, usize> {
        BTreeMap::from([("kv".to_owned(), self.table.level_count())])
    }

    fn flush_mem(&mut self, dir: &Path) -> io::Result<Option<SstOp>> {
        if self.table.is_mem_empty() {
            return Ok(None);
        }
        let t0 = Instant::now();
        let id = take_id(&mut self.manifest.next_sst_id);
        let path = sst_path(dir, id);
        let mut writer = SstWriter::create(&path, self.prefix_filter)?;
        self.table.write_segment(&mut writer, 0..0, true, false)?;
        let bytes = writer.finish()?;
        let reader = SstReader::open(&path, id, Arc::clone(&self.hot))?;
        self.table.commit_flush(reader);
        self.manifest.segments.insert(0, SstRef { id, bytes });
        Ok(Some(SstOp {
            table: format!("sst-{id:06}"),
            op: "flush",
            levels: self.manifest.segments.len(),
            bytes,
            ns: t0.elapsed().as_nanos() as u64,
        }))
    }

    fn compact_segments(
        &mut self,
        dir: &Path,
        max_levels: usize,
    ) -> io::Result<(Vec<PathBuf>, Option<SstOp>)> {
        let seg_count = self.manifest.segments.len();
        if seg_count <= max_levels {
            return Ok((Vec::new(), None));
        }
        let t0 = Instant::now();
        let need = seg_count - max_levels + 1;
        let mut start = 0usize;
        let mut best_bytes = u64::MAX;
        for s in 0..=seg_count - need {
            let bytes: u64 = self.manifest.segments[s..s + need]
                .iter()
                .map(|seg| seg.bytes)
                .sum();
            if bytes < best_bytes {
                best_bytes = bytes;
                start = s;
            }
        }
        let end = start + need;
        let drop_tombstones = end == seg_count;
        let old_ids: Vec<u64> = self.manifest.segments[start..end]
            .iter()
            .map(|s| s.id)
            .collect();
        let id = take_id(&mut self.manifest.next_sst_id);
        let path = sst_path(dir, id);
        let mut writer = SstWriter::create(&path, self.prefix_filter)?;
        let has_entries =
            self.table
                .write_segment(&mut writer, start..end, false, drop_tombstones)?;
        let bytes = if has_entries {
            let bytes = writer.finish()?;
            let reader = SstReader::open(&path, id, Arc::clone(&self.hot))?;
            self.table.commit_compaction(start..end, Some(reader));
            self.manifest
                .segments
                .splice(start..end, [SstRef { id, bytes }]);
            bytes
        } else {
            drop(writer);
            let _ = fs::remove_file(&path);
            self.table.commit_compaction(start..end, None);
            self.manifest.segments.drain(start..end);
            0
        };
        let obsolete: Vec<PathBuf> = old_ids.into_iter().map(|old| sst_path(dir, old)).collect();
        let op = SstOp {
            table: format!("sst-{id:06}"),
            op: "compact",
            levels: self.manifest.segments.len(),
            bytes,
            ns: t0.elapsed().as_nanos() as u64,
        };
        Ok((obsolete, Some(op)))
    }

    pub fn flush_all(&mut self) -> io::Result<Vec<SstOp>> {
        let Some(dir) = self.dir.clone() else {
            return Ok(Vec::new());
        };
        let mut ops: Vec<SstOp> = self.flush_mem(&dir)?.into_iter().collect();
        let (obsolete, compact_op) = self.compact_segments(&dir, MAX_SEGMENTS_BEFORE_COMPACT)?;
        if let Some(op) = compact_op {
            ops.push(op);
        }
        let t0 = Instant::now();
        let bytes = self.manifest.write_atomic(&dir)?;
        ops.push(SstOp {
            table: MANIFEST_FILE.to_owned(),
            op: "manifest",
            levels: self.manifest.segments.len(),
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
        if self.table.mem_bytes() <= self.budget.share(15) {
            return Ok(Vec::new());
        }
        let mut ops: Vec<SstOp> = self.flush_mem(&dir)?.into_iter().collect();
        if self.manifest.segments.len() > MAX_SEGMENTS_BEFORE_COMPACT {
            let (obsolete, compact_op) =
                self.compact_segments(&dir, MAX_SEGMENTS_BEFORE_COMPACT - 4)?;
            if let Some(op) = compact_op {
                ops.push(op);
            }
            if !obsolete.is_empty() {
                self.manifest.write_atomic(&dir)?;
                for path in obsolete {
                    let _ = fs::remove_file(path);
                }
            }
        }
        Ok(ops)
    }

    pub fn release_for_export(&mut self) {
        self.hot.clear();
    }
}
