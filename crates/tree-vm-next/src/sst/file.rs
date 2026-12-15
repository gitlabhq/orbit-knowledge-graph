use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use twox_hash::XxHash64;
use xorf::{BinaryFuse8, BinaryFuse8Ref, DmaSerializable, Filter, FilterRef};

const MAGIC: [u8; 8] = *b"TVMSST03";
const FOOTER_LEN: usize = 12;
const HASH_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

pub type BlockEntry = (Box<[u8]>, Box<[u8]>);
pub type Block = Arc<[BlockEntry]>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FilterKind {
    #[default]
    None,
    Xor8,
    PrefixBloom(usize),
}

impl FilterKind {
    fn slice(self, key: &[u8]) -> Option<&[u8]> {
        match self {
            Self::None => None,
            Self::Xor8 => Some(key),
            Self::PrefixBloom(n) => Some(&key[..key.len().min(n)]),
        }
    }

    pub fn build(self, keys: &[&[u8]]) -> Vec<u8> {
        let hashes = keys
            .iter()
            .filter_map(|&k| self.slice(k).map(|s| XxHash64::oneshot(HASH_SEED, s)))
            .collect();
        build_fuse8(hashes)
    }

    pub fn may_contain(self, filter: &[u8], key: &[u8]) -> bool {
        self.slice(key).is_none_or(|s| fuse8_has(filter, s))
    }

    pub fn may_contain_prefix(self, filter: &[u8], prefix: &[u8]) -> bool {
        match self {
            Self::PrefixBloom(n) => {
                !filter.is_empty() && (prefix.len() < n || fuse8_has(filter, &prefix[..n]))
            }
            _ => true,
        }
    }
}

fn build_fuse8(mut hashes: Vec<u64>) -> Vec<u8> {
    if hashes.is_empty() {
        return Vec::new();
    }
    hashes.sort_unstable();
    hashes.dedup();
    let Ok(fuse) = BinaryFuse8::try_from(hashes.as_slice()) else {
        return vec![2];
    };
    let fp = fuse.dma_fingerprints();
    let header = 1 + BinaryFuse8::DESCRIPTOR_LEN;
    let mut out = vec![0u8; header + fp.len()];
    out[0] = 1;
    fuse.dma_copy_descriptor_to(&mut out[1..header]);
    out[header..].copy_from_slice(fp);
    out
}

fn fuse8_has(filter: &[u8], slice: &[u8]) -> bool {
    match filter.first().copied() {
        None => false,
        Some(1) if filter.len() > 1 + BinaryFuse8::DESCRIPTOR_LEN => {
            let (desc, fp) = filter[1..].split_at(BinaryFuse8::DESCRIPTOR_LEN);
            BinaryFuse8Ref::from_dma(desc, fp).contains(&XxHash64::oneshot(HASH_SEED, slice))
        }
        Some(_) => true,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableProfile {
    pub block_bytes: usize,
    pub filter: FilterKind,
}

impl Default for TableProfile {
    fn default() -> Self {
        Self {
            block_bytes: 32 * 1024,
            filter: FilterKind::Xor8,
        }
    }
}

impl TableProfile {
    pub fn prefix(bytes: usize) -> Self {
        Self {
            filter: FilterKind::PrefixBloom(bytes),
            ..Self::default()
        }
    }
}

pub(crate) fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

pub fn prefix_upper_bound(prefix: &[u8]) -> Option<SmallVec<[u8; 32]>> {
    let mut end: SmallVec<[u8; 32]> = SmallVec::from_slice(prefix);
    while let Some(last) = end.last_mut() {
        if *last < u8::MAX {
            *last += 1;
            return Some(end);
        }
        end.pop();
    }
    None
}

#[derive(Default)]
struct CacheState {
    current: FxHashMap<(u64, u32), Block>,
    previous: FxHashMap<(u64, u32), Block>,
    cur_bytes: usize,
    prev_bytes: usize,
}

pub struct BlockCache {
    budget: usize,
    state: RwLock<CacheState>,
}

impl BlockCache {
    pub fn new(budget: usize) -> Self {
        Self {
            budget,
            state: RwLock::default(),
        }
    }

    pub fn get(&self, sst_id: u64, block_no: u32) -> Option<Block> {
        let guard = self.state.read().expect("cache");
        guard
            .current
            .get(&(sst_id, block_no))
            .or_else(|| guard.previous.get(&(sst_id, block_no)))
            .cloned()
    }

    pub fn insert(&self, sst_id: u64, block_no: u32, block: Block) {
        let half = self.budget / 2;
        let len: usize = block.iter().map(|(k, v)| k.len() + v.len() + 32).sum();
        if half == 0 || len > half {
            return;
        }
        let mut guard = self.state.write().expect("cache");
        if guard.current.contains_key(&(sst_id, block_no)) {
            return;
        }
        if guard.cur_bytes + len > half {
            guard.previous = std::mem::take(&mut guard.current);
            guard.prev_bytes = std::mem::take(&mut guard.cur_bytes);
        }
        guard.current.insert((sst_id, block_no), block);
        guard.cur_bytes += len;
    }

    pub fn bytes(&self) -> usize {
        let guard = self.state.read().expect("cache");
        guard.cur_bytes + guard.prev_bytes
    }

    pub fn budget(&self) -> usize {
        self.budget
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Trailer {
    filter_kind: FilterKind,
    entry_count: u64,
    max_key: Vec<u8>,
    filter_bytes: Vec<u8>,
    blocks: Vec<(Vec<u8>, u64, u32)>,
}

pub struct SstWriter {
    writer: BufWriter<File>,
    block_bytes: usize,
    offset: u64,
    entries: Vec<BlockEntry>,
    pending_bytes: usize,
    hashes: Vec<u64>,
    trailer: Trailer,
}

impl SstWriter {
    pub fn create(path: &Path, profile: TableProfile) -> io::Result<Self> {
        if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        Ok(Self {
            writer: BufWriter::new(File::create(path)?),
            block_bytes: profile.block_bytes,
            offset: 0,
            entries: Vec::new(),
            pending_bytes: 0,
            hashes: Vec::new(),
            trailer: Trailer {
                filter_kind: profile.filter,
                ..Default::default()
            },
        })
    }

    pub fn add(&mut self, key: &[u8], val: &[u8]) -> io::Result<()> {
        if self.trailer.entry_count > 0 && key <= self.trailer.max_key.as_slice() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "keys must be sorted",
            ));
        }
        self.trailer.max_key.clear();
        self.trailer.max_key.extend_from_slice(key);
        self.trailer.entry_count += 1;
        if let Some(slice) = self.trailer.filter_kind.slice(key) {
            let h = XxHash64::oneshot(HASH_SEED, slice);
            if self.hashes.last() != Some(&h) {
                self.hashes.push(h);
            }
        }
        self.entries.push((Box::from(key), Box::from(val)));
        self.pending_bytes += key.len() + val.len() + 8;
        if self.pending_bytes >= self.block_bytes {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> io::Result<()> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let first_key = self.entries[0].0.to_vec();
        let raw = postcard::to_allocvec(&self.entries).map_err(|e| invalid(e.to_string()))?;
        let comp = lz4_flex::compress_prepend_size(&raw);
        let len = u32::try_from(comp.len()).map_err(|_| invalid("block exceeds u32"))?;
        self.writer.write_all(&comp)?;
        self.trailer.blocks.push((first_key, self.offset, len));
        self.offset += u64::from(len);
        self.entries.clear();
        self.pending_bytes = 0;
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<()> {
        self.flush_block()?;
        self.trailer.filter_bytes = build_fuse8(self.hashes);
        let bytes = postcard::to_allocvec(&self.trailer).map_err(|e| invalid(e.to_string()))?;
        let len = u32::try_from(bytes.len()).map_err(|_| invalid("trailer exceeds u32"))?;
        self.writer.write_all(&bytes)?;
        self.writer.write_all(&len.to_le_bytes())?;
        self.writer.write_all(&MAGIC)?;
        self.writer.flush()
    }
}

pub struct SstReader {
    id: u64,
    path: PathBuf,
    file: File,
    pub(crate) file_bytes: u64,
    cache: Arc<BlockCache>,
    trailer: Trailer,
}

impl SstReader {
    pub fn open(path: &Path, id: u64, cache: Arc<BlockCache>) -> io::Result<Arc<Self>> {
        let file = File::open(path)?;
        let file_bytes = file.metadata()?.len();
        if file_bytes < FOOTER_LEN as u64 {
            return Err(invalid("sst shorter than footer"));
        }
        let mut footer = [0u8; FOOTER_LEN];
        file.read_exact_at(&mut footer, file_bytes - FOOTER_LEN as u64)?;
        let len = u32::from_le_bytes(footer[0..4].try_into().expect("len")) as u64;
        if footer[4..12] != MAGIC || len + FOOTER_LEN as u64 > file_bytes {
            return Err(invalid("corrupt sst footer"));
        }
        let mut buf = vec![0u8; len as usize];
        file.read_exact_at(&mut buf, file_bytes - FOOTER_LEN as u64 - len)?;
        let trailer = postcard::from_bytes(&buf).map_err(|e| invalid(e.to_string()))?;
        Ok(Arc::new(Self {
            id,
            path: path.to_path_buf(),
            file,
            file_bytes,
            cache,
            trailer,
        }))
    }

    fn read_block(&self, block_no: usize) -> io::Result<Block> {
        if let Some(hit) = self.cache.get(self.id, block_no as u32) {
            return Ok(hit);
        }
        let (_, off, len) = self.trailer.blocks[block_no];
        let mut raw = vec![0u8; len as usize];
        self.file.read_exact_at(&mut raw, off)?;
        let decoded =
            lz4_flex::decompress_size_prepended(&raw).map_err(|e| invalid(e.to_string()))?;
        let entries: Vec<BlockEntry> =
            postcard::from_bytes(&decoded).map_err(|e| invalid(e.to_string()))?;
        let block: Block = Arc::from(entries);
        self.cache
            .insert(self.id, block_no as u32, Arc::clone(&block));
        Ok(block)
    }

    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.get_with(key, <[u8]>::to_vec)
    }

    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> io::Result<Option<R>> {
        let t = &self.trailer;
        if t.entry_count == 0
            || key < self.min_key()
            || key > t.max_key.as_slice()
            || !t.filter_kind.may_contain(&t.filter_bytes, key)
        {
            return Ok(None);
        }
        let pos = t
            .blocks
            .partition_point(|(first, _, _)| first.as_slice() <= key);
        if pos == 0 {
            return Ok(None);
        }
        let block = self.read_block(pos - 1)?;
        Ok(block
            .binary_search_by(|(k, _)| k.as_ref().cmp(key))
            .ok()
            .map(|i| f(&block[i].1)))
    }

    pub fn scan(self: &Arc<Self>, start: Option<&[u8]>, end: Option<&[u8]>) -> io::Result<SstIter> {
        let t = &self.trailer;
        let skip_prefix = matches!(
            (start, end, t.filter_kind),
            (Some(s), Some(e), FilterKind::PrefixBloom(n))
                if n > 0
                    && s.len() >= n
                    && prefix_upper_bound(&s[..n]).is_none_or(|succ| e <= succ.as_slice())
                    && !t.filter_kind.may_contain_prefix(&t.filter_bytes, &s[..n])
        );
        let empty = t.entry_count == 0
            || skip_prefix
            || start.is_some_and(|s| s > t.max_key.as_slice())
            || end.is_some_and(|e| e <= self.min_key())
            || matches!((start, end), (Some(s), Some(e)) if s >= e);
        let next_block = if empty {
            t.blocks.len()
        } else {
            start.map_or(0, |s| {
                t.blocks
                    .partition_point(|(first, _, _)| first.as_slice() <= s)
                    .saturating_sub(1)
            })
        };
        Ok(SstIter {
            reader: Arc::clone(self),
            start: start.map(<[u8]>::to_vec),
            end: end.map(<[u8]>::to_vec),
            next_block,
            cur_block: Arc::from([]),
            pos: 0,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn entry_count(&self) -> u64 {
        self.trailer.entry_count
    }

    pub fn min_key(&self) -> &[u8] {
        self.trailer.blocks.first().map_or(&[], |(k, _, _)| k)
    }

    pub fn max_key(&self) -> &[u8] {
        &self.trailer.max_key
    }
}

pub struct SstIter {
    reader: Arc<SstReader>,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    next_block: usize,
    cur_block: Block,
    pos: usize,
}

impl Iterator for SstIter {
    type Item = io::Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.pos >= self.cur_block.len() {
            let blocks = &self.reader.trailer.blocks;
            if self.next_block >= blocks.len()
                || self
                    .end
                    .as_deref()
                    .is_some_and(|e| blocks[self.next_block].0.as_slice() >= e)
            {
                return None;
            }
            let block = match self.reader.read_block(self.next_block) {
                Ok(block) => block,
                Err(err) => {
                    self.next_block = blocks.len();
                    return Some(Err(err));
                }
            };
            self.next_block += 1;
            self.pos = self.start.take().map_or(0, |s| {
                block.partition_point(|(k, _)| k.as_ref() < s.as_slice())
            });
            self.cur_block = block;
        }
        let (key, val) = &self.cur_block[self.pos];
        self.pos += 1;
        if self.end.as_deref().is_some_and(|e| key.as_ref() >= e) {
            self.next_block = self.reader.trailer.blocks.len();
            self.pos = self.cur_block.len();
            return None;
        }
        Some(Ok((key.to_vec(), val.to_vec())))
    }
}
