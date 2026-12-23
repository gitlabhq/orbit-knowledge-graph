use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use quick_cache::sync::Cache as QuickCache;
use quick_cache::{OptionsBuilder, Weighter};
use rayon::prelude::*;
use rustc_hash::FxBuildHasher;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use smallvec::SmallVec;
use twox_hash::XxHash64;
use xorf::{BinaryFuse8, BinaryFuse8Ref, DmaSerializable, Filter, FilterRef};

use crate::sst::budget::CacheSnapshot;

const PACK_MAGIC: [u8; 8] = *b"TVMPK002";
const FOOTER_LEN: usize = 20;
const HASH_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const WRITER_BUF_BYTES: usize = 1 << 20;
const BLOCK_BATCH: usize = 64;
const MAX_BLOCK_BYTES: usize = 128 << 20;

pub struct PreadIo {
    file: File,
    len: u64,
}

impl PreadIo {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Self { file, len })
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        file_read_exact_at(&self.file, buf, offset)
    }

    fn len(&self) -> u64 {
        self.len
    }
}

#[cfg(unix)]
fn file_read_exact_at(file: &File, bytes: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, bytes, offset)
}

#[cfg(windows)]
fn file_read_exact_at(file: &File, mut bytes: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !bytes.is_empty() {
        match file.seek_read(bytes, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => {
                bytes = &mut bytes[read..];
                offset += read as u64;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[derive(Default)]
pub struct FlatBlock {
    data: Box<[u8]>,
    offs: Box<[(u32, u32)]>,
}

impl FlatBlock {
    #[inline]
    fn len(&self) -> usize {
        self.offs.len()
    }

    #[inline]
    fn partition_point(&self, key: &[u8]) -> usize {
        let (mut lo, mut hi) = (0usize, self.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.key(mid) < key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    #[inline]
    fn key(&self, i: usize) -> &[u8] {
        let (ks, vs) = self.offs[i];
        &self.data[ks as usize..vs as usize]
    }

    #[inline]
    fn val(&self, i: usize) -> &[u8] {
        let (_, vs) = self.offs[i];
        let ve = self
            .offs
            .get(i + 1)
            .map_or(self.data.len(), |&(nks, _)| nks as usize - 8);
        &self.data[vs as usize..ve]
    }

    #[inline]
    fn approx_bytes(&self) -> usize {
        self.data.len() + self.offs.len() * std::mem::size_of::<(u32, u32)>() + 64
    }

    fn decode(raw: Vec<u8>) -> io::Result<Self> {
        if raw.len() < 4 {
            return Err(invalid("short block"));
        }
        let n = u32::from_le_bytes(raw[0..4].try_into().expect("n")) as usize;
        if n > (raw.len() - 4) / 8 {
            return Err(invalid("block entry count exceeds buffer"));
        }
        let mut offs = Vec::with_capacity(n);
        let mut p = 4usize;
        for _ in 0..n {
            if p + 8 > raw.len() {
                return Err(invalid("truncated block header"));
            }
            let kl = u32::from_le_bytes(raw[p..p + 4].try_into().expect("kl")) as usize;
            let vl = u32::from_le_bytes(raw[p + 4..p + 8].try_into().expect("vl")) as usize;
            let ks = p + 8;
            let Some(vs) = ks.checked_add(kl) else {
                return Err(invalid("block key offset overflow"));
            };
            let Some(ve) = vs.checked_add(vl) else {
                return Err(invalid("block value offset overflow"));
            };
            if ve > raw.len() {
                return Err(invalid("truncated block entry"));
            }
            let (Ok(ks_u32), Ok(vs_u32)) = (u32::try_from(ks), u32::try_from(vs)) else {
                return Err(invalid("block offset exceeds u32"));
            };
            offs.push((ks_u32, vs_u32));
            p = ve;
        }
        if p != raw.len() {
            return Err(invalid("trailing block bytes"));
        }
        Ok(Self {
            data: raw.into_boxed_slice(),
            offs: offs.into_boxed_slice(),
        })
    }
}

pub type Block = Arc<FlatBlock>;

#[derive(Clone, Default)]
struct BlockWeighter;

impl Weighter<(u64, u32), (Block, usize)> for BlockWeighter {
    #[inline]
    fn weight(&self, _: &(u64, u32), val: &(Block, usize)) -> u64 {
        val.1 as u64
    }
}

pub struct BlockCache {
    inner: QuickCache<(u64, u32), (Block, usize), BlockWeighter, FxBuildHasher>,
    budget: usize,
    stats: [AtomicU64; 3],
    profiling: AtomicBool,
}

impl BlockCache {
    pub fn new(budget: usize) -> Self {
        let shards = (budget / (32 * 1024))
            .clamp(1, 16)
            .next_power_of_two()
            .min(16);
        let cap = (budget - budget % shards).max(budget.min(shards)).max(1) as u64;
        let opts = OptionsBuilder::new()
            .shards(shards)
            .weight_capacity(cap)
            .estimated_items_capacity(shards * 32)
            .ghost_allocation(0.25)
            .build()
            .expect("block cache options");
        Self {
            inner: QuickCache::with_options(opts, BlockWeighter, FxBuildHasher, Default::default()),
            budget,
            stats: Default::default(),
            profiling: AtomicBool::new(false),
        }
    }

    #[inline]
    fn bump(&self, idx: usize) {
        if self.profiling.load(Ordering::Relaxed) {
            self.stats[idx].fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn set_profiling(&self, on: bool) {
        self.profiling.store(on, Ordering::Relaxed);
    }

    pub fn snapshot(&self, name: &'static str) -> CacheSnapshot {
        CacheSnapshot {
            name,
            hits: self.stats[0].load(Ordering::Relaxed),
            misses: self.stats[1].load(Ordering::Relaxed),
            inserts: self.stats[2].load(Ordering::Relaxed),
            gated: 0,
            live_bytes: self.bytes(),
            budget_bytes: self.budget,
        }
    }

    #[inline]
    pub fn get(&self, key: (u64, u32)) -> Option<Block> {
        let hit = self.inner.get(&key).map(|(b, _)| b);
        self.bump(usize::from(hit.is_none()));
        hit
    }

    #[inline]
    pub fn insert_clean(&self, key: (u64, u32), block: Block, bytes: usize) {
        let bytes = bytes.max(1);
        if self.budget == 0 || bytes > self.budget {
            return;
        }
        self.inner.insert(key, (block, bytes));
        self.bump(2);
    }

    pub fn clear_clean(&self) {
        self.inner.clear();
    }

    pub fn bytes(&self) -> usize {
        self.inner.weight() as usize
    }

    pub fn count(&self) -> usize {
        self.inner.len()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FilterKind {
    #[default]
    Xor8,
    PrefixBloom(usize),
    None,
}

impl FilterKind {
    fn slice(self, key: &[u8]) -> &[u8] {
        match self {
            Self::Xor8 | Self::None => key,
            Self::PrefixBloom(n) => &key[..key.len().min(n)],
        }
    }

    pub fn may_contain(self, filter: &[u8], key: &[u8]) -> bool {
        match self {
            Self::None => true,
            Self::Xor8 | Self::PrefixBloom(_) => fuse8_has(filter, self.slice(key)),
        }
    }

    pub fn may_contain_prefix(self, filter: &[u8], prefix: &[u8]) -> bool {
        match self {
            Self::PrefixBloom(n) => {
                !filter.is_empty() && (prefix.len() < n || fuse8_has(filter, &prefix[..n]))
            }
            Self::Xor8 | Self::None => true,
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

pub fn to_bytes<T: Serialize + ?Sized>(val: &T) -> Vec<u8> {
    postcard::to_allocvec(val).expect("postcard encode")
}

pub fn from_bytes<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    postcard::from_bytes(bytes).map_err(|err| invalid(err.to_string()))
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

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Trailer {
    pub filter_kind: FilterKind,
    pub entry_count: u64,
    pub max_key: Vec<u8>,
    pub filter_bytes: Vec<u8>,
    pub blocks: Vec<(Vec<u8>, u64, u32)>,
}

impl Trailer {
    pub fn approx_bytes(&self) -> usize {
        self.max_key.len()
            + self.filter_bytes.len()
            + self
                .blocks
                .iter()
                .map(|(k, _, _)| k.len() + 32)
                .sum::<usize>()
            + 128
    }
}

#[derive(Default, Serialize, Deserialize)]
struct PackFooter {
    sections: BTreeMap<String, Trailer>,
}

fn encode_block((first_key, mut raw, count): (Vec<u8>, Vec<u8>, u32)) -> (Vec<u8>, Vec<u8>) {
    raw[0..4].copy_from_slice(&count.to_le_bytes());
    (first_key, lz4_flex::compress_prepend_size(&raw))
}

struct SectionBuild {
    name: String,
    block_bytes: usize,
    cur_first: Vec<u8>,
    cur_buf: Vec<u8>,
    cur_count: u32,
    pending_blocks: Vec<(Vec<u8>, Vec<u8>, u32)>,
    hashes: Vec<u64>,
    trailer: Trailer,
}

impl SectionBuild {
    fn new(name: String, profile: TableProfile) -> Self {
        Self {
            name,
            block_bytes: profile.block_bytes,
            cur_first: Vec::new(),
            cur_buf: Vec::new(),
            cur_count: 0,
            pending_blocks: Vec::new(),
            hashes: Vec::new(),
            trailer: Trailer {
                filter_kind: profile.filter,
                ..Default::default()
            },
        }
    }

    fn push_cur_block(&mut self) {
        let blk = (
            std::mem::take(&mut self.cur_first),
            std::mem::take(&mut self.cur_buf),
            std::mem::replace(&mut self.cur_count, 0),
        );
        self.pending_blocks.push(blk);
    }
}

pub struct PackWriter {
    writer: BufWriter<File>,
    offset: u64,
    active: Option<SectionBuild>,
    sections: BTreeMap<String, Trailer>,
}

impl PackWriter {
    pub fn create(path: &Path) -> io::Result<Self> {
        if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        Ok(Self {
            writer: BufWriter::with_capacity(WRITER_BUF_BYTES, File::create(path)?),
            offset: 0,
            active: None,
            sections: BTreeMap::new(),
        })
    }

    pub fn begin_section(
        &mut self,
        name: impl Into<String>,
        profile: TableProfile,
    ) -> io::Result<()> {
        if self.active.is_some() {
            self.end_section()?;
        }
        self.active = Some(SectionBuild::new(name.into(), profile));
        Ok(())
    }

    pub fn add(&mut self, key: &[u8], val: &[u8]) -> io::Result<()> {
        let sec = self
            .active
            .as_mut()
            .ok_or_else(|| invalid("no active pack section"))?;
        if sec.trailer.entry_count > 0 && key <= sec.trailer.max_key.as_slice() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "keys must be sorted",
            ));
        }
        sec.trailer.max_key.clear();
        sec.trailer.max_key.extend_from_slice(key);
        sec.trailer.entry_count += 1;
        if sec.trailer.filter_kind != FilterKind::None {
            let h = XxHash64::oneshot(HASH_SEED, sec.trailer.filter_kind.slice(key));
            if sec.hashes.last() != Some(&h) {
                sec.hashes.push(h);
            }
        }
        if sec.cur_count == 0 {
            sec.cur_first.clear();
            sec.cur_first.extend_from_slice(key);
            sec.cur_buf.resize(4, 0);
        }
        let kl = u32::try_from(key.len()).map_err(|_| invalid("key exceeds u32"))?;
        let vl = u32::try_from(val.len()).map_err(|_| invalid("val exceeds u32"))?;
        sec.cur_buf.extend_from_slice(&kl.to_le_bytes());
        sec.cur_buf.extend_from_slice(&vl.to_le_bytes());
        sec.cur_buf.extend_from_slice(key);
        sec.cur_buf.extend_from_slice(val);
        sec.cur_count += 1;
        if sec.cur_buf.len() >= sec.block_bytes {
            sec.push_cur_block();
            if sec.pending_blocks.len() >= BLOCK_BATCH {
                self.drain_active_blocks()?;
            }
        }
        Ok(())
    }

    fn drain_active_blocks(&mut self) -> io::Result<()> {
        let sec = self
            .active
            .as_mut()
            .ok_or_else(|| invalid("no active pack section"))?;
        if sec.pending_blocks.is_empty() {
            return Ok(());
        }
        let encoded: Vec<(Vec<u8>, Vec<u8>)> = if sec.pending_blocks.len() == 1 {
            vec![encode_block(sec.pending_blocks.pop().expect("block"))]
        } else {
            sec.pending_blocks.par_drain(..).map(encode_block).collect()
        };
        for (first_key, payload) in encoded {
            let len = u32::try_from(payload.len()).map_err(|_| invalid("block exceeds u32"))?;
            self.writer.write_all(&payload)?;
            sec.trailer.blocks.push((first_key, self.offset, len));
            self.offset += u64::from(len);
        }
        Ok(())
    }

    pub fn end_section(&mut self) -> io::Result<bool> {
        let Some(mut sec) = self.active.take() else {
            return Ok(false);
        };
        if sec.cur_count > 0 {
            sec.push_cur_block();
        }
        let has_entries = sec.trailer.entry_count > 0;
        self.active = Some(sec);
        self.drain_active_blocks()?;
        let mut sec = self.active.take().expect("active");
        if has_entries {
            if sec.trailer.filter_kind != FilterKind::None {
                sec.trailer.filter_bytes = build_fuse8(sec.hashes);
            }
            self.sections.insert(sec.name, sec.trailer);
        }
        Ok(has_entries)
    }

    pub fn finish(mut self) -> io::Result<(u64, Vec<String>)> {
        if self.active.is_some() {
            self.end_section()?;
        }
        let names: Vec<String> = self.sections.keys().cloned().collect();
        let footer = PackFooter {
            sections: self.sections,
        };
        let bytes = to_bytes(&footer);
        let len = u32::try_from(bytes.len()).map_err(|_| invalid("footer exceeds u32"))?;
        let checksum = XxHash64::oneshot(0, &bytes);
        self.writer.write_all(&bytes)?;
        self.writer.write_all(&len.to_le_bytes())?;
        self.writer.write_all(&checksum.to_le_bytes())?;
        self.writer.write_all(&PACK_MAGIC)?;
        self.writer.flush()?;
        let total = self.offset + bytes.len() as u64 + FOOTER_LEN as u64;
        Ok((total, names))
    }
}

pub struct SstReader {
    id: u64,
    cache_id: u64,
    io: Arc<PreadIo>,
    file_bytes: u64,
    cache: Arc<BlockCache>,
    trailer: Trailer,
}

fn read_pack_footer(io: &PreadIo) -> io::Result<PackFooter> {
    let file_bytes = io.len();
    if file_bytes < FOOTER_LEN as u64 {
        return Err(invalid("pack shorter than footer"));
    }
    let mut footer = [0u8; FOOTER_LEN];
    io.read_exact_at(file_bytes - FOOTER_LEN as u64, &mut footer)?;
    let len = u32::from_le_bytes(footer[0..4].try_into().expect("len")) as u64;
    let checksum = u64::from_le_bytes(footer[4..12].try_into().expect("checksum"));
    if footer[12..20] != PACK_MAGIC
        || len > MAX_BLOCK_BYTES as u64
        || len + FOOTER_LEN as u64 > file_bytes
    {
        return Err(invalid("corrupt pack footer"));
    }
    let mut buf = vec![0u8; len as usize];
    io.read_exact_at(file_bytes - FOOTER_LEN as u64 - len, &mut buf)?;
    if XxHash64::oneshot(0, &buf) != checksum {
        return Err(invalid("corrupt pack footer checksum"));
    }
    from_bytes(&buf)
}

pub struct PackReader;

impl PackReader {
    pub fn open(
        path: &Path,
        pack_id: u64,
        cache: Arc<BlockCache>,
    ) -> io::Result<(u64, BTreeMap<String, Arc<SstReader>>)> {
        let io = Arc::new(PreadIo::open(path)?);
        let file_bytes = io.len();
        let footer = read_pack_footer(&io)?;
        let mut out = BTreeMap::new();
        for (slot, (name, trailer)) in footer.sections.into_iter().enumerate() {
            let cache_id = (pack_id << 16) | (slot as u64 & 0xffff);
            out.insert(
                name,
                Arc::new(SstReader {
                    id: pack_id,
                    cache_id,
                    io: Arc::clone(&io),
                    file_bytes,
                    cache: Arc::clone(&cache),
                    trailer,
                }),
            );
        }
        Ok((file_bytes, out))
    }
}

impl SstReader {
    fn read_block(&self, block_no: usize, cache_read: bool) -> io::Result<Block> {
        if cache_read && let Some(hit) = self.cache.get((self.cache_id, block_no as u32)) {
            return Ok(hit);
        }
        let (_, off, len) = self.trailer.blocks[block_no];
        let len_usize = len as usize;
        if len_usize > MAX_BLOCK_BYTES
            || off
                .checked_add(len as u64)
                .is_none_or(|end| end > self.file_bytes)
        {
            return Err(invalid("corrupt sst block bounds"));
        }
        let mut raw = vec![0u8; len_usize];
        self.io.read_exact_at(off, &mut raw)?;
        if raw.len() < 4 {
            return Err(invalid("short compressed block"));
        }
        let uncompressed_len = u32::from_le_bytes(raw[0..4].try_into().expect("lz4 len")) as usize;
        if uncompressed_len > MAX_BLOCK_BYTES {
            return Err(invalid("decompressed block exceeds limit"));
        }
        let decoded =
            lz4_flex::decompress_size_prepended(&raw).map_err(|e| invalid(e.to_string()))?;
        let block: Block = Arc::new(FlatBlock::decode(decoded)?);
        if cache_read {
            let bytes = block.approx_bytes();
            self.cache
                .insert_clean((self.cache_id, block_no as u32), Arc::clone(&block), bytes);
        }
        Ok(block)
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
        let block = self.read_block(pos - 1, true)?;
        let at = block.partition_point(key);
        Ok((at < block.len() && block.key(at) == key).then(|| f(block.val(at))))
    }

    pub fn scan(self: &Arc<Self>, start: Option<&[u8]>, end: Option<&[u8]>) -> io::Result<SstIter> {
        self.scan_with(start, end, true)
    }

    pub fn scan_uncached(self: &Arc<Self>) -> io::Result<SstIter> {
        self.scan_with(None, None, false)
    }

    pub fn may_contain_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        let t = &self.trailer;
        let skip_prefix = matches!(
            (start, end, t.filter_kind),
            (Some(s), Some(e), FilterKind::PrefixBloom(n))
                if n > 0
                    && s.len() >= n
                    && prefix_upper_bound(&s[..n]).is_none_or(|succ| e <= succ.as_slice())
                    && !t.filter_kind.may_contain_prefix(&t.filter_bytes, &s[..n])
        );
        !(t.entry_count == 0
            || skip_prefix
            || start.is_some_and(|s| s > t.max_key.as_slice())
            || end.is_some_and(|e| e <= self.min_key())
            || matches!((start, end), (Some(s), Some(e)) if s >= e))
    }

    fn scan_with(
        self: &Arc<Self>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        cache_reads: bool,
    ) -> io::Result<SstIter> {
        let t = &self.trailer;
        let next_block = if !self.may_contain_range(start, end) {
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
            cur_block: Arc::new(FlatBlock::default()),
            pos: 0,
            cache_reads,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn min_key(&self) -> &[u8] {
        self.trailer.blocks.first().map_or(&[], |(k, _, _)| k)
    }

    pub fn trailer_bytes(&self) -> usize {
        self.trailer.approx_bytes()
    }

    pub fn section_bytes(&self) -> u64 {
        self.trailer
            .blocks
            .iter()
            .map(|&(_, _, len)| u64::from(len))
            .sum()
    }
}

pub struct SstIter {
    reader: Arc<SstReader>,
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    next_block: usize,
    cur_block: Block,
    pos: usize,
    cache_reads: bool,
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
            let block = match self.reader.read_block(self.next_block, self.cache_reads) {
                Ok(block) => block,
                Err(err) => {
                    self.next_block = blocks.len();
                    return Some(Err(err));
                }
            };
            self.next_block += 1;
            self.pos = self.start.take().map_or(0, |s| block.partition_point(&s));
            self.cur_block = block;
        }
        let key = self.cur_block.key(self.pos);
        let val = self.cur_block.val(self.pos);
        self.pos += 1;
        if self.end.as_deref().is_some_and(|e| key >= e) {
            self.next_block = self.reader.trailer.blocks.len();
            self.pos = self.cur_block.len();
            return None;
        }
        Some(Ok((key.to_vec(), val.to_vec())))
    }
}
