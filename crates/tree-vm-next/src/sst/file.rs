use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::Arc;

use rayon::prelude::*;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use smallvec::SmallVec;
use twox_hash::XxHash64;
use xorf::{BinaryFuse8, BinaryFuse8Ref, DmaSerializable, Filter, FilterRef};

pub use crate::base::Cache;

const MAGIC: [u8; 8] = *b"TVMSST04";
const FOOTER_LEN: usize = 12;
const HASH_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const WRITER_BUF_BYTES: usize = 1 << 20;
const BLOCK_BATCH: usize = 64;
const MAX_BLOCK_BYTES: usize = 128 << 20;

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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FilterKind {
    #[default]
    Xor8,
    PrefixBloom(usize),
}

impl FilterKind {
    fn slice(self, key: &[u8]) -> &[u8] {
        match self {
            Self::Xor8 => key,
            Self::PrefixBloom(n) => &key[..key.len().min(n)],
        }
    }

    pub fn may_contain(self, filter: &[u8], key: &[u8]) -> bool {
        fuse8_has(filter, self.slice(key))
    }

    pub fn may_contain_prefix(self, filter: &[u8], prefix: &[u8]) -> bool {
        match self {
            Self::PrefixBloom(n) => {
                !filter.is_empty() && (prefix.len() < n || fuse8_has(filter, &prefix[..n]))
            }
            Self::Xor8 => true,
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

pub(crate) fn to_bytes<T: Serialize + ?Sized>(val: &T) -> Vec<u8> {
    postcard::to_allocvec(val).expect("postcard encode")
}

pub(crate) fn from_bytes<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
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

pub type BlockCache = Cache<(u64, u32), FlatBlock>;

#[derive(Default, Serialize, Deserialize)]
struct Trailer {
    filter_kind: FilterKind,
    entry_count: u64,
    max_key: Vec<u8>,
    filter_bytes: Vec<u8>,
    blocks: Vec<(Vec<u8>, u64, u32)>,
}

fn encode_block((first_key, mut raw, count): (Vec<u8>, Vec<u8>, u32)) -> (Vec<u8>, Vec<u8>) {
    raw[0..4].copy_from_slice(&count.to_le_bytes());
    (first_key, lz4_flex::compress_prepend_size(&raw))
}

pub struct SstWriter {
    writer: BufWriter<File>,
    block_bytes: usize,
    offset: u64,
    cur_first: Vec<u8>,
    cur_buf: Vec<u8>,
    cur_count: u32,
    pending_blocks: Vec<(Vec<u8>, Vec<u8>, u32)>,
    hashes: Vec<u64>,
    trailer: Trailer,
}

impl SstWriter {
    pub fn create(path: &Path, profile: TableProfile) -> io::Result<Self> {
        if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        Ok(Self {
            writer: BufWriter::with_capacity(WRITER_BUF_BYTES, File::create(path)?),
            block_bytes: profile.block_bytes,
            offset: 0,
            cur_first: Vec::new(),
            cur_buf: Vec::new(),
            cur_count: 0,
            pending_blocks: Vec::new(),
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
        let h = XxHash64::oneshot(HASH_SEED, self.trailer.filter_kind.slice(key));
        if self.hashes.last() != Some(&h) {
            self.hashes.push(h);
        }
        if self.cur_count == 0 {
            self.cur_first.clear();
            self.cur_first.extend_from_slice(key);
            self.cur_buf.resize(4, 0);
        }
        let kl = u32::try_from(key.len()).map_err(|_| invalid("key exceeds u32"))?;
        let vl = u32::try_from(val.len()).map_err(|_| invalid("val exceeds u32"))?;
        self.cur_buf.extend_from_slice(&kl.to_le_bytes());
        self.cur_buf.extend_from_slice(&vl.to_le_bytes());
        self.cur_buf.extend_from_slice(key);
        self.cur_buf.extend_from_slice(val);
        self.cur_count += 1;
        if self.cur_buf.len() >= self.block_bytes {
            self.push_cur_block();
            if self.pending_blocks.len() >= BLOCK_BATCH {
                self.drain_blocks()?;
            }
        }
        Ok(())
    }

    fn push_cur_block(&mut self) {
        let blk = (
            std::mem::take(&mut self.cur_first),
            std::mem::take(&mut self.cur_buf),
            std::mem::replace(&mut self.cur_count, 0),
        );
        self.pending_blocks.push(blk);
    }

    fn drain_blocks(&mut self) -> io::Result<()> {
        if self.pending_blocks.is_empty() {
            return Ok(());
        }
        let encoded: Vec<(Vec<u8>, Vec<u8>)> = if self.pending_blocks.len() == 1 {
            vec![encode_block(self.pending_blocks.pop().expect("block"))]
        } else {
            self.pending_blocks
                .par_drain(..)
                .map(encode_block)
                .collect()
        };
        for (first_key, comp) in encoded {
            let len = u32::try_from(comp.len()).map_err(|_| invalid("block exceeds u32"))?;
            self.writer.write_all(&comp)?;
            self.trailer.blocks.push((first_key, self.offset, len));
            self.offset += u64::from(len);
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<()> {
        if self.cur_count > 0 {
            self.push_cur_block();
        }
        self.drain_blocks()?;
        self.trailer.filter_bytes = build_fuse8(self.hashes);
        let bytes = to_bytes(&self.trailer);
        let len = u32::try_from(bytes.len()).map_err(|_| invalid("trailer exceeds u32"))?;
        self.writer.write_all(&bytes)?;
        self.writer.write_all(&len.to_le_bytes())?;
        self.writer.write_all(&MAGIC)?;
        self.writer.flush()
    }
}

pub struct SstReader {
    id: u64,
    file: File,
    pub(crate) file_bytes: u64,
    cache: Arc<BlockCache>,
    trailer: Trailer,
}

#[cfg(unix)]
fn read_exact_at(file: &File, bytes: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, bytes, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut bytes: &mut [u8], mut offset: u64) -> io::Result<()> {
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

impl SstReader {
    pub fn open(path: &Path, id: u64, cache: Arc<BlockCache>) -> io::Result<Arc<Self>> {
        let file = File::open(path)?;
        let file_bytes = file.metadata()?.len();
        if file_bytes < FOOTER_LEN as u64 {
            return Err(invalid("sst shorter than footer"));
        }
        let mut footer = [0u8; FOOTER_LEN];
        read_exact_at(&file, &mut footer, file_bytes - FOOTER_LEN as u64)?;
        let len = u32::from_le_bytes(footer[0..4].try_into().expect("len")) as u64;
        if footer[4..12] != MAGIC
            || len > MAX_BLOCK_BYTES as u64
            || len + FOOTER_LEN as u64 > file_bytes
        {
            return Err(invalid("corrupt sst footer"));
        }
        let mut buf = vec![0u8; len as usize];
        read_exact_at(&file, &mut buf, file_bytes - FOOTER_LEN as u64 - len)?;
        let trailer = from_bytes(&buf)?;
        Ok(Arc::new(Self {
            id,
            file,
            file_bytes,
            cache,
            trailer,
        }))
    }

    fn read_block(&self, block_no: usize, cache_read: bool) -> io::Result<Block> {
        if cache_read && let Some(hit) = self.cache.get((self.id, block_no as u32)) {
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
        read_exact_at(&self.file, &mut raw, off)?;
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
                .insert_clean((self.id, block_no as u32), Arc::clone(&block), bytes);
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
