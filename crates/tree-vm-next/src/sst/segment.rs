use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::Arc;

use rayon::prelude::*;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use smallvec::SmallVec;
use twox_hash::XxHash64;
use xorf::{BinaryFuse8, BinaryFuse8Ref, DmaSerializable, Filter, FilterRef};

use crate::sst::budget::HotCache;

const SST_MAGIC: [u8; 8] = *b"TVMSST12";
const FOOTER_LEN: usize = 20;
const DEFAULT_BLOCK_BYTES: usize = 32 * 1024;
const HASH_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const WRITER_BUF_BYTES: usize = 1 << 20;
const BLOCK_BATCH: usize = 64;
const MAX_BLOCK_BYTES: usize = 128 << 20;
const LIVE_PREFIX: u8 = 1;

#[inline]
pub(crate) fn decode_entry(raw: &[u8]) -> Option<&[u8]> {
    raw.strip_prefix(&[LIVE_PREFIX])
}

#[inline]
fn entry_parts(val: Option<&[u8]>) -> (&'static [u8], &[u8]) {
    val.map_or((&[], &[]), |b| (&[LIVE_PREFIX], b))
}

#[inline]
fn filter_slice(prefix_filter: Option<(u8, u16)>, key: &[u8]) -> &[u8] {
    match prefix_filter {
        Some((tag, len)) if key.first() == Some(&tag) => &key[..key.len().min(len as usize)],
        _ => key,
    }
}

fn check_sorted(has_prev: bool, prev: &[u8], key: &[u8]) -> io::Result<()> {
    if has_prev && key <= prev {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "keys must be sorted",
        ));
    }
    Ok(())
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

struct BlockEntry(u64, u32, Block);

#[inline]
fn block_key(sst_id: u64, block_no: u32) -> u64 {
    sst_id.wrapping_mul(HASH_SEED) ^ u64::from(block_no)
}

fn build_fuse8(mut hashes: Vec<u64>) -> Vec<u8> {
    if hashes.is_empty() {
        return Vec::new();
    }
    if hashes.len() >= 16_384 {
        hashes.par_sort_unstable();
    } else {
        hashes.sort_unstable();
    }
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

pub(crate) fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

pub fn to_bytes<T: Serialize + ?Sized>(val: &T) -> Vec<u8> {
    postcard::to_allocvec(val).expect("postcard encode")
}

pub fn from_bytes<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    postcard::from_bytes(bytes).map_err(|err| invalid(err.to_string()))
}

pub(crate) fn prefix_upper_bound(prefix: &[u8]) -> Option<SmallVec<[u8; 32]>> {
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
    pub entry_count: u64,
    pub tag_mask: [u64; 4],
    pub prefix_filter: Option<(u8, u16)>,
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

fn encode_block((first_key, mut raw, count): (Vec<u8>, Vec<u8>, u32)) -> (Vec<u8>, Vec<u8>) {
    raw[0..4].copy_from_slice(&count.to_le_bytes());
    (first_key, lz4_flex::compress_prepend_size(&raw))
}

pub(crate) struct PartWriter {
    block_bytes: usize,
    prefix_filter: Option<(u8, u16)>,
    cur_first: Vec<u8>,
    cur_buf: Vec<u8>,
    cur_count: u32,
    blocks: Vec<(Vec<u8>, Vec<u8>)>,
    hashes: Vec<u64>,
    tag_mask: [u64; 4],
    entry_count: u64,
    max_key: Vec<u8>,
}

impl Default for PartWriter {
    fn default() -> Self {
        Self::new(DEFAULT_BLOCK_BYTES, None)
    }
}

impl PartWriter {
    fn new(block_bytes: usize, prefix_filter: Option<(u8, u16)>) -> Self {
        Self {
            block_bytes,
            prefix_filter,
            cur_first: Vec::new(),
            cur_buf: Vec::new(),
            cur_count: 0,
            blocks: Vec::new(),
            hashes: Vec::new(),
            tag_mask: [0; 4],
            entry_count: 0,
            max_key: Vec::new(),
        }
    }

    pub(crate) fn with_filter(prefix_filter: Option<(u8, u16)>) -> Self {
        Self::new(DEFAULT_BLOCK_BYTES, prefix_filter)
    }

    pub fn add_entry(&mut self, key: &[u8], val: Option<&[u8]>) -> io::Result<()> {
        let (p, v) = entry_parts(val);
        self.add_parts(key, p, v)
    }

    fn add_parts(&mut self, key: &[u8], prefix: &[u8], val: &[u8]) -> io::Result<()> {
        check_sorted(self.entry_count > 0, &self.max_key, key)?;
        self.max_key.clear();
        self.max_key.extend_from_slice(key);
        self.entry_count += 1;
        if let Some(&b) = key.first() {
            self.tag_mask[(b >> 6) as usize] |= 1u64 << (b & 63);
        }
        let h = XxHash64::oneshot(HASH_SEED, filter_slice(self.prefix_filter, key));
        if self.hashes.last() != Some(&h) {
            self.hashes.push(h);
        }
        if self.cur_count == 0 {
            self.cur_first.clear();
            self.cur_first.extend_from_slice(key);
            self.cur_buf.resize(4, 0);
        }
        let kl = u32::try_from(key.len()).map_err(|_| invalid("key exceeds u32"))?;
        let vl = u32::try_from(prefix.len() + val.len()).map_err(|_| invalid("val exceeds u32"))?;
        self.cur_buf.extend_from_slice(&kl.to_le_bytes());
        self.cur_buf.extend_from_slice(&vl.to_le_bytes());
        self.cur_buf.extend_from_slice(key);
        self.cur_buf.extend_from_slice(prefix);
        self.cur_buf.extend_from_slice(val);
        self.cur_count += 1;
        if self.cur_buf.len() >= self.block_bytes {
            self.flush_cur();
        }
        Ok(())
    }

    fn flush_cur(&mut self) {
        let first = std::mem::take(&mut self.cur_first);
        let raw = std::mem::take(&mut self.cur_buf);
        let count = std::mem::replace(&mut self.cur_count, 0);
        self.blocks.push(encode_block((first, raw, count)));
    }

    pub fn finish(mut self) -> Self {
        if self.cur_count > 0 {
            self.flush_cur();
        }
        self
    }
}

pub struct SstWriter {
    writer: BufWriter<File>,
    offset: u64,
    part: PartWriter,
    hashes: Vec<u64>,
    trailer: Trailer,
}

impl SstWriter {
    pub fn create(path: &Path, prefix_filter: Option<(u8, u16)>) -> io::Result<Self> {
        Self::create_with(path, DEFAULT_BLOCK_BYTES, prefix_filter)
    }

    pub fn create_with(
        path: &Path,
        block_bytes: usize,
        prefix_filter: Option<(u8, u16)>,
    ) -> io::Result<Self> {
        if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        Ok(Self {
            writer: BufWriter::with_capacity(WRITER_BUF_BYTES, File::create(path)?),
            offset: 0,
            part: PartWriter::new(block_bytes, prefix_filter),
            hashes: Vec::new(),
            trailer: Trailer {
                prefix_filter,
                ..Trailer::default()
            },
        })
    }

    pub(crate) fn prefix_filter(&self) -> Option<(u8, u16)> {
        self.trailer.prefix_filter
    }

    pub fn entry_count(&self) -> u64 {
        self.trailer.entry_count + self.part.entry_count
    }

    pub fn add(&mut self, key: &[u8], val: &[u8]) -> io::Result<()> {
        self.add_parts(key, &[], val)
    }

    pub fn add_entry(&mut self, key: &[u8], val: Option<&[u8]>) -> io::Result<()> {
        let (p, v) = entry_parts(val);
        self.add_parts(key, p, v)
    }

    fn add_parts(&mut self, key: &[u8], prefix: &[u8], val: &[u8]) -> io::Result<()> {
        check_sorted(
            self.part.entry_count == 0 && self.trailer.entry_count > 0,
            &self.trailer.max_key,
            key,
        )?;
        self.part.add_parts(key, prefix, val)?;
        if self.part.blocks.len() >= BLOCK_BATCH {
            let block_bytes = self.part.block_bytes;
            let done = std::mem::replace(
                &mut self.part,
                PartWriter::new(block_bytes, self.trailer.prefix_filter),
            )
            .finish();
            self.append_part(done)?;
        }
        Ok(())
    }

    pub(crate) fn append_part(&mut self, part: PartWriter) -> io::Result<()> {
        if part.entry_count == 0 {
            return Ok(());
        }
        check_sorted(
            self.trailer.entry_count > 0,
            &self.trailer.max_key,
            &part.blocks[0].0,
        )?;
        self.trailer.entry_count += part.entry_count;
        for (dst, src) in self.trailer.tag_mask.iter_mut().zip(part.tag_mask) {
            *dst |= src;
        }
        self.trailer.max_key = part.max_key;
        self.hashes.extend(part.hashes);
        for (first_key, payload) in part.blocks {
            let len = u32::try_from(payload.len()).map_err(|_| invalid("block exceeds u32"))?;
            self.writer.write_all(&payload)?;
            self.trailer.blocks.push((first_key, self.offset, len));
            self.offset += u64::from(len);
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<u64> {
        let tail = std::mem::take(&mut self.part).finish();
        self.append_part(tail)?;
        self.trailer.filter_bytes = build_fuse8(self.hashes);
        let bytes = to_bytes(&self.trailer);
        let len = u32::try_from(bytes.len()).map_err(|_| invalid("trailer exceeds u32"))?;
        let checksum = XxHash64::oneshot(0, &bytes);
        self.writer.write_all(&bytes)?;
        self.writer.write_all(&len.to_le_bytes())?;
        self.writer.write_all(&checksum.to_le_bytes())?;
        self.writer.write_all(&SST_MAGIC)?;
        self.writer.flush()?;
        Ok(self.offset + bytes.len() as u64 + FOOTER_LEN as u64)
    }
}

pub struct SstReader {
    id: u64,
    file: File,
    file_bytes: u64,
    cache: Arc<HotCache>,
    trailer: Trailer,
}

fn read_trailer(file: &File, file_bytes: u64) -> io::Result<Trailer> {
    if file_bytes < FOOTER_LEN as u64 {
        return Err(invalid("sst shorter than footer"));
    }
    let mut footer = [0u8; FOOTER_LEN];
    file_read_exact_at(file, &mut footer, file_bytes - FOOTER_LEN as u64)?;
    let len = u32::from_le_bytes(footer[0..4].try_into().expect("len")) as u64;
    let checksum = u64::from_le_bytes(footer[4..12].try_into().expect("checksum"));
    if footer[12..20] != SST_MAGIC
        || len > MAX_BLOCK_BYTES as u64
        || len + FOOTER_LEN as u64 > file_bytes
    {
        return Err(invalid("corrupt sst footer"));
    }
    let mut buf = vec![0u8; len as usize];
    file_read_exact_at(file, &mut buf, file_bytes - FOOTER_LEN as u64 - len)?;
    if XxHash64::oneshot(0, &buf) != checksum {
        return Err(invalid("corrupt sst footer checksum"));
    }
    from_bytes(&buf)
}

#[inline]
fn same_tag(start: &[u8], end: &[u8]) -> Option<u8> {
    let b = *start.first()?;
    (end.first() == Some(&b) || (end.len() == 1 && b.checked_add(1) == Some(end[0]))).then_some(b)
}

#[inline]
fn within_prefix(prefix_filter: Option<(u8, u16)>, s: &[u8], e: &[u8]) -> Option<usize> {
    let (tag, len) = prefix_filter?;
    let n = len as usize;
    (s.first() == Some(&tag)
        && s.len() >= n
        && ((e.len() >= n && e[..n] == s[..n])
            || prefix_upper_bound(&s[..n]).is_none_or(|succ| e <= succ.as_slice())))
    .then_some(n)
}

impl SstReader {
    #[inline]
    fn has_tag(&self, tag: u8) -> bool {
        (self.trailer.tag_mask[(tag >> 6) as usize] & (1u64 << (tag & 63))) != 0
    }

    pub fn open(path: &Path, id: u64, cache: Arc<HotCache>) -> io::Result<Arc<Self>> {
        let file = File::open(path)?;
        let file_bytes = file.metadata()?.len();
        let trailer = read_trailer(&file, file_bytes)?;
        Ok(Arc::new(Self {
            id,
            file,
            file_bytes,
            cache,
            trailer,
        }))
    }

    fn read_block(&self, block_no: usize, cache_read: bool) -> io::Result<Block> {
        let idx = block_no as u32;
        let key = block_key(self.id, idx);
        if cache_read
            && let Some(hit) = self
                .cache
                .get_persistent::<BlockEntry>(key)
                .filter(|e| e.0 == self.id && e.1 == idx)
        {
            return Ok(Arc::clone(&hit.2));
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
        file_read_exact_at(&self.file, &mut raw, off)?;
        if raw.len() < 4 {
            return Err(invalid("short compressed block"));
        }
        let uncompressed_len = u32::from_le_bytes(raw[0..4].try_into().expect("lz4 len")) as usize;
        if uncompressed_len > MAX_BLOCK_BYTES {
            return Err(invalid("decompressed block exceeds limit"));
        }
        let decoded =
            lz4_flex::decompress_size_prepended(&raw).map_err(|e| invalid(e.to_string()))?;
        let block = Arc::new(FlatBlock::decode(decoded)?);
        if cache_read {
            let bytes = block.approx_bytes();
            self.cache.insert_persistent(
                key,
                Arc::new(BlockEntry(self.id, idx, Arc::clone(&block))),
                bytes,
            );
        }
        Ok(block)
    }

    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> io::Result<Option<R>> {
        let t = &self.trailer;
        if t.entry_count == 0
            || key.first().is_some_and(|&b| !self.has_tag(b))
            || key < self.min_key()
            || key > t.max_key.as_slice()
            || !fuse8_has(&t.filter_bytes, filter_slice(t.prefix_filter, key))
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

    pub fn block_keys(&self) -> impl Iterator<Item = &[u8]> {
        self.trailer.blocks.iter().map(|(k, _, _)| k.as_slice())
    }

    pub fn may_contain_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        let t = &self.trailer;
        if t.entry_count == 0
            || start.is_some_and(|s| s > t.max_key.as_slice())
            || end.is_some_and(|e| e <= self.min_key())
            || matches!((start, end), (Some(s), Some(e)) if s >= e)
        {
            return false;
        }
        if let (Some(s), Some(e)) = (start, end) {
            if same_tag(s, e).is_some_and(|tag| !self.has_tag(tag)) {
                return false;
            }
            if let Some(n) = within_prefix(t.prefix_filter, s, e)
                && !fuse8_has(&t.filter_bytes, &s[..n])
            {
                return false;
            }
        }
        true
    }

    pub(crate) fn scan_with(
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
        let mut iter = SstIter {
            reader: Arc::clone(self),
            start: start.map(<[u8]>::to_vec),
            end: end.map(<[u8]>::to_vec),
            next_block,
            cur_block: Arc::new(FlatBlock::default()),
            pos: 0,
            cache_reads,
        };
        iter.load_next()?;
        Ok(iter)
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

    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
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

impl SstIter {
    fn load_next(&mut self) -> io::Result<()> {
        while self.pos >= self.cur_block.len() {
            let blocks = &self.reader.trailer.blocks;
            if self.next_block >= blocks.len()
                || self
                    .end
                    .as_deref()
                    .is_some_and(|e| blocks[self.next_block].0.as_slice() >= e)
            {
                return Ok(());
            }
            let block = self.reader.read_block(self.next_block, self.cache_reads)?;
            self.next_block += 1;
            self.pos = self.start.take().map_or(0, |s| block.partition_point(&s));
            self.cur_block = block;
        }
        if self
            .end
            .as_deref()
            .is_some_and(|e| self.cur_block.key(self.pos) >= e)
        {
            self.next_block = self.reader.trailer.blocks.len();
            self.pos = self.cur_block.len();
        }
        Ok(())
    }

    pub fn peek(&self) -> Option<(&[u8], &[u8])> {
        (self.pos < self.cur_block.len())
            .then(|| (self.cur_block.key(self.pos), self.cur_block.val(self.pos)))
    }

    pub fn advance(&mut self) -> io::Result<()> {
        self.pos += 1;
        self.load_next()
    }
}

impl Iterator for SstIter {
    type Item = io::Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        let (k, v) = self.peek()?;
        let item = (k.to_vec(), v.to_vec());
        Some(self.advance().map(|()| item))
    }
}
