use std::mem::size_of;
use std::sync::RwLock;

use hashbrown::HashTable;

use crate::base::arena::{Layout, Segs, StrSegs, StrSpan, hash};

const SHARDS: usize = 64;

pub const EMPTY: u32 = 0;
pub const NAMED: u32 = 1;
pub const LABELLED: u32 = 2;
pub const TRUE: u32 = 3;
pub const ROOT: u32 = 4;
pub const MOUNT_ROOT: u32 = 5;

struct SymbolShard {
    buf: StrSegs,
    spans: Segs<StrSpan>,
    table: RwLock<HashTable<u32>>,
}

impl SymbolShard {
    fn new() -> Self {
        let layout = Layout::single();
        Self {
            buf: StrSegs::new(layout),
            spans: Segs::new(layout),
            table: RwLock::new(HashTable::new()),
        }
    }

    #[inline]
    fn str_at(&self, slot: u32) -> &str {
        let span = *self.spans.get_slot(0, slot);
        self.buf.slice(0, span)
    }

    fn clone_shard(&self) -> Self {
        let count = self.spans.seg_len(0);
        let shard = Self::new();
        let mut table = shard.table.write().expect("symbols");
        table.reserve(count as usize, |&existing| hash(shard.str_at(existing)));
        for slot in 0..count {
            let text = self.str_at(slot);
            let span = shard.buf.append(0, text);
            let new_slot = shard.spans.push_at(0, span);
            let text_hash = hash(text);
            table.insert_unique(text_hash, new_slot, |&existing| {
                hash(shard.str_at(existing))
            });
        }
        drop(table);
        shard
    }

    fn export(&self) -> (Vec<u32>, Vec<u8>) {
        let count = self.spans.seg_len(0);
        let mut lengths = Vec::with_capacity(count as usize);
        let mut bytes = Vec::new();
        for slot in 0..count {
            let span = *self.spans.get_slot(0, slot);
            lengths.push(span.len());
            bytes.extend_from_slice(self.buf.slice_bytes(0, span));
        }
        (lengths, bytes)
    }

    fn import(lengths: &[u32], bytes: &[u8]) -> Result<Self, String> {
        let shard = Self::new();
        let mut table = shard.table.write().expect("symbols");
        table.reserve(lengths.len(), |&existing| hash(shard.str_at(existing)));
        let mut offset = 0usize;
        for &len in lengths {
            let end = offset
                .checked_add(len as usize)
                .ok_or_else(|| "symbol length overflow".to_owned())?;
            let slice = bytes
                .get(offset..end)
                .ok_or_else(|| "symbol slice out of bounds".to_owned())?;
            let text =
                std::str::from_utf8(slice).map_err(|err| format!("invalid symbol utf8: {err}"))?;
            let span = shard.buf.append(0, text);
            let slot = shard.spans.push_at(0, span);
            let text_hash = hash(text);
            table.insert_unique(text_hash, slot, |&existing| hash(shard.str_at(existing)));
            offset = end;
        }
        drop(table);
        Ok(shard)
    }

    fn bytes(&self) -> usize {
        let table = self.table.read().expect("symbols");
        self.buf.bytes() + self.spans.bytes() + table.capacity() * (size_of::<u32>() + 1)
    }
}

pub struct SymbolTable {
    shards: Box<[SymbolShard; SHARDS]>,
}

impl Default for SymbolTable {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for SymbolTable {
    fn clone(&self) -> Self {
        Self {
            shards: Box::new(std::array::from_fn(|i| self.shards[i].clone_shard())),
        }
    }
}

impl std::fmt::Debug for SymbolTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SymbolTable")
            .field("len", &self.len())
            .finish()
    }
}

#[inline]
fn reserved_id(text: &str) -> Option<u32> {
    match text {
        "" => Some(EMPTY),
        "named" => Some(NAMED),
        "labelled" => Some(LABELLED),
        "true" => Some(TRUE),
        "root" => Some(ROOT),
        "mount_root" => Some(MOUNT_ROOT),
        _ => None,
    }
}

#[inline]
fn encode_id(slot: u32, shard_idx: usize) -> u32 {
    ((slot + 1) << 6) | (shard_idx as u32)
}

impl SymbolTable {
    pub const SHARDS: usize = SHARDS;

    pub fn new() -> Self {
        Self {
            shards: Box::new(std::array::from_fn(|_| SymbolShard::new())),
        }
    }

    #[inline]
    pub fn intern(&self, text: &str) -> u32 {
        if let Some(id) = reserved_id(text) {
            return id;
        }
        let text_hash = hash(text);
        let shard_idx = (text_hash as usize) & (SHARDS - 1);
        let shard = &self.shards[shard_idx];
        {
            let table = shard.table.read().expect("symbols");
            if let Some(&slot) = table.find(text_hash, |&slot| shard.str_at(slot) == text) {
                return encode_id(slot, shard_idx);
            }
        }
        let mut table = shard.table.write().expect("symbols");
        if let Some(&slot) = table.find(text_hash, |&slot| shard.str_at(slot) == text) {
            return encode_id(slot, shard_idx);
        }
        let span = shard.buf.append(0, text);
        let slot = shard.spans.push_at(0, span);
        table.insert_unique(text_hash, slot, |&existing| hash(shard.str_at(existing)));
        encode_id(slot, shard_idx)
    }

    #[inline]
    pub fn lookup(&self, text: &str) -> Option<u32> {
        if let Some(id) = reserved_id(text) {
            return Some(id);
        }
        let text_hash = hash(text);
        let shard_idx = (text_hash as usize) & (SHARDS - 1);
        let shard = &self.shards[shard_idx];
        let table = shard.table.read().expect("symbols");
        table
            .find(text_hash, |&slot| shard.str_at(slot) == text)
            .map(|&slot| encode_id(slot, shard_idx))
    }

    #[inline]
    pub fn resolve(&self, id: u32) -> &str {
        match id {
            EMPTY => "",
            NAMED => "named",
            LABELLED => "labelled",
            TRUE => "true",
            ROOT => "root",
            MOUNT_ROOT => "mount_root",
            id if id < SHARDS as u32 => "",
            _ => {
                let shard = &self.shards[(id as usize) & (SHARDS - 1)];
                let slot = (id >> 6) - 1;
                shard.str_at(slot)
            }
        }
    }

    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.spans.seg_len(0) as usize)
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        self.shards.iter().map(SymbolShard::bytes).sum()
    }

    pub fn shard_count(&self) -> usize {
        SHARDS
    }

    pub fn export_shard(&self, shard_idx: usize) -> (Vec<u32>, Vec<u8>) {
        self.shards[shard_idx].export()
    }

    pub fn from_shards(shards_data: Vec<(Vec<u32>, Vec<u8>)>) -> Result<Self, String> {
        if shards_data.len() != SHARDS {
            return Err(format!(
                "expected {SHARDS} symbol shards, got {}",
                shards_data.len()
            ));
        }
        let shards: Vec<SymbolShard> = shards_data
            .iter()
            .map(|(lengths, bytes)| SymbolShard::import(lengths, bytes))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            shards: shards
                .into_boxed_slice()
                .try_into()
                .ok()
                .expect("64 shards"),
        })
    }
}
