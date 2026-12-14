use std::fs::File;
use std::io::{self, Read, Write};
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;

use rayon::prelude::*;
use rkyv::rancor::Error as RkyvError;
use rkyv::{Archive, Deserialize, Serialize};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::base::arena::{Id, NONE};
use crate::base::symbols::SymbolTable;
use crate::base::val::Val;
use crate::session::crag::DepKey;
use crate::session::rel::{EdgeRec, EdgeSlotKey, PhaseVersion, Rel};
use crate::session::{Entry, Fingerprint, Session, next_session_id};
use crate::tree::{NodeData, Tree};

const MAGIC: [u8; 8] = *b"TVMSNAP1";
const FORMAT_VERSION: u32 = 2;
const ZSTD_LEVEL: i32 = 1;
const ITEM_BATCH_MAX: usize = 256;
const ITEM_BATCH_BYTES: usize = 2 * 1024 * 1024;
const REL_CHUNK: usize = 65_536;
const ATTR_CHUNK: usize = 65_536;
const EDGE_CHUNK: usize = 65_536;
const OWNER_CHUNK: usize = 4_096;
const DEP_CHUNK: usize = 4_096;

#[derive(Archive, Serialize, Deserialize)]
struct SnapshotHeader {
    magic: [u8; 8],
    version: u32,
    program_hash: [u8; 16],
    completed_phase: u32,
    bits: Vec<u32>,
    include_deps: bool,
    item_count: u32,
}

#[derive(Archive, Serialize, Deserialize)]
struct StoredSymbolShard {
    lengths: Vec<u32>,
    bytes: Vec<u8>,
}

#[derive(Archive, Serialize, Deserialize)]
struct StoredTree {
    name: String,
    source: Vec<u8>,
    lines: Vec<u32>,
    trim: bool,
    root: u32,
    nodes: Vec<NodeData>,
    tags: Vec<(u32, Vec<(u32, Val)>)>,
    mounts: Vec<(u32, u32)>,
    kind_mask: u64,
}

#[derive(Archive, Serialize, Deserialize)]
struct StoredEntry {
    tree: StoredTree,
    set: u32,
    scope: u32,
    base_scope: u32,
    version: u32,
    alive: bool,
    fingerprint: Fingerprint,
}

#[derive(Archive, Serialize, Deserialize)]
struct StoredRelMeta {
    rev: u32,
    version_count: u32,
    edge_ver_count: u32,
    attr_count: u32,
    edge_count: u32,
    owner_count: u32,
    edge_trees: Vec<u32>,
}

#[derive(Archive, Serialize, Deserialize)]
struct StoredItemDeps {
    phase: u32,
    item_id: u32,
    deps: Vec<(DepKey, u32)>,
}

#[derive(Archive, Serialize, Deserialize)]
struct StoredItemOut {
    phase: u32,
    item_id: u32,
    bytes: Vec<u8>,
}

impl From<&Tree> for StoredTree {
    fn from(tree: &Tree) -> Self {
        Self {
            name: tree.name.clone(),
            source: tree.source.to_vec(),
            lines: tree.lines.clone(),
            trim: tree.trim,
            root: tree.root,
            nodes: tree.nodes.clone(),
            tags: tree
                .tags
                .iter()
                .map(|(&node_id, list)| (node_id, list.to_vec()))
                .collect(),
            mounts: tree.mounts.clone(),
            kind_mask: tree.kind_mask,
        }
    }
}

impl StoredTree {
    fn into_tree(self, bits: Arc<[u32]>) -> Tree {
        let tags: FxHashMap<u32, SmallVec<[(u32, Val); 1]>> = self
            .tags
            .into_iter()
            .map(|(node_id, list)| (node_id, SmallVec::from_vec(list)))
            .collect();
        Tree {
            name: self.name,
            source: self.source.into(),
            lines: self.lines,
            trim: self.trim,
            root: self.root,
            nodes: self.nodes,
            tags,
            mounts: self.mounts,
            free: Vec::new(),
            born: Vec::new(),
            bits,
            kind_mask: self.kind_mask,
            subtree_mask: Vec::new(),
            owner: Vec::new(),
        }
    }
}

fn entry_estimated_bytes(entry: &Entry) -> usize {
    entry.tree.name.len()
        + entry.tree.source.len()
        + entry.tree.lines.len() * size_of::<u32>()
        + entry.tree.nodes.len() * size_of::<NodeData>()
        + entry.tree.tags.len() * 24
        + entry.tree.mounts.len() * 8
        + 128
}

fn write_frame<T>(
    writer: &mut impl Write,
    scratch: &mut rkyv::util::AlignedVec,
    value: &T,
) -> io::Result<()>
where
    T: for<'a> rkyv::Serialize<
            rkyv::api::high::HighSerializer<
                rkyv::util::AlignedVec,
                rkyv::ser::allocator::ArenaHandle<'a>,
                RkyvError,
            >,
        >,
{
    scratch.clear();
    let buf = std::mem::take(scratch);
    *scratch = rkyv::api::high::to_bytes_in::<_, RkyvError>(value, buf)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let len = u32::try_from(scratch.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "frame exceeds u32::MAX"))?;
    writer.write_all(&len.to_le_bytes())?;
    writer.write_all(scratch.as_slice())
}

fn read_frame<T>(reader: &mut impl Read, scratch: &mut rkyv::util::AlignedVec) -> io::Result<T>
where
    T: rkyv::Archive,
    T::Archived: rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>
        + for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, RkyvError>>,
{
    let mut header = [0u8; 4];
    reader.read_exact(&mut header)?;
    let len = u32::from_le_bytes(header) as usize;
    scratch.clear();
    scratch.resize(len, 0);
    reader.read_exact(scratch.as_mut_slice())?;
    rkyv::from_bytes::<T, RkyvError>(scratch.as_slice())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))
}

fn ensure_non_empty(empty: bool) -> io::Result<()> {
    if empty {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected empty snapshot frame",
        ));
    }
    Ok(())
}

fn read_and_check_header(
    reader: &mut impl Read,
    scratch: &mut rkyv::util::AlignedVec,
    expected_program_hash: [u8; 16],
) -> io::Result<SnapshotHeader> {
    let header: SnapshotHeader = read_frame(reader, scratch)?;
    if header.magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid snapshot magic",
        ));
    }
    if header.version != FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported snapshot version: {}", header.version),
        ));
    }
    if header.program_hash != expected_program_hash {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot program hash mismatch",
        ));
    }
    Ok(header)
}

impl Session {
    pub fn read_file_list(
        path: &Path,
        expected_program_hash: [u8; 16],
    ) -> io::Result<Vec<(String, Fingerprint)>> {
        let file = File::open(path)?;
        let mut decoder = zstd::stream::read::Decoder::new(file)?;
        let mut scratch = rkyv::util::AlignedVec::new();
        let _header = read_and_check_header(&mut decoder, &mut scratch, expected_program_hash)?;
        read_frame(&mut decoder, &mut scratch)
    }

    pub fn save(&self, path: &Path, program_hash: [u8; 16], include_deps: bool) -> io::Result<()> {
        let parent = path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent)?;
        let tmp = tempfile::NamedTempFile::new_in(parent)?;
        let mut encoder = zstd::stream::write::Encoder::new(tmp, ZSTD_LEVEL)?;
        let mut scratch = rkyv::util::AlignedVec::new();

        let header = SnapshotHeader {
            magic: MAGIC,
            version: FORMAT_VERSION,
            program_hash,
            completed_phase: self.completed_phase as u32,
            bits: self.bits.to_vec(),
            include_deps,
            item_count: self.items.len() as u32,
        };
        write_frame(&mut encoder, &mut scratch, &header)?;

        let file_list: Vec<(String, Fingerprint)> = self
            .items
            .iter()
            .filter(|entry| entry.alive && !entry.tree.name.is_empty())
            .map(|entry| (entry.tree.name.clone(), entry.fingerprint))
            .collect();
        write_frame(&mut encoder, &mut scratch, &file_list)?;

        for shard_idx in 0..SymbolTable::SHARDS {
            let (lengths, bytes) = self.symbols.export_shard(shard_idx);
            write_frame(
                &mut encoder,
                &mut scratch,
                &StoredSymbolShard { lengths, bytes },
            )?;
        }

        let mut stored_batch = Vec::with_capacity(ITEM_BATCH_MAX);
        let mut batch_bytes = 0usize;
        for entry in &self.items {
            let est = entry_estimated_bytes(entry);
            if !stored_batch.is_empty()
                && (stored_batch.len() >= ITEM_BATCH_MAX || batch_bytes + est > ITEM_BATCH_BYTES)
            {
                write_frame(&mut encoder, &mut scratch, &stored_batch)?;
                stored_batch.clear();
                batch_bytes = 0;
            }
            stored_batch.push(StoredEntry {
                tree: StoredTree::from(&entry.tree),
                set: entry.set,
                scope: entry.scope,
                base_scope: entry.base_scope,
                version: entry.version,
                alive: entry.alive,
                fingerprint: entry.fingerprint,
            });
            batch_bytes += est;
        }
        if !stored_batch.is_empty() {
            write_frame(&mut encoder, &mut scratch, &stored_batch)?;
        }

        let raw_attr_count = self.rel.attrs.span_count();
        let raw_edge_count = self.rel.edges.len() as u32;
        let compact_edges = self.rel.live_edges < self.rel.edges.len();
        let (edge_remap, attr_remap, live_attr_slots, out_edge_count, out_attr_count) =
            if compact_edges {
                let mut edge_remap = vec![NONE; raw_edge_count as usize];
                let mut attr_remap = vec![NONE; raw_attr_count as usize];
                let mut live_attr_slots = Vec::new();
                let mut next_edge = 0u32;
                for slot in 0..raw_edge_count {
                    let rec = *self.rel.edges.get(slot);
                    if rec.refs == 0 {
                        continue;
                    }
                    edge_remap[slot as usize] = next_edge;
                    next_edge += 1;
                    if rec.attrs != Id::NONE && attr_remap[rec.attrs.0 as usize] == NONE {
                        attr_remap[rec.attrs.0 as usize] = live_attr_slots.len() as u32;
                        live_attr_slots.push(rec.attrs.0);
                    }
                }
                let attr_len = live_attr_slots.len() as u32;
                (
                    Some(edge_remap),
                    Some(attr_remap),
                    Some(live_attr_slots),
                    next_edge,
                    attr_len,
                )
            } else {
                (None, None, None, raw_edge_count, raw_attr_count)
            };

        let rel_meta = StoredRelMeta {
            rev: self.rel.rev,
            version_count: self.rel.versions.len() as u32,
            edge_ver_count: self.rel.edge_vers.len() as u32,
            attr_count: out_attr_count,
            edge_count: out_edge_count,
            owner_count: self.rel.owner_edges.len() as u32,
            edge_trees: self.rel.edge_trees.iter().copied().collect(),
        };
        write_frame(&mut encoder, &mut scratch, &rel_meta)?;

        let mut ver_batch: Vec<(DepKey, u32)> =
            Vec::with_capacity(REL_CHUNK.min(self.rel.versions.len()));
        for (&k, &v) in &self.rel.versions {
            ver_batch.push((k, v));
            if ver_batch.len() == REL_CHUNK {
                write_frame(&mut encoder, &mut scratch, &ver_batch)?;
                ver_batch.clear();
            }
        }
        if !ver_batch.is_empty() {
            write_frame(&mut encoder, &mut scratch, &ver_batch)?;
        }

        let mut ev_batch: Vec<(EdgeSlotKey, Vec<PhaseVersion>)> =
            Vec::with_capacity(REL_CHUNK.min(self.rel.edge_vers.len()));
        for (&slot_key, list) in &self.rel.edge_vers {
            ev_batch.push((slot_key, list.to_vec()));
            if ev_batch.len() == REL_CHUNK {
                write_frame(&mut encoder, &mut scratch, &ev_batch)?;
                ev_batch.clear();
            }
        }
        if !ev_batch.is_empty() {
            write_frame(&mut encoder, &mut scratch, &ev_batch)?;
        }

        if let Some(ref live_slots) = live_attr_slots {
            for chunk in live_slots.chunks(ATTR_CHUNK) {
                let batch: Vec<Vec<Val>> = chunk
                    .iter()
                    .map(|&slot| self.rel.attrs.get_single(slot).to_vec())
                    .collect();
                write_frame(&mut encoder, &mut scratch, &batch)?;
            }
        } else {
            let mut attr_cursor = 0u32;
            while attr_cursor < raw_attr_count {
                let end = (attr_cursor + ATTR_CHUNK as u32).min(raw_attr_count);
                let mut batch: Vec<Vec<Val>> = Vec::with_capacity((end - attr_cursor) as usize);
                for slot in attr_cursor..end {
                    batch.push(self.rel.attrs.get_single(slot).to_vec());
                }
                write_frame(&mut encoder, &mut scratch, &batch)?;
                attr_cursor = end;
            }
        }

        if let Some(ref a_remap) = attr_remap {
            let mut batch: Vec<EdgeRec> =
                Vec::with_capacity(EDGE_CHUNK.min(out_edge_count as usize));
            for slot in 0..raw_edge_count {
                let mut rec = *self.rel.edges.get(slot);
                if rec.refs == 0 {
                    continue;
                }
                if rec.attrs != Id::NONE {
                    rec.attrs = Id(a_remap[rec.attrs.0 as usize]);
                }
                batch.push(rec);
                if batch.len() == EDGE_CHUNK {
                    write_frame(&mut encoder, &mut scratch, &batch)?;
                    batch.clear();
                }
            }
            if !batch.is_empty() {
                write_frame(&mut encoder, &mut scratch, &batch)?;
            }
        } else {
            let mut edge_cursor = 0u32;
            while edge_cursor < raw_edge_count {
                let end = (edge_cursor + EDGE_CHUNK as u32).min(raw_edge_count);
                let mut batch: Vec<EdgeRec> = Vec::with_capacity((end - edge_cursor) as usize);
                for slot in edge_cursor..end {
                    batch.push(*self.rel.edges.get(slot));
                }
                write_frame(&mut encoder, &mut scratch, &batch)?;
                edge_cursor = end;
            }
        }

        let mut owner_batch: Vec<((u16, u32), Vec<u32>)> =
            Vec::with_capacity(OWNER_CHUNK.min(self.rel.owner_edges.len()));
        for (&key, ids) in &self.rel.owner_edges {
            let mapped = match edge_remap {
                Some(ref remap) => ids
                    .iter()
                    .filter_map(|&id| {
                        let new_id = remap[id as usize];
                        (new_id != NONE).then_some(new_id)
                    })
                    .collect(),
                None => ids.clone(),
            };
            owner_batch.push((key, mapped));
            if owner_batch.len() == OWNER_CHUNK {
                write_frame(&mut encoder, &mut scratch, &owner_batch)?;
                owner_batch.clear();
            }
        }
        if !owner_batch.is_empty() {
            write_frame(&mut encoder, &mut scratch, &owner_batch)?;
        }

        if include_deps {
            let dep_count = self.item_deps.len() as u32;
            write_frame(&mut encoder, &mut scratch, &dep_count)?;
            let mut dep_batch = Vec::with_capacity(DEP_CHUNK.min(self.item_deps.len()));
            for (&(phase, item_id), deps) in &self.item_deps {
                dep_batch.push(StoredItemDeps {
                    phase: phase as u32,
                    item_id,
                    deps: deps.to_vec(),
                });
                if dep_batch.len() == DEP_CHUNK {
                    write_frame(&mut encoder, &mut scratch, &dep_batch)?;
                    dep_batch.clear();
                }
            }
            if !dep_batch.is_empty() {
                write_frame(&mut encoder, &mut scratch, &dep_batch)?;
            }

            let out_count = self.item_out.len() as u32;
            write_frame(&mut encoder, &mut scratch, &out_count)?;
            let mut out_batch = Vec::with_capacity(DEP_CHUNK.min(self.item_out.len()));
            for (&(phase, item_id), bytes) in &self.item_out {
                out_batch.push(StoredItemOut {
                    phase: phase as u32,
                    item_id,
                    bytes: bytes.to_vec(),
                });
                if out_batch.len() == DEP_CHUNK {
                    write_frame(&mut encoder, &mut scratch, &out_batch)?;
                    out_batch.clear();
                }
            }
            if !out_batch.is_empty() {
                write_frame(&mut encoder, &mut scratch, &out_batch)?;
            }
        }

        let mut tmp = encoder.finish()?;
        tmp.flush()?;
        tmp.persist(path).map_err(|err| err.error)?;
        Ok(())
    }

    pub fn open(
        path: &Path,
        expected_program_hash: [u8; 16],
        scope_kinds: &[u32],
    ) -> io::Result<Self> {
        let file = File::open(path)?;
        let mut decoder = zstd::stream::read::Decoder::new(file)?;
        let mut scratch = rkyv::util::AlignedVec::new();

        let header = read_and_check_header(&mut decoder, &mut scratch, expected_program_hash)?;
        let bits: Arc<[u32]> = header.bits.into();

        let _file_list: Vec<(String, Fingerprint)> = read_frame(&mut decoder, &mut scratch)?;

        let mut shards_data = Vec::with_capacity(SymbolTable::SHARDS);
        for _ in 0..SymbolTable::SHARDS {
            let shard: StoredSymbolShard = read_frame(&mut decoder, &mut scratch)?;
            shards_data.push((shard.lengths, shard.bytes));
        }
        let symbols = SymbolTable::from_shards(shards_data)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;

        let mut items = Vec::with_capacity(header.item_count as usize);
        while items.len() < header.item_count as usize {
            let stored_chunk: Vec<StoredEntry> = read_frame(&mut decoder, &mut scratch)?;
            ensure_non_empty(stored_chunk.is_empty())?;
            for stored in stored_chunk {
                items.push(Entry {
                    tree: stored.tree.into_tree(bits.clone()),
                    set: stored.set,
                    scope: stored.scope,
                    base_scope: stored.base_scope,
                    version: stored.version,
                    alive: stored.alive,
                    fingerprint: stored.fingerprint,
                });
            }
        }
        items.par_iter_mut().for_each(|entry| {
            if entry.alive {
                entry.tree.freeze(scope_kinds);
            }
        });

        let rel_meta: StoredRelMeta = read_frame(&mut decoder, &mut scratch)?;
        let mut rel = Rel::default();
        rel.rev = rel_meta.rev;
        rel.edge_trees = rel_meta.edge_trees.into_iter().collect();

        rel.versions.reserve(rel_meta.version_count as usize);
        let mut loaded_versions = 0u32;
        while loaded_versions < rel_meta.version_count {
            let batch: Vec<(DepKey, u32)> = read_frame(&mut decoder, &mut scratch)?;
            ensure_non_empty(batch.is_empty())?;
            loaded_versions += batch.len() as u32;
            rel.versions.extend(batch);
        }

        rel.edge_vers.reserve(rel_meta.edge_ver_count as usize);
        let mut loaded_edge_vers = 0u32;
        while loaded_edge_vers < rel_meta.edge_ver_count {
            let batch: Vec<(EdgeSlotKey, Vec<PhaseVersion>)> =
                read_frame(&mut decoder, &mut scratch)?;
            ensure_non_empty(batch.is_empty())?;
            loaded_edge_vers += batch.len() as u32;
            rel.edge_vers.extend(
                batch
                    .into_iter()
                    .map(|(slot_key, list)| (slot_key, SmallVec::from_vec(list))),
            );
        }

        let mut loaded_attrs = 0u32;
        while loaded_attrs < rel_meta.attr_count {
            let batch: Vec<Vec<Val>> = read_frame(&mut decoder, &mut scratch)?;
            ensure_non_empty(batch.is_empty())?;
            for vals in batch {
                rel.attrs.push_single(&vals);
                loaded_attrs += 1;
            }
        }

        let mut loaded_edges = 0u32;
        while loaded_edges < rel_meta.edge_count {
            let batch: Vec<EdgeRec> = read_frame(&mut decoder, &mut scratch)?;
            ensure_non_empty(batch.is_empty())?;
            for rec in batch {
                rel.push_restored_edge(rec);
                loaded_edges += 1;
            }
        }

        rel.owner_edges.reserve(rel_meta.owner_count as usize);
        let mut loaded_owners = 0u32;
        while loaded_owners < rel_meta.owner_count {
            let batch: Vec<((u16, u32), Vec<u32>)> = read_frame(&mut decoder, &mut scratch)?;
            ensure_non_empty(batch.is_empty())?;
            loaded_owners += batch.len() as u32;
            for (owner_key, ids) in batch {
                if !ids.is_empty() {
                    rel.owner_edges.insert(owner_key, ids);
                }
            }
        }
        rel.rebuild_adj();

        let mut item_deps = FxHashMap::default();
        let mut item_out = FxHashMap::default();
        if header.include_deps {
            let dep_count: u32 = read_frame(&mut decoder, &mut scratch)?;
            item_deps.reserve(dep_count as usize);
            let mut loaded_deps = 0u32;
            while loaded_deps < dep_count {
                let batch: Vec<StoredItemDeps> = read_frame(&mut decoder, &mut scratch)?;
                ensure_non_empty(batch.is_empty())?;
                loaded_deps += batch.len() as u32;
                for entry in batch {
                    item_deps.insert(
                        (entry.phase as usize, entry.item_id),
                        entry.deps.into_boxed_slice(),
                    );
                }
            }

            let out_count: u32 = read_frame(&mut decoder, &mut scratch)?;
            item_out.reserve(out_count as usize);
            let mut loaded_out = 0u32;
            while loaded_out < out_count {
                let batch: Vec<StoredItemOut> = read_frame(&mut decoder, &mut scratch)?;
                ensure_non_empty(batch.is_empty())?;
                loaded_out += batch.len() as u32;
                for entry in batch {
                    item_out.insert(
                        (entry.phase as usize, entry.item_id),
                        entry.bytes.into_boxed_slice(),
                    );
                }
            }
        }

        rel.has_unbacked_lookups = rel
            .versions
            .keys()
            .any(|key| matches!(key, DepKey::LookupKey(..)))
            || item_deps.values().any(|deps| {
                deps.iter()
                    .any(|&(key, _)| matches!(key, DepKey::LookupKey(..)))
            });

        let mut name_map = FxHashMap::default();
        name_map.reserve(items.len());
        for (idx, entry) in items.iter().enumerate() {
            if !entry.tree.name.is_empty() {
                name_map.insert(entry.tree.name.clone(), idx as u32);
            }
        }

        Ok(Self {
            id: next_session_id(),
            symbols,
            items,
            rel,
            crag: Default::default(),
            bits,
            item_deps,
            item_out,
            completed_phase: header.completed_phase as usize,
            cfg: Default::default(),
            name_map,
        })
    }
}
