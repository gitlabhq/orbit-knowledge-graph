use std::io;

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val};
use crate::base::{cap_bytes, map_bytes};
use crate::sst::{LsmTable, Store, from_bytes, to_bytes};

pub(crate) const TAG_TREE: u8 = b'T';
pub(crate) const TAG_COLD: u8 = b'C';
pub(crate) const TAG_TAGS: u8 = b'G';
pub(crate) const TAG_DEPS: u8 = b'D';
pub(crate) const TAG_OUT: u8 = b'O';
pub(crate) const TAG_SYM: u8 = b'S';
pub(crate) const TAG_EDGE: u8 = b'E';
pub(crate) const TAG_BACKPTR: u8 = b'B';
pub(crate) const TAG_WROTE: u8 = b'W';
pub(crate) const EDGE_PREFIX_LEN: u16 = 12;

#[inline]
pub(crate) fn kind_tag(sym: Sym) -> u16 {
    if sym.is_empty() {
        return 0;
    }
    let h =
        sym.0[0].wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ sym.0[1].wrapping_mul(0xbf58_476d_1ce4_e5b9);
    ((h ^ (h >> 32) ^ (h >> 16)) as u16).max(1)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DepKey {
    Source(u32),
    Tree(u32),
    Tag(u32, Sym),
    Edge(u32, u16, u16, u8, u16),
}

impl DepKey {
    #[inline]
    pub fn edge(phase: u16, tree: u32, kind: u16, slot: u8, from_kind: u16) -> Self {
        Self::Edge(
            tree,
            kind,
            phase,
            slot,
            if slot == 0 { from_kind } else { 0 },
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) enum EdgeFrom {
    Node(Loc),
    Key(u32, Sym),
}

impl EdgeFrom {
    #[inline]
    pub fn bucket_id(self) -> u32 {
        match self {
            Self::Node(loc) => loc.tree,
            Self::Key(scope, _) => scope | (1u32 << 31),
        }
    }

    #[inline]
    pub fn tree(self) -> Option<u32> {
        match self {
            Self::Node(loc) => Some(loc.tree),
            Self::Key(..) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Edge {
    pub phase: u16,
    pub kind: u16,
    pub from_kind: u16,
    pub from: EdgeFrom,
    pub to: Loc,
    pub attrs: SmallVec<[Val; 1]>,
}

impl Edge {
    fn trees(&self) -> impl Iterator<Item = u32> + '_ {
        self.from
            .tree()
            .into_iter()
            .chain([self.to.tree])
            .chain(self.attrs.iter().filter_map(|v| v.loc().map(|l| l.tree)))
    }
}

pub(crate) fn kv_u32(tag: u8, id: u32) -> [u8; 5] {
    let mut k = [0u8; 5];
    k[0] = tag;
    k[1..5].copy_from_slice(&id.to_be_bytes());
    k
}

pub(crate) fn kv_phase_item(tag: u8, phase: u16, id: u32) -> [u8; 7] {
    let mut k = [0u8; 7];
    k[0] = tag;
    k[1..3].copy_from_slice(&phase.to_be_bytes());
    k[3..7].copy_from_slice(&id.to_be_bytes());
    k
}

fn edge_prefix(kind: u16, slot: u8, from: EdgeFrom, phase: u16) -> SmallVec<[u8; 26]> {
    let mut out = SmallVec::new();
    out.push(TAG_EDGE);
    out.extend_from_slice(&kind.to_be_bytes());
    out.push(slot);
    match from {
        EdgeFrom::Node(at) => {
            out.extend_from_slice(&at.tree.to_be_bytes());
            out.extend_from_slice(&at.node.to_be_bytes());
        }
        EdgeFrom::Key(_, sym) => {
            out.extend_from_slice(&from.bucket_id().to_be_bytes());
            out.extend_from_slice(&sym.0[0].to_le_bytes());
            out.extend_from_slice(&sym.0[1].to_le_bytes());
        }
    }
    out.extend_from_slice(&phase.to_be_bytes());
    out
}

fn backptr_key(ref_tree: u32, owner_phase: u16, owner_tree: u32) -> [u8; 11] {
    let mut k = [0u8; 11];
    k[0] = TAG_BACKPTR;
    k[1..5].copy_from_slice(&ref_tree.to_be_bytes());
    k[5..7].copy_from_slice(&owner_phase.to_be_bytes());
    k[7..11].copy_from_slice(&owner_tree.to_be_bytes());
    k
}

type ExtraKeys = SmallVec<[(Loc, u8, Vec<u8>); 2]>;

fn encode_edge_keys(edge: &Edge, slot_mask: u16) -> (Vec<u8>, ExtraKeys) {
    if matches!(edge.from, EdgeFrom::Key(..)) {
        let pfx = edge_prefix(edge.kind, 0, edge.from, edge.phase);
        let mut out = Vec::with_capacity(pfx.len() + 8);
        out.extend_from_slice(&pfx);
        out.extend_from_slice(&edge.to.tree.to_be_bytes());
        out.extend_from_slice(&edge.to.node.to_be_bytes());
        return (out, ExtraKeys::new());
    }
    let tail = to_bytes(&(edge.from, edge.to, &edge.attrs));
    let key = |slot, from| {
        let pfx = edge_prefix(edge.kind, slot, from, edge.phase);
        let mut out = Vec::with_capacity(pfx.len() + tail.len());
        out.extend_from_slice(&pfx);
        out.extend_from_slice(&tail);
        out
    };
    let extra = edge
        .attrs
        .iter()
        .enumerate()
        .filter_map(|(i, v)| {
            let slot = i as u8 + 1;
            let keep = slot >= 16 || (slot_mask & (1u16 << slot)) != 0;
            keep.then(|| v.loc().map(|at| (at, slot, key(slot, EdgeFrom::Node(at)))))
                .flatten()
        })
        .collect();
    (key(0, edge.from), extra)
}

fn ref_trees(owner: u32, edges: &[Edge]) -> SmallVec<[u32; 4]> {
    let mut out: SmallVec<[u32; 4]> = edges
        .iter()
        .flat_map(Edge::trees)
        .filter(|&t| t != owner)
        .collect();
    if !edges.is_empty() {
        out.push(owner);
        out.sort_unstable();
        out.dedup();
    }
    out
}

fn load_edges(kv: &LsmTable, key: &[u8]) -> io::Result<Vec<Edge>> {
    Ok(kv
        .get_with(key, from_bytes::<Vec<Edge>>)?
        .transpose()?
        .unwrap_or_default())
}

pub(crate) type PreparedEdges = (Vec<Edge>, Option<Vec<u8>>, SmallVec<[u32; 4]>);

pub(crate) fn prepare_edges(phase: u16, owner: u32, mut edges: Vec<Edge>) -> PreparedEdges {
    edges.iter_mut().for_each(|e| e.phase = phase);
    edges.sort_unstable();
    edges.dedup();
    let w_bytes = (!edges.is_empty()).then(|| to_bytes(&edges));
    let refs = ref_trees(owner, &edges);
    (edges, w_bytes, refs)
}

pub(crate) fn encode_deltas(deltas: &[(Edge, bool)]) -> Vec<u8> {
    lz4_flex::compress_prepend_size(&to_bytes(deltas))
}

pub(crate) fn decode_deltas(blob: &[u8]) -> Vec<(Edge, bool)> {
    let raw = lz4_flex::decompress_size_prepended(blob).expect("decompress deltas");
    from_bytes(&raw).expect("decode deltas")
}

pub(crate) fn diff_prepared(
    kv: &mut LsmTable,
    phase: u16,
    item: u32,
    (new, w_bytes, refs): PreparedEdges,
    cold: bool,
    deltas: &mut Vec<(Edge, bool)>,
) -> io::Result<()> {
    let w_key = kv_phase_item(TAG_WROTE, phase, item);
    let mut old = (!cold)
        .then(|| load_edges(kv, &w_key))
        .transpose()?
        .unwrap_or_default();
    old.sort_unstable();
    old.dedup();
    if old == new {
        return Ok(());
    }
    kv.write_mem(w_key.to_vec(), w_bytes);
    let old_refs = ref_trees(item, &old);
    for (src, dst, add) in [(&refs, &old_refs, true), (&old_refs, &refs, false)] {
        for &t in src {
            if dst.binary_search(&t).is_err() {
                kv.write_mem(backptr_key(t, phase, item).to_vec(), add.then(Vec::new));
            }
        }
    }
    for e in &old {
        if new.binary_search(e).is_err() {
            deltas.push((e.clone(), false));
        }
    }
    for e in new {
        if old.binary_search(&e).is_err() {
            deltas.push((e, true));
        }
    }
    Ok(())
}

type EdgeVerKey = (u32, u16, u8, u16);
type PhaseRevs = SmallVec<[(u16, u32); 2]>;

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Rel {
    pub(crate) rev: u32,
    pub(crate) versions: FxHashMap<DepKey, u32>,
    pub(crate) edge_vers: FxHashMap<EdgeVerKey, PhaseRevs>,
    pub(crate) live_edges: usize,
    edge_trees: FxHashSet<u32>,
    pub(crate) wild_kind_trees: FxHashSet<u32>,
    #[serde(default)]
    pub(crate) used_edge_slots: Vec<u16>,
}

impl Rel {
    #[inline]
    pub(crate) fn raw_version(&self, key: DepKey) -> u32 {
        self.versions.get(&key).copied().unwrap_or(0)
    }

    #[inline]
    pub(crate) fn has_key_edges(&self, bucket: u32, kind: u16, fk: u16) -> bool {
        self.edge_vers.contains_key(&(bucket, kind, 0, fk))
    }

    #[inline]
    pub(crate) fn has_wild_kinds(&self, tree: u32) -> bool {
        self.wild_kind_trees.contains(&tree)
    }
    pub fn approx_bytes(&self) -> usize {
        let spill: usize = self
            .edge_vers
            .values()
            .filter(|v| v.spilled())
            .map(|v| v.capacity() * std::mem::size_of::<(u16, u32)>())
            .sum();
        map_bytes(&self.versions)
            + map_bytes(&self.edge_vers)
            + spill
            + self.edge_trees.capacity() * std::mem::size_of::<u32>()
            + self.wild_kind_trees.capacity() * std::mem::size_of::<u32>()
            + cap_bytes(&self.used_edge_slots)
    }

    #[inline]
    fn eff_kind(&self, tree: u32, slot: u8, from_kind: u16) -> u16 {
        if slot == 0 && !self.wild_kind_trees.contains(&tree) {
            from_kind
        } else {
            0
        }
    }

    #[inline]
    pub fn version(&self, key: DepKey) -> u32 {
        match key {
            DepKey::Edge(tree, kind, max_phase, slot, from_kind) => self
                .edge_vers
                .get(&(tree, kind, slot, self.eff_kind(tree, slot, from_kind)))
                .map_or(0, |vers| {
                    vers.iter()
                        .filter(|&&(p, _)| p <= max_phase)
                        .fold(0u32, |a, &(_, r)| a.max(r))
                }),
            DepKey::Tag(tree_id, _) => self
                .versions
                .get(&DepKey::Tree(tree_id))
                .copied()
                .unwrap_or(0)
                .max(self.versions.get(&key).copied().unwrap_or(0)),
            _ => self.versions.get(&key).copied().unwrap_or(0),
        }
    }

    #[inline]
    pub fn bump(&mut self, key: DepKey) {
        self.rev = self.rev.wrapping_add(1).max(1);
        self.versions.insert(key, self.rev);
    }

    pub fn widen_edge_kinds(&mut self, tree: u32) {
        if !self.edge_trees.contains(&tree) || !self.wild_kind_trees.insert(tree) {
            return;
        }
        let mut moved = Vec::new();
        self.edge_vers.retain(|&k, v| {
            if k.0 == tree && k.3 != 0 {
                moved.push((k, std::mem::take(v)));
                false
            } else {
                true
            }
        });
        for ((t, kind, slot, _), vers) in moved {
            let dst = self.edge_vers.entry((t, kind, slot, 0)).or_default();
            for (phase, rev) in vers {
                if let Some(e) = dst.iter_mut().find(|(p, _)| *p == phase) {
                    e.1 = e.1.max(rev);
                } else {
                    dst.push((phase, rev));
                }
            }
        }
    }

    pub fn prune_trees(&mut self, removed: &FxHashSet<u32>) {
        if removed.is_empty() {
            return;
        }
        let before = self.versions.len() + self.edge_vers.len();
        self.versions.retain(|key, _| !matches!(*key, DepKey::Source(t) | DepKey::Tree(t) | DepKey::Tag(t, _) if removed.contains(&t)));
        self.edge_vers
            .retain(|&(tree, _, _, _), _| !removed.contains(&tree));
        self.edge_trees.retain(|t| !removed.contains(t));
        self.wild_kind_trees.retain(|t| !removed.contains(t));
        if self.versions.len() + self.edge_vers.len() != before {
            self.rev = self.rev.wrapping_add(1).max(1);
        }
    }

    pub fn retract_trees(
        &mut self,
        store: &mut Store,
        trees: &FxHashSet<u32>,
    ) -> io::Result<Vec<(u16, u32)>> {
        if trees.is_empty() {
            return Ok(Vec::new());
        }
        let mut affected = FxHashSet::default();
        let kv = store.table_mut();
        for &tree_id in trees {
            kv.for_each_prefix(&kv_u32(TAG_BACKPTR, tree_id), |key, _| {
                if key.len() == 11 {
                    affected.insert((
                        u16::from_be_bytes(key[5..7].try_into().expect("phase")),
                        u32::from_be_bytes(key[7..11].try_into().expect("owner")),
                    ));
                }
                Ok(())
            })?;
        }
        let (mut removed, mut invalidated) = (Vec::new(), Vec::new());
        for (phase, owner) in affected {
            let kept = if trees.contains(&owner) {
                Vec::new()
            } else {
                load_edges(kv, &kv_phase_item(TAG_WROTE, phase, owner))?
                    .into_iter()
                    .filter(|e| !e.trees().any(|t| trees.contains(&t)))
                    .collect()
            };
            let before = removed.len();
            let prep = prepare_edges(phase, owner, kept);
            diff_prepared(kv, phase, owner, prep, false, &mut removed)?;
            if removed.len() > before && !trees.contains(&owner) {
                invalidated.push((phase, owner));
            }
        }
        self.commit_with(store, &removed, false)?;
        self.edge_trees.retain(|t| !trees.contains(t));
        Ok(invalidated)
    }

    pub fn commit_with(
        &mut self,
        store: &mut Store,
        deltas: &[(Edge, bool)],
        mem_only: bool,
    ) -> io::Result<usize> {
        let edges = store.table_mut();
        let (mut flips, mut commit_rev) = (0, 0u32);
        let used_slots = &self.used_edge_slots;
        let slot_mask_for = |kind: u16| {
            if used_slots.is_empty() {
                u16::MAX
            } else {
                used_slots.get(kind as usize).copied().unwrap_or(0)
            }
        };
        for chunk in deltas.chunks(8192) {
            let keys: Vec<_> = chunk
                .par_iter()
                .with_min_len(256)
                .map(|(e, _)| encode_edge_keys(e, slot_mask_for(e.kind)))
                .collect();
            for ((edge, add), (key0, extra)) in chunk.iter().zip(keys) {
                let add = *add;
                let bucket = edge.from.bucket_id();
                let fk = self.eff_kind(bucket, 0, edge.from_kind);
                let prev_rev = self
                    .edge_vers
                    .get(&(bucket, edge.kind, 0, fk))
                    .and_then(|v| v.iter().find(|&&(p, _)| p == edge.phase).map(|&(_, r)| r));
                let decode_refs = |raw: &[u8]| match raw {
                    [b] if *b < 128 => Ok(u32::from(*b)),
                    bytes => from_bytes::<u32>(bytes),
                };
                let old_refs = match prev_rev {
                    None => 0,
                    Some(r) if mem_only || (commit_rev != 0 && r == commit_rev) => edges
                        .get_mem_with(&key0, decode_refs)
                        .transpose()?
                        .unwrap_or(0),
                    Some(_) => edges
                        .get_with(&key0, decode_refs)?
                        .transpose()?
                        .unwrap_or(0),
                };
                let new_refs = match (add, old_refs) {
                    (true, n) => n.saturating_add(1),
                    (false, 0) => continue,
                    (false, n) => n - 1,
                };
                let val = match new_refs {
                    0 => None,
                    1..128 => Some(vec![new_refs as u8]),
                    n => Some(to_bytes(&n)),
                };
                edges.write_mem(key0, val);
                if !((add && old_refs == 0) || (!add && new_refs == 0)) {
                    continue;
                }
                flips += 1;
                if commit_rev == 0 {
                    self.rev = self.rev.wrapping_add(1).max(1);
                    commit_rev = self.rev;
                }
                if matches!(edge.from, EdgeFrom::Node(_)) {
                    self.live_edges =
                        self.live_edges
                            .wrapping_add(if add { 1 } else { usize::MAX });
                }
                if add {
                    self.edge_trees.extend(edge.trees());
                }
                let mut bump_edge = |tree: u32, slot: u8, from_kind: u16| {
                    let fk = if slot == 0 && !self.wild_kind_trees.contains(&tree) {
                        from_kind
                    } else {
                        0
                    };
                    let vers = self
                        .edge_vers
                        .entry((tree, edge.kind, slot, fk))
                        .or_default();
                    if let Some(e) = vers.iter_mut().find(|(p, _)| *p == edge.phase) {
                        e.1 = commit_rev;
                    } else {
                        vers.push((edge.phase, commit_rev));
                    }
                };
                bump_edge(edge.from.bucket_id(), 0, edge.from_kind);
                for (at, slot, key) in extra {
                    edges.write_mem(key, add.then(Vec::new));
                    bump_edge(at.tree, slot, 0);
                }
            }
        }
        Ok(flips)
    }

    pub fn edges(
        &self,
        store: &Store,
        kind: u16,
        from: EdgeFrom,
        slot: usize,
        from_kind: u16,
        max_phase: u16,
    ) -> SmallVec<[(Loc, SmallVec<[Val; 1]>); 4]> {
        let bucket = from.bucket_id();
        let fk = self.eff_kind(bucket, slot as u8, from_kind);
        let phases = self
            .edge_vers
            .get(&(bucket, kind, slot as u8, fk))
            .map_or(0, |v| v.iter().filter(|&&(p, _)| p <= max_phase).count());
        if phases == 0 {
            return SmallVec::new();
        }
        let tbl = store.table();
        let (dedup, start) = (
            slot > 0 || phases > 1,
            edge_prefix(kind, slot as u8, from, 0),
        );
        let prefix_len = start.len();
        let (mut out, mut seen) = (SmallVec::new(), FxHashSet::default());
        let is_key = matches!(from, EdgeFrom::Key(..));
        let mut visit = |key: &[u8], _: &[u8]| -> io::Result<()> {
            if is_key && key.len() == prefix_len + 8 {
                let tail = &key[prefix_len..];
                let to = Loc::new(
                    u32::from_be_bytes(tail[0..4].try_into().expect("tree")),
                    u32::from_be_bytes(tail[4..8].try_into().expect("node")),
                );
                if !dedup || seen.insert((to, SmallVec::new())) {
                    out.push((to, SmallVec::new()));
                }
            } else if !is_key && key.len() > prefix_len {
                let (_, to, attrs): (EdgeFrom, Loc, SmallVec<[Val; 1]>) =
                    from_bytes(&key[prefix_len..])?;
                if !dedup || seen.insert((to, attrs.clone())) {
                    out.push((to, attrs));
                }
            }
            Ok(())
        };
        if max_phase < u16::MAX {
            tbl.for_each_range(
                &start,
                Some(&edge_prefix(kind, slot as u8, from, max_phase + 1)),
                &mut visit,
            )
        } else {
            tbl.for_each_prefix(&start[..prefix_len - 2], &mut visit)
        }
        .expect("edges scan");
        out
    }
}
