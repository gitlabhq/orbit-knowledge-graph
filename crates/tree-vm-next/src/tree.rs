use std::sync::Arc;

use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

pub use crate::base::NONE;
use crate::base::symbols::{LABELLED, MOUNT_ROOT, NAMED, ROOT, Sym};
use crate::base::val::{Loc, TRUE, Val, kind_bit, preorder};
use crate::base::{cap_bytes, map_bytes};

pub const NAMED_FLAG: u32 = 1;
pub const MOUNTED_FLAG: u32 = 1 << 30;
pub const SYNTH: u32 = 1 << 31;
const TAG_BITS: u32 = !(NAMED_FLAG | MOUNTED_FLAG | SYNTH);

pub type TagMap = FxHashMap<u32, SmallVec<[(Sym, Val); 1]>>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub kind: u16,
    pub field: u16,
    pub sym: u32,
    pub flags: u32,
    pub parent: u32,
    pub end: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Links {
    first: u32,
    next: u32,
    prev: u32,
}

impl Links {
    const EMPTY: Self = Self {
        first: NONE,
        next: NONE,
        prev: NONE,
    };
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ColdData {
    pub source: Arc<[u8]>,
    pub lines: Vec<u32>,
    pub spans: Vec<(u32, u32)>,
    pub tags: TagMap,
}

impl ColdData {
    #[inline]
    pub fn span(&self, id: u32) -> (u32, u32) {
        self.spans.get(id as usize).copied().unwrap_or((0, 0))
    }

    #[inline]
    pub fn source_text(&self, id: u32) -> &str {
        let (start, end) = self.span(id);
        let slice = self
            .source
            .get(start as usize..end as usize)
            .unwrap_or_default();
        std::str::from_utf8(slice).unwrap_or("")
    }

    #[inline]
    pub fn tag(&self, id: u32, key: Sym) -> Option<Val> {
        self.tags
            .get(&id)?
            .iter()
            .find(|entry| entry.0 == key)
            .map(|entry| entry.1)
    }

    pub fn position(&self, trim: bool, offset: u32, is_end: bool) -> [i64; 2] {
        let at = match self.source.get(..offset as usize).unwrap_or_default() {
            _ if !(is_end && trim) => offset,
            [.., b'\r', b'\n'] => offset - 2,
            [.., b'\n' | b'\r'] => offset - 1,
            _ => offset,
        };
        let row = self.lines.partition_point(|&line_start| line_start <= at);
        let col = at - row.checked_sub(1).map_or(0, |pos| self.lines[pos]);
        [row as i64 + 1, col as i64 + 1]
    }
}

#[derive(Clone, Copy)]
pub struct Kids<'a> {
    tree: &'a Tree,
    cur: u32,
    end: u32,
}

impl Iterator for Kids<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        if self.cur == NONE || self.cur >= self.end {
            return None;
        }
        let id = self.cur;
        self.cur = if self.tree.links.is_empty() {
            self.tree.nodes[id as usize].end
        } else {
            self.tree.links[id as usize].next
        };
        Some(id)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Tree {
    pub name: String,
    pub trim: bool,
    pub root: u32,
    pub vocab: Vec<Sym>,
    pub syms: Vec<Sym>,
    #[serde(skip)]
    pub long_strings: Vec<(Sym, Box<str>)>,
    pub nodes: Vec<Node>,
    pub mounts: Vec<(u32, u32)>,
    #[serde(skip)]
    pub bits: Arc<[Sym]>,
    pub kind_mask: u64,
    #[serde(skip)]
    pub subtree_mask: Vec<u64>,
    #[serde(skip)]
    pub owner: Vec<u32>,
    #[serde(skip)]
    sym_map: FxHashMap<Sym, u32>,
    links: Vec<Links>,
    #[serde(skip)]
    free: Vec<u32>,
    #[serde(skip)]
    pub(crate) born: Vec<u64>,
    #[serde(skip)]
    pub cold: Option<ColdData>,
}

impl Tree {
    pub fn new(cap: usize, kind: Sym, sym: Sym, flags: u32, span: (u32, u32), name: &str) -> Self {
        let mut tree = Self {
            name: name.to_owned(),
            vocab: vec![Sym::EMPTY],
            syms: vec![Sym::EMPTY],
            nodes: Vec::with_capacity(cap),
            links: Vec::with_capacity(cap),
            cold: Some(ColdData {
                spans: Vec::with_capacity(cap),
                ..Default::default()
            }),
            ..Default::default()
        };
        if !name.is_empty() && Sym::from_str(name) == sym {
            tree.record_long(sym, name);
        }
        tree.add(NONE, kind, Sym::EMPTY, sym, flags, span);
        tree
    }

    #[inline]
    fn vocab_sym(&self, slot: u16) -> Sym {
        self.vocab.get(slot as usize).copied().unwrap_or(Sym::EMPTY)
    }

    #[inline]
    pub fn kind(&self, id: u32) -> Sym {
        self.vocab_sym(self.nodes[id as usize].kind)
    }

    #[inline]
    pub fn field(&self, id: u32) -> Sym {
        self.vocab_sym(self.nodes[id as usize].field)
    }

    #[inline]
    pub fn sym(&self, id: u32) -> Sym {
        self.syms
            .get(self.nodes[id as usize].sym as usize)
            .copied()
            .unwrap_or(Sym::EMPTY)
    }

    #[inline]
    pub fn record_long(&mut self, sym: Sym, text: &str) {
        if !sym.is_inline() {
            self.long_strings.push((sym, text.into()));
        }
    }

    #[inline]
    pub fn intern_str(&mut self, text: &str) -> Sym {
        let sym = Sym::from_str(text);
        self.record_long(sym, text);
        sym
    }

    #[inline]
    pub fn intern_vocab(&mut self, sym: Sym) -> u16 {
        if sym.is_empty() {
            return 0;
        }
        if self.vocab.is_empty() {
            self.vocab.push(Sym::EMPTY);
        }
        if let Some(pos) = self.vocab.iter().position(|&existing| existing == sym) {
            return pos as u16;
        }
        let slot = u16::try_from(self.vocab.len()).expect("vocab overflow");
        self.vocab.push(sym);
        slot
    }

    #[inline]
    pub fn intern_vocab_named(&mut self, sym: Sym, text: &str) -> u16 {
        let before = self.vocab.len();
        let slot = self.intern_vocab(sym);
        if self.vocab.len() > before {
            self.record_long(sym, text);
        }
        slot
    }

    #[inline]
    pub fn intern_sym(&mut self, sym: Sym) -> u32 {
        if sym.is_empty() {
            return 0;
        }
        if self.syms.is_empty() {
            self.syms.push(Sym::EMPTY);
        }
        if self.syms.len() <= 64 {
            if let Some(pos) = self.syms.iter().position(|&existing| existing == sym) {
                return pos as u32;
            }
            let slot = self.syms.len() as u32;
            self.syms.push(sym);
            return slot;
        }
        if self.sym_map.is_empty() {
            self.sym_map.extend(
                self.syms
                    .iter()
                    .enumerate()
                    .map(|(pos, &existing)| (existing, pos as u32)),
            );
        }
        *self.sym_map.entry(sym).or_insert_with(|| {
            let slot = self.syms.len() as u32;
            self.syms.push(sym);
            slot
        })
    }

    #[inline]
    pub fn set_kind(&mut self, id: u32, kind: Sym) {
        self.nodes[id as usize].kind = self.intern_vocab(kind);
        self.invalidate_cache();
        self.kind_mask |= kind_bit(kind);
    }

    #[inline]
    pub fn set_field(&mut self, id: u32, field: Sym) {
        self.nodes[id as usize].field = self.intern_vocab(field);
    }

    #[inline]
    pub fn set_sym(&mut self, id: u32, sym: Sym) {
        self.nodes[id as usize].sym = self.intern_sym(sym);
    }

    #[inline]
    pub fn is_frozen(&self) -> bool {
        !self.nodes.is_empty() && self.links.is_empty()
    }

    #[inline]
    pub fn has_links(&self) -> bool {
        !self.links.is_empty()
    }

    pub fn set_source(&mut self, source: Arc<[u8]>, lines: Vec<u32>) {
        let cold = self.cold_mut();
        cold.source = source;
        cold.lines = lines;
    }

    #[inline]
    pub fn span(&self, id: u32) -> (u32, u32) {
        self.cold.as_ref().map_or((0, 0), |cold| cold.span(id))
    }

    fn cold_mut(&mut self) -> &mut ColdData {
        self.cold.get_or_insert_with(ColdData::default)
    }

    fn mark_structure_dirty(&mut self) {
        self.invalidate_cache();
        if let Some(first) = self.nodes.first_mut() {
            first.end = 0;
        }
    }

    pub fn invalidate_cache(&mut self) {
        self.subtree_mask.clear();
        self.owner.clear();
    }

    #[inline]
    pub fn mounted(&self, node: u32) -> bool {
        self.nodes[node as usize].flags & MOUNTED_FLAG != 0
    }

    fn tag_flag(&self, tag_sym: Sym) -> u32 {
        self.bits
            .iter()
            .position(|&bit_sym| bit_sym == tag_sym)
            .map_or(0, |pos| {
                2u32.checked_shl(pos as u32).unwrap_or(0) & TAG_BITS
            })
    }

    #[inline]
    pub fn has_kids(&self, node: u32) -> bool {
        self.first_kid(node) != NONE
    }

    #[inline]
    pub fn first_kid(&self, node: u32) -> u32 {
        if !self.links.is_empty() {
            return self.links[node as usize].first;
        }
        if self.nodes[node as usize].end > node + 1 {
            node + 1
        } else {
            NONE
        }
    }

    #[inline]
    pub fn next_sibling(&self, node: u32) -> u32 {
        if !self.links.is_empty() {
            return self.links[node as usize].next;
        }
        let parent = self.nodes[node as usize].parent;
        let next = self.nodes[node as usize].end;
        if parent != NONE && next < self.nodes[parent as usize].end {
            next
        } else {
            NONE
        }
    }

    #[inline]
    pub fn prev_sibling(&self, node: u32) -> u32 {
        let parent = self.nodes[node as usize].parent;
        if parent == NONE {
            return NONE;
        }
        if !self.links.is_empty() {
            return if node == self.links[parent as usize].first {
                NONE
            } else {
                self.links[node as usize].prev
            };
        }
        if node == parent + 1 {
            return NONE;
        }
        let mut cur = node - 1;
        while self.nodes[cur as usize].parent != parent {
            cur = self.nodes[cur as usize].parent;
        }
        cur
    }

    pub fn add(
        &mut self,
        parent: u32,
        kind: Sym,
        field: Sym,
        sym: Sym,
        flags: u32,
        span: (u32, u32),
    ) -> u32 {
        let kind_slot = self.intern_vocab(kind);
        let field_slot = self.intern_vocab(field);
        let sym_slot = self.intern_sym(sym);
        self.add_raw(
            parent,
            Node {
                kind: kind_slot,
                field: field_slot,
                sym: sym_slot,
                flags,
                parent: NONE,
                end: 0,
            },
            span,
        )
    }

    pub fn add_raw(&mut self, parent: u32, mut node: Node, span: (u32, u32)) -> u32 {
        self.mark_structure_dirty();
        self.kind_mask |= kind_bit(self.vocab_sym(node.kind));
        let id = self.free.pop().unwrap_or(self.nodes.len() as u32);
        if let Some(word) = self.born.get_mut(id as usize / 64) {
            *word |= 1 << (id % 64);
        }
        node.parent = NONE;
        node.end = 0;
        let link = Links {
            first: NONE,
            next: NONE,
            prev: id,
        };
        if (id as usize) < self.nodes.len() {
            self.nodes[id as usize] = node;
            self.links[id as usize] = link;
        } else {
            self.nodes.push(node);
            self.links.push(link);
        }
        let spans = &mut self.cold_mut().spans;
        if id as usize >= spans.len() {
            spans.resize(id as usize + 1, (0, 0));
        }
        spans[id as usize] = span;
        self.splice(id, parent, NONE);
        id
    }

    #[inline]
    pub fn kids(&self, node: u32) -> Kids<'_> {
        if self.links.is_empty() {
            Kids {
                tree: self,
                cur: node + 1,
                end: self.nodes[node as usize].end,
            }
        } else {
            Kids {
                tree: self,
                cur: self.links[node as usize].first,
                end: NONE,
            }
        }
    }

    pub fn ancestors(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        let ok = |cur: u32| (cur != NONE).then_some(cur);
        std::iter::successors(ok(node), move |&cur| ok(self.nodes[cur as usize].parent))
    }

    pub fn set_tag(&mut self, node: u32, key: Sym, val: Val) {
        let bit = self.tag_flag(key);
        if val == TRUE && bit != 0 {
            self.nodes[node as usize].flags |= bit;
            return;
        }
        let tags = self.cold_mut().tags.entry(node).or_default();
        match tags.iter_mut().find(|entry| entry.0 == key) {
            Some(entry) => entry.1 = val,
            None => tags.push((key, val)),
        }
    }

    pub fn replace(&mut self, old: u32, new: &[u32]) {
        self.mark_structure_dirty();
        let parent = self.nodes[old as usize].parent;
        let field = self.nodes[old as usize].field;
        let before = if parent == NONE { NONE } else { old };
        for &node in new {
            self.nodes[node as usize].field = field;
            self.splice(node, parent, before);
        }
        if let ([one], NONE) = (new, parent) {
            self.root = *one;
            self.nodes[*one as usize].flags |= self.nodes[old as usize].flags & TAG_BITS;
            let moved = self.cold.as_mut().and_then(|c| c.tags.remove(&old));
            for (key, val) in moved.into_iter().flatten() {
                if self.tag(*one, key).is_none() {
                    self.set_tag(*one, key, val);
                }
            }
        }
        self.splice(old, NONE, NONE);
        for dead in self.order(old) {
            if let Some(cold) = self.cold.as_mut() {
                cold.tags.remove(&dead);
            }
            self.free.push(dead);
        }
    }

    pub fn splice(&mut self, node: u32, parent: u32, before: u32) {
        self.mark_structure_dirty();
        let old_parent = self.nodes[node as usize].parent;
        let Links { next, prev, .. } = self.links[node as usize];
        if old_parent != NONE {
            if self.links[old_parent as usize].first == node {
                self.links[old_parent as usize].first = next;
            } else {
                self.links[prev as usize].next = next;
            }
            let after = if next == NONE {
                self.links[old_parent as usize].first
            } else {
                next
            };
            if after != NONE {
                self.links[after as usize].prev = prev;
            }
        }
        let first = if parent == NONE {
            NONE
        } else {
            self.links[parent as usize].first
        };
        let at = if before == NONE { first } else { before };
        let new_prev = if at == NONE {
            node
        } else {
            self.links[at as usize].prev
        };
        self.nodes[node as usize].parent = parent;
        self.links[node as usize].next = before;
        self.links[node as usize].prev = new_prev;
        if at == NONE {
            if parent != NONE {
                self.links[parent as usize].first = node;
            }
            return;
        }
        self.links[at as usize].prev = node;
        if first == before {
            self.links[parent as usize].first = node;
        } else {
            self.links[new_prev as usize].next = node;
        }
    }

    fn kid(&self, node: u32, down: bool) -> Option<u32> {
        let mut kids = self.kids(node).filter(|&kid| !self.mounted(kid));
        if down { kids.next() } else { kids.last() }
    }

    pub fn begin(&self, mut node: u32, down: bool) -> u32 {
        while !down && let Some(kid) = self.kid(node, false) {
            node = kid;
        }
        node
    }

    pub fn step(&self, mut node: u32, start: u32, down: bool) -> u32 {
        if down && let Some(kid) = self.kid(node, true) {
            return kid;
        }
        while node != start && self.nodes[node as usize].parent != NONE {
            let parent = self.nodes[node as usize].parent;
            let mut sibling = node;
            loop {
                sibling = if down {
                    self.next_sibling(sibling)
                } else {
                    self.prev_sibling(sibling)
                };
                if sibling == NONE || !self.mounted(sibling) {
                    break;
                }
            }
            match (sibling, down) {
                (NONE, true) => node = parent,
                (NONE, false) => return parent,
                (sib, true) => return sib,
                (sib, false) => return self.begin(sib, false),
            }
        }
        NONE
    }

    pub fn order(&self, start: u32) -> Vec<u32> {
        std::iter::successors(Some(start), |&node| {
            let next = self.step(node, start, true);
            (next != NONE).then_some(next)
        })
        .filter(|&node| node != start || !self.mounted(node))
        .collect()
    }

    pub fn copy(&mut self, src: Option<&Tree>, node: u32, parent: u32, shift: u32) -> u32 {
        let source = src.unwrap_or(self);
        let parts: Vec<_> = source
            .order(node)
            .into_iter()
            .map(|id| {
                let raw = source.nodes[id as usize];
                let (start, end) = source.span(id);
                let tags = source.cold.as_ref().and_then(|c| c.tags.get(&id)).cloned();
                (
                    id,
                    raw,
                    source.kind(id),
                    source.field(id),
                    source.sym(id),
                    (start + shift, end + shift),
                    tags,
                )
            })
            .collect();
        let mut remap = FxHashMap::default();
        for (old_id, raw, kind, field, sym, span, tags) in parts {
            let target_parent = remap.get(&raw.parent).copied().unwrap_or(parent);
            let copied_id = if src.is_some() {
                self.add(target_parent, kind, field, sym, raw.flags, span)
            } else {
                self.add_raw(target_parent, raw, span)
            };
            if let Some(tag_list) = tags {
                self.cold_mut().tags.insert(copied_id, tag_list);
            }
            remap.insert(old_id, copied_id);
        }
        remap[&node]
    }

    pub fn graft(&mut self, seat: u32, kind: Sym, sub: &Tree, scope: u32) {
        let seat_flags = self.nodes[seat as usize].flags;
        let seat_span = self.span(seat);
        let mount_node = self.add(
            seat,
            kind,
            Sym::EMPTY,
            Sym::EMPTY,
            (seat_flags & NAMED_FLAG) | SYNTH | MOUNTED_FLAG,
            seat_span,
        );
        self.set_tag(mount_node, MOUNT_ROOT, TRUE);
        let root_copy = self.copy(Some(sub), sub.root, mount_node, seat_span.0);
        self.set_tag(root_copy, ROOT, TRUE);
        self.mounts.push((mount_node, scope));
    }

    fn ensure_cache(&mut self, scope_kinds: &[Sym]) {
        if self.subtree_mask.is_empty() || (!scope_kinds.is_empty() && self.owner.is_empty()) {
            self.rebuild_cache(scope_kinds);
        }
    }

    pub fn rebuild_cache(&mut self, scope_kinds: &[Sym]) {
        if self.nodes.is_empty() {
            self.invalidate_cache();
            return;
        }
        let len = self.nodes.len();
        let want_owner = !scope_kinds.is_empty();
        let kind_bits: Vec<u64> = self.vocab.iter().map(|&k| kind_bit(k)).collect();
        let is_scope: Vec<bool> = if want_owner {
            self.vocab.iter().map(|k| scope_kinds.contains(k)).collect()
        } else {
            Vec::new()
        };
        let mut mask = vec![0u64; len];
        let mut owner = if want_owner {
            vec![self.root; len]
        } else {
            Vec::new()
        };
        let order: Vec<u32> = if self.links.is_empty() {
            (0..len as u32).collect()
        } else {
            preorder(self.root, |node, stack| stack.extend(self.kids(node)))
        };
        for &node in &order {
            let idx = node as usize;
            let kind_slot = self.nodes[idx].kind as usize;
            mask[idx] = kind_bits.get(kind_slot).copied().unwrap_or(0);
            if want_owner {
                let parent = self.nodes[idx].parent;
                owner[idx] = if is_scope.get(kind_slot).copied().unwrap_or(false) {
                    node
                } else if parent != NONE {
                    owner[parent as usize]
                } else {
                    self.root
                };
            }
        }
        for &node in order.iter().rev() {
            let parent = self.nodes[node as usize].parent;
            if parent != NONE {
                mask[parent as usize] |= mask[node as usize];
            }
        }
        self.kind_mask = mask[self.root as usize];
        self.subtree_mask = mask;
        self.owner = owner;
    }

    pub fn unfreeze(&mut self) {
        if !self.links.is_empty() || self.nodes.is_empty() {
            return;
        }
        let len = self.nodes.len();
        let mut links = vec![Links::EMPTY; len];
        for pos in 0..len {
            let id = pos as u32;
            let end = self.nodes[pos].end;
            if end <= id + 1 {
                continue;
            }
            let first = id + 1;
            links[pos].first = first;
            let mut prev = NONE;
            let mut cur = first;
            while cur < end {
                let next = self.nodes[cur as usize].end;
                links[cur as usize].next = if next < end { next } else { NONE };
                links[cur as usize].prev = prev;
                prev = cur;
                cur = next;
            }
            links[first as usize].prev = prev;
        }
        if self.root != NONE && (self.root as usize) < len {
            links[self.root as usize].prev = self.root;
        }
        self.links = links;
    }

    pub fn freeze(&mut self, tree_id: u32, scope_kinds: &[Sym], allow_remap: bool) -> ColdData {
        self.born = Vec::new();
        self.sym_map = FxHashMap::default();
        let mut cold = self.cold.take().unwrap_or_default();
        let already_compact = self.nodes.is_empty()
            || self.links.is_empty()
            || (self.free.is_empty()
                && self.root == 0
                && self.nodes[0].end == self.nodes.len() as u32);
        if already_compact {
            self.links = Vec::new();
            self.free = Vec::new();
        } else if allow_remap {
            self.compact_frozen(tree_id, &mut cold);
        }
        if !self.nodes.is_empty() {
            self.ensure_cache(scope_kinds);
        }
        cold
    }

    fn compact_frozen(&mut self, tree_id: u32, cold: &mut ColdData) {
        let live = preorder(self.root, |node, stack| stack.extend(self.kids(node)));
        let mut remap = vec![NONE; self.nodes.len()];
        for (new_pos, &old_pos) in live.iter().enumerate() {
            remap[old_pos as usize] = new_pos as u32;
        }
        let map_id = |id: u32| if id == NONE { NONE } else { remap[id as usize] };
        let dangling = cold.tags.values().flatten().any(|(_, val)| {
            val.loc()
                .is_some_and(|loc| loc.tree == tree_id && map_id(loc.node) == NONE)
        });
        if dangling {
            return;
        }
        let mut new_nodes: Vec<Node> = live
            .iter()
            .enumerate()
            .map(|(new_pos, &old)| Node {
                parent: map_id(self.nodes[old as usize].parent),
                end: new_pos as u32 + 1,
                ..self.nodes[old as usize]
            })
            .collect();
        for pos in (1..new_nodes.len()).rev() {
            let parent = new_nodes[pos].parent as usize;
            new_nodes[parent].end = new_nodes[parent].end.max(new_nodes[pos].end);
        }
        cold.spans = live.iter().map(|&old| cold.span(old)).collect();
        let mut new_tags = TagMap::default();
        for (old, mut list) in std::mem::take(&mut cold.tags) {
            let new_id = remap[old as usize];
            if new_id == NONE {
                continue;
            }
            for (_, val) in &mut list {
                *val = val.map_loc(|loc| {
                    if loc.tree == tree_id {
                        Loc::new(tree_id, map_id(loc.node))
                    } else {
                        loc
                    }
                });
            }
            new_tags.insert(new_id, list);
        }
        cold.tags = new_tags;
        for mount in &mut self.mounts {
            mount.0 = map_id(mount.0);
        }
        self.nodes = new_nodes;
        self.root = 0;
        self.links = Vec::new();
        self.free = Vec::new();
        self.invalidate_cache();
    }

    #[inline]
    pub fn tag_bit(&self, id: u32, key: Sym) -> Option<Option<Val>> {
        let node = &self.nodes[id as usize];
        match key {
            NAMED => Some((node.flags & NAMED_FLAG != 0).then_some(TRUE)),
            LABELLED => Some((node.flags & SYNTH != 0 && node.sym != 0).then_some(TRUE)),
            _ => {
                let bit = self.tag_flag(key);
                (bit != 0).then(|| (node.flags & bit != 0).then_some(TRUE))
            }
        }
    }

    pub fn tag_with(&self, id: u32, key: Sym, cold: Option<&ColdData>) -> Option<Val> {
        if let Some(res) = self.tag_bit(id, key) {
            return res;
        }
        cold?.tag(id, key)
    }

    pub fn tag(&self, id: u32, key: Sym) -> Option<Val> {
        self.tag_with(id, key, self.cold.as_ref())
    }

    pub fn position(&self, offset: u32, is_end: bool) -> [i64; 2] {
        self.cold
            .as_ref()
            .map_or([1, 1], |cold| cold.position(self.trim, offset, is_end))
    }

    pub fn hot_bytes(&self) -> usize {
        cap_bytes(&self.vocab)
            + cap_bytes(&self.syms)
            + cap_bytes(&self.nodes)
            + cap_bytes(&self.links)
            + cap_bytes(&self.mounts)
            + cap_bytes(&self.free)
            + cap_bytes(&self.born)
            + cap_bytes(&self.subtree_mask)
            + cap_bytes(&self.owner)
            + map_bytes(&self.sym_map)
            + self.name.capacity()
    }
}
