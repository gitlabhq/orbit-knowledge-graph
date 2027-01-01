use std::sync::{Arc, OnceLock};

use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};

pub use crate::base::NONE;
use crate::base::symbols::{LABELLED, MOUNT_ROOT, NAMED, ROOT, Sym};
use crate::base::val::{Loc, TRUE, Val, kind_bit, preorder};
use crate::base::{cap_bytes, map_bytes};

pub const NAMED_FLAG: u32 = 1;
pub(crate) const MOUNTED_FLAG: u32 = 1 << 30;
pub const SYNTH: u32 = 1 << 31;
const TAG_BITS: u32 = !(NAMED_FLAG | MOUNTED_FLAG | SYNTH);
pub const MAX_BIT_TAGS: usize = TAG_BITS.count_ones() as usize;

pub type TagMap = FxHashMap<(u32, Sym), Val>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub kind: u16,
    pub field: u16,
    pub sym: u32,
    pub flags: u32,
    pub parent: u32,
    pub end: u32,
}

fn compute_ends(nodes: &mut [Node]) {
    for (pos, node) in nodes.iter_mut().enumerate() {
        node.end = pos as u32 + 1;
    }
    for pos in (1..nodes.len()).rev() {
        let p = nodes[pos].parent as usize;
        nodes[p].end = nodes[p].end.max(nodes[pos].end);
    }
}

fn compact_syms(table: &mut Vec<Sym>, mut remap_all: impl FnMut(&mut dyn FnMut(u32) -> u32)) {
    if table.len() <= 1 {
        return;
    }
    let (mut map, mut next) = (vec![NONE; table.len()], vec![Sym::EMPTY]);
    map[0] = 0;
    remap_all(&mut |old| {
        let s = old as usize;
        if s != 0 && map[s] == NONE {
            map[s] = next.len() as u32;
            next.push(table[s]);
        }
        map[s]
    });
    *table = next;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Links {
    first: u32,
    next: u32,
    prev: u32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ColdData {
    pub source: Arc<str>,
    pub spans: Vec<(u32, u32)>,
    #[serde(skip)]
    lines: OnceLock<Box<[u32]>>,
}

impl ColdData {
    #[inline]
    pub fn approx_bytes(&self) -> usize {
        self.source.len()
            + crate::base::cap_bytes(&self.spans)
            + self
                .lines
                .get()
                .map_or(0, |l| l.len() * std::mem::size_of::<u32>())
            + 64
    }

    #[inline]
    pub fn span(&self, id: u32) -> (u32, u32) {
        self.spans.get(id as usize).copied().unwrap_or((0, 0))
    }

    #[inline]
    pub fn source_text(&self, id: u32) -> &str {
        let (s, e) = self.span(id);
        self.source.get(s as usize..e as usize).unwrap_or("")
    }

    pub fn position(&self, trim: bool, offset: u32, is_end: bool) -> [i64; 2] {
        let bytes = self.source.as_bytes();
        let at = match bytes.get(..offset as usize).unwrap_or_default() {
            _ if !(is_end && trim) => offset,
            [.., b'\r', b'\n'] => offset - 2,
            [.., b'\n' | b'\r'] => offset - 1,
            _ => offset,
        };
        let lines = self.lines.get_or_init(|| {
            bytes
                .iter()
                .enumerate()
                .filter_map(|(p, &b)| (b == b'\n').then_some(p as u32 + 1))
                .collect()
        });
        let row = lines.partition_point(|&ls| ls <= at);
        let col = at - row.checked_sub(1).map_or(0, |p| lines[p]);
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
    pub trim: bool,
    pub root: u32,
    pub vocab: Vec<Sym>,
    pub syms: Vec<Sym>,
    #[serde(skip)]
    pub long_strings: Vec<(Sym, Box<str>)>,
    pub(crate) nodes: Vec<Node>,
    pub(crate) mounts: Vec<(u32, u32)>,
    pub tags: TagMap,
    #[serde(skip)]
    pub(crate) bits: Arc<[Sym]>,
    pub kind_mask: u32,
    #[serde(skip)]
    pub subtree_mask: Vec<u32>,
    #[serde(skip)]
    sym_map: FxHashMap<Sym, u32>,
    #[serde(default)]
    links: Vec<Links>,
    #[serde(skip)]
    pub cold: Option<ColdData>,
}

impl Tree {
    pub fn new(cap: usize, kind: Sym, sym: Sym, flags: u32, span: (u32, u32)) -> Self {
        let mut tree = Self {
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
        tree.add(NONE, kind, Sym::EMPTY, sym, flags, span);
        tree
    }

    #[inline]
    fn vocab_sym(&self, slot: u16) -> Sym {
        self.vocab.get(slot as usize).copied().unwrap_or(Sym::EMPTY)
    }
    #[inline]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }
    #[inline]
    pub fn kind(&self, id: u32) -> Sym {
        self.vocab_sym(self.nodes[id as usize].kind)
    }
    #[inline]
    pub fn kind_slot(&self, id: u32) -> u16 {
        self.nodes[id as usize].kind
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
    pub fn has_sym(&self, id: u32) -> bool {
        self.nodes[id as usize].sym != 0
    }
    #[inline]
    pub fn parent(&self, id: u32) -> u32 {
        self.nodes[id as usize].parent
    }
    #[inline]
    pub fn end(&self, id: u32) -> u32 {
        self.nodes[id as usize].end
    }
    #[inline]
    pub fn is_named(&self, id: u32) -> bool {
        self.nodes[id as usize].flags & NAMED_FLAG != 0
    }
    #[inline]
    pub fn is_synth(&self, id: u32) -> bool {
        self.nodes[id as usize].flags & SYNTH != 0
    }
    #[inline]
    pub fn mark_synth(&mut self, id: u32) {
        self.nodes[id as usize].flags |= SYNTH;
    }
    #[inline]
    pub fn attach_scope(&mut self, scope: u32) {
        self.mounts.push((NONE, scope));
    }
    #[inline]
    pub fn has_links(&self) -> bool {
        !self.links.is_empty()
    }
    #[inline]
    pub fn mounted(&self, node: u32) -> bool {
        self.nodes[node as usize].flags & MOUNTED_FLAG != 0
    }
    #[inline]
    pub fn has_kids(&self, node: u32) -> bool {
        self.first_kid(node) != NONE
    }
    #[inline]
    pub fn span(&self, id: u32) -> (u32, u32) {
        self.cold.as_ref().map_or((0, 0), |c| c.span(id))
    }
    #[inline]
    pub fn might_match_id(&self, id: u32, mask: u32) -> bool {
        mask == 0
            || self
                .subtree_mask
                .get(id as usize)
                .is_none_or(|&m| m & mask != 0)
    }
    pub fn set_source(&mut self, source: Arc<str>) {
        self.cold.get_or_insert_with(ColdData::default).source = source;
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
        if let Some(pos) = self.vocab.iter().position(|&e| e == sym) {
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
            if let Some(pos) = self.syms.iter().position(|&e| e == sym) {
                return pos as u32;
            }
            let slot = self.syms.len() as u32;
            self.syms.push(sym);
            return slot;
        }
        if self.sym_map.is_empty() {
            self.sym_map
                .extend(self.syms.iter().enumerate().map(|(p, &e)| (e, p as u32)));
        }
        *self.sym_map.entry(sym).or_insert_with(|| {
            let s = self.syms.len() as u32;
            self.syms.push(sym);
            s
        })
    }

    #[inline]
    pub fn set_kind(&mut self, id: u32, kind: Sym) {
        self.nodes[id as usize].kind = self.intern_vocab(kind);
        self.subtree_mask.clear();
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

    fn mark_dirty(&mut self) {
        self.subtree_mask.clear();
        if let Some(first) = self.nodes.first_mut() {
            first.end = 0;
        }
    }

    fn tag_flag(&self, tag_sym: Sym) -> u32 {
        self.bits
            .iter()
            .position(|&b| b == tag_sym)
            .map_or(0, |p| 2u32.checked_shl(p as u32).unwrap_or(0) & TAG_BITS)
    }

    #[inline]
    pub fn first_kid(&self, node: u32) -> u32 {
        if !self.links.is_empty() {
            self.links[node as usize].first
        } else if self.nodes[node as usize].end > node + 1 {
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
        let (p, next) = (
            self.nodes[node as usize].parent,
            self.nodes[node as usize].end,
        );
        if p != NONE && next < self.nodes[p as usize].end {
            next
        } else {
            NONE
        }
    }

    #[inline]
    pub fn prev_sibling(&self, node: u32) -> u32 {
        let p = self.nodes[node as usize].parent;
        if p == NONE {
            return NONE;
        }
        if !self.links.is_empty() {
            return if node == self.links[p as usize].first {
                NONE
            } else {
                self.links[node as usize].prev
            };
        }
        if node == p + 1 {
            return NONE;
        }
        let mut cur = node - 1;
        while self.nodes[cur as usize].parent != p {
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
        let (kind, field, sym) = (
            self.intern_vocab(kind),
            self.intern_vocab(field),
            self.intern_sym(sym),
        );
        self.add_raw(
            parent,
            Node {
                kind,
                field,
                sym,
                flags,
                ..Default::default()
            },
            span,
        )
    }

    pub fn add_raw(&mut self, parent: u32, mut node: Node, span: (u32, u32)) -> u32 {
        self.mark_dirty();
        self.kind_mask |= kind_bit(self.vocab_sym(node.kind));
        let id = self.nodes.len() as u32;
        (node.parent, node.end) = (NONE, 0);
        self.nodes.push(node);
        self.links.push(Links {
            first: NONE,
            next: NONE,
            prev: id,
        });
        let spans = &mut self.cold.get_or_insert_with(ColdData::default).spans;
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
        std::iter::successors((node != NONE).then_some(node), move |&c| {
            let p = self.nodes[c as usize].parent;
            (p != NONE).then_some(p)
        })
    }

    pub fn set_tag(&mut self, node: u32, key: Sym, val: Val) {
        let bit = self.tag_flag(key);
        if val == TRUE && bit != 0 {
            self.nodes[node as usize].flags |= bit;
            return;
        }
        self.tags.insert((node, key), val);
    }

    pub fn replace(&mut self, old: u32, new: &[u32]) {
        self.mark_dirty();
        let (parent, field) = (
            self.nodes[old as usize].parent,
            self.nodes[old as usize].field,
        );
        let before = if parent == NONE { NONE } else { old };
        for &node in new {
            self.nodes[node as usize].field = field;
            self.splice(node, parent, before);
        }
        if let ([one], NONE) = (new, parent) {
            self.root = *one;
            self.nodes[*one as usize].flags |= self.nodes[old as usize].flags & TAG_BITS;
            let moved: Vec<_> = self
                .tags
                .extract_if(|&(n, _), _| n == old)
                .map(|((_, k), v)| (k, v))
                .collect();
            for (k, v) in moved {
                if self.tag(*one, k).is_none() {
                    self.set_tag(*one, k, v);
                }
            }
        }
        self.splice(old, NONE, NONE);
    }

    pub fn splice(&mut self, node: u32, parent: u32, before: u32) {
        self.mark_dirty();
        let old_p = self.nodes[node as usize].parent;
        let Links { next, prev, .. } = self.links[node as usize];
        if old_p != NONE {
            if self.links[old_p as usize].first == node {
                self.links[old_p as usize].first = next;
            } else {
                self.links[prev as usize].next = next;
            }
            let after = if next == NONE {
                self.links[old_p as usize].first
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
        (
            self.links[node as usize].next,
            self.links[node as usize].prev,
        ) = (before, new_prev);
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

    #[inline]
    fn kid(&self, node: u32, down: bool) -> Option<u32> {
        let mut cur = match (down, self.links.is_empty()) {
            (true, _) => self.first_kid(node),
            (false, false) => match self.links[node as usize].first {
                NONE => NONE,
                f => self.links[f as usize].prev,
            },
            (false, true) => return self.kids(node).filter(|&k| !self.mounted(k)).last(),
        };
        while cur != NONE && self.mounted(cur) {
            cur = if down {
                self.next_sibling(cur)
            } else {
                self.prev_sibling(cur)
            };
        }
        (cur != NONE).then_some(cur)
    }

    #[inline]
    pub fn begin(&self, mut node: u32, down: bool) -> u32 {
        if !down && !self.links.is_empty() && self.mounts.is_empty() {
            while self.links[node as usize].first != NONE {
                node = self.links[self.links[node as usize].first as usize].prev;
            }
            return node;
        }
        while !down && let Some(kid) = self.kid(node, false) {
            node = kid;
        }
        node
    }

    #[inline]
    pub fn step_masked(&self, node: u32, start: u32, mask: u32) -> u32 {
        let limit = self.nodes[start as usize].end;
        let mut cur = if self.might_match_id(node, mask) {
            node + 1
        } else {
            self.nodes[node as usize].end
        };
        while cur < limit {
            if self.mounted(cur) || !self.might_match_id(cur, mask) {
                cur = self.nodes[cur as usize].end;
            } else {
                return cur;
            }
        }
        NONE
    }

    #[inline]
    pub fn step(&self, mut node: u32, start: u32, down: bool) -> u32 {
        if !down && self.mounts.is_empty() {
            if self.links.is_empty() {
                return if node == start { NONE } else { node - 1 };
            }
            let parent = self.nodes[node as usize].parent;
            return if node == start || parent == NONE {
                NONE
            } else if node == self.links[parent as usize].first {
                parent
            } else {
                self.begin(self.links[node as usize].prev, false)
            };
        }
        if self.links.is_empty() && down {
            let (limit, mut cur) = (self.nodes[start as usize].end, node + 1);
            while cur < limit && self.mounted(cur) {
                cur = self.nodes[cur as usize].end;
            }
            return if cur < limit { cur } else { NONE };
        }
        if down && let Some(kid) = self.kid(node, true) {
            return kid;
        }
        while node != start && self.nodes[node as usize].parent != NONE {
            let parent = self.nodes[node as usize].parent;
            let mut sib = node;
            loop {
                sib = if down {
                    self.next_sibling(sib)
                } else {
                    self.prev_sibling(sib)
                };
                if sib == NONE || !self.mounted(sib) {
                    break;
                }
            }
            match (sib, down) {
                (NONE, true) => node = parent,
                (NONE, false) => return parent,
                (s, true) => return s,
                (s, false) => return self.begin(s, false),
            }
        }
        NONE
    }

    pub fn order(&self, start: u32) -> Vec<u32> {
        std::iter::successors(Some(start), |&n| {
            let nx = self.step(n, start, true);
            (nx != NONE).then_some(nx)
        })
        .filter(|&n| n != start || !self.mounted(n))
        .collect()
    }

    pub fn copy(&mut self, src: Option<&Tree>, node: u32, parent: u32, shift: u32) -> u32 {
        let order = src.unwrap_or(self).order(node);
        let mut remap = FxHashMap::default();
        for id in order {
            let source = src.unwrap_or(self);
            let raw = source.nodes[id as usize];
            let (lo, hi) = source.span(id);
            let span = (lo + shift, hi + shift);
            let tp = remap.get(&raw.parent).copied().unwrap_or(parent);
            let cid = if let Some(s) = src {
                self.add(tp, s.kind(id), s.field(id), s.sym(id), raw.flags, span)
            } else {
                self.add_raw(tp, raw, span)
            };
            remap.insert(id, cid);
        }
        let tags: Vec<_> = src
            .unwrap_or(self)
            .tags
            .iter()
            .filter_map(|(&(n, k), &v)| remap.get(&n).map(|&c| (c, k, v)))
            .collect();
        for (cid, k, v) in tags {
            self.set_tag(cid, k, v);
        }
        remap[&node]
    }

    pub fn graft(&mut self, seat: u32, kind: Sym, sub: &Tree, scope: u32) {
        let (flags, span) = (self.nodes[seat as usize].flags, self.span(seat));
        let mount_node = self.add(
            seat,
            kind,
            Sym::EMPTY,
            Sym::EMPTY,
            (flags & NAMED_FLAG) | SYNTH | MOUNTED_FLAG,
            span,
        );
        self.set_tag(mount_node, MOUNT_ROOT, TRUE);
        let root_copy = self.copy(Some(sub), sub.root, mount_node, span.0);
        self.set_tag(root_copy, ROOT, TRUE);
        self.mounts.push((mount_node, scope));
    }

    pub fn rebuild_cache(&mut self) {
        if self.nodes.is_empty() {
            self.subtree_mask.clear();
            return;
        }
        let kbits: Vec<u32> = self.vocab.iter().map(|&k| kind_bit(k)).collect();
        let mut mask: Vec<u32> = self
            .nodes
            .iter()
            .map(|n| kbits.get(n.kind as usize).copied().unwrap_or(0))
            .collect();
        let nodes = &self.nodes;
        let mut prop = |pos: usize| {
            let p = nodes[pos].parent;
            if p != NONE {
                mask[p as usize] |= mask[pos];
            }
        };
        if self.links.is_empty() {
            (1..nodes.len()).rev().for_each(prop);
        } else {
            preorder(self.root, |n, s| s.extend(self.kids(n)))
                .into_iter()
                .rev()
                .for_each(|n| prop(n as usize));
        }
        self.kind_mask = mask[self.root as usize];
        self.subtree_mask = mask;
    }

    pub fn freeze(&mut self, tree_id: u32, allow_remap: bool) -> Option<ColdData> {
        self.sym_map = FxHashMap::default();
        let mut cold = self.cold.take();
        if self.nodes.is_empty()
            || self.links.is_empty()
            || (self.root == 0 && self.nodes[0].end == self.nodes.len() as u32)
        {
            self.links = Vec::new();
        } else if allow_remap {
            self.compact_frozen(tree_id, cold.as_mut());
        }
        if !self.nodes.is_empty() && self.subtree_mask.is_empty() {
            self.rebuild_cache();
        }
        if self.nodes.capacity() > self.nodes.len() + 32 {
            self.nodes.shrink_to_fit();
        }
        if self.syms.capacity() > self.syms.len() + 16 {
            self.syms.shrink_to_fit();
        }
        if self.vocab.capacity() > self.vocab.len() + 16 {
            self.vocab.shrink_to_fit();
        }
        if self.tags.capacity() > self.tags.len() * 2 + 8 {
            self.tags.shrink_to_fit();
        }
        cold
    }

    fn compact_frozen(&mut self, tree_id: u32, cold: Option<&mut ColdData>) {
        let live = preorder(self.root, |n, s| s.extend(self.kids(n)));
        if self.root == 0
            && live.len() == self.nodes.len()
            && live.iter().enumerate().all(|(i, &id)| i as u32 == id)
        {
            compute_ends(&mut self.nodes);
            self.links = Vec::new();
            self.subtree_mask.clear();
            return;
        }
        let mut remap = vec![NONE; self.nodes.len()];
        for (new_pos, &old_pos) in live.iter().enumerate() {
            remap[old_pos as usize] = new_pos as u32;
        }
        let map_id = |id: u32| if id == NONE { NONE } else { remap[id as usize] };
        if self.tags.iter().any(|(&(old, _), &v)| {
            remap[old as usize] != NONE
                && v.loc()
                    .is_some_and(|l| l.tree == tree_id && map_id(l.node) == NONE)
        }) {
            return;
        }
        let mut new_nodes: Vec<Node> = live
            .iter()
            .map(|&old| Node {
                parent: map_id(self.nodes[old as usize].parent),
                ..self.nodes[old as usize]
            })
            .collect();
        compute_ends(&mut new_nodes);
        if live.len() * 4 < self.nodes.len() * 3 {
            compact_syms(&mut self.syms, |m| {
                for n in &mut new_nodes {
                    n.sym = m(n.sym);
                }
            });
            compact_syms(&mut self.vocab, |m| {
                for n in &mut new_nodes {
                    n.kind = m(n.kind as u32) as u16;
                    n.field = m(n.field as u32) as u16;
                }
            });
        }
        if let Some(cold) = cold {
            cold.spans = live.iter().map(|&o| cold.span(o)).collect();
        }
        self.tags = std::mem::take(&mut self.tags)
            .into_iter()
            .filter_map(|((old, k), v)| {
                let nid = remap[old as usize];
                (nid != NONE).then(|| {
                    (
                        (nid, k),
                        v.map_loc(|l| {
                            if l.tree == tree_id {
                                Loc::new(tree_id, map_id(l.node))
                            } else {
                                l
                            }
                        }),
                    )
                })
            })
            .collect();
        for m in &mut self.mounts {
            m.0 = map_id(m.0);
        }
        (self.nodes, self.root, self.links) = (new_nodes, 0, Vec::new());
        self.subtree_mask.clear();
    }

    #[inline]
    pub fn tag(&self, id: u32, key: Sym) -> Option<Val> {
        let node = &self.nodes[id as usize];
        match key {
            NAMED => return (node.flags & NAMED_FLAG != 0).then_some(TRUE),
            LABELLED => return (node.flags & SYNTH != 0 && node.sym != 0).then_some(TRUE),
            _ => {
                let bit = self.tag_flag(key);
                if bit != 0 {
                    return (node.flags & bit != 0).then_some(TRUE);
                }
            }
        }
        self.tags.get(&(id, key)).copied()
    }

    pub fn hot_bytes(&self) -> usize {
        cap_bytes(&self.vocab)
            + cap_bytes(&self.syms)
            + cap_bytes(&self.nodes)
            + cap_bytes(&self.links)
            + cap_bytes(&self.mounts)
            + cap_bytes(&self.subtree_mask)
            + map_bytes(&self.tags)
            + map_bytes(&self.sym_map)
    }
}
