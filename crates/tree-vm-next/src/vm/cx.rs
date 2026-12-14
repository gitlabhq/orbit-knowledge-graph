use std::borrow::Cow;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::base::symbols::{LABELLED, NAMED, SymbolTable};
use crate::base::val::{Loc, Val, Vals};
use crate::ir::{Call, Env, Outcome, PlanIr};
use crate::session::{DepKey, Edge, Session, SubtreeSlice};
use crate::tree::{NONE, Node, SYNTH, Tree};

pub type Native = fn(&mut Cx<'_>, &Call, &mut Env) -> Vals;
pub type MountFn<'a> =
    dyn Fn(u32, &str, &str, &str, &SymbolTable) -> Option<(Tree, u32)> + Sync + 'a;

pub struct BoundPlan {
    pub ir: PlanIr,
    pub natives: Vec<Native>,
}

impl BoundPlan {
    #[inline]
    pub fn func_count(&self) -> usize {
        self.ir.defines.len() + self.natives.len()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct DepFrame {
    pub dep_keys_mark: usize,
    pub dep_memos_mark: usize,
    pub prev_dk_floor: usize,
    pub prev_dm_floor: usize,
}

impl DepFrame {
    pub const ZERO: Self = Self {
        dep_keys_mark: 0,
        dep_memos_mark: 0,
        prev_dk_floor: 0,
        prev_dm_floor: 0,
    };
}

pub struct ActiveCall {
    pub func: u32,
    pub key: SmallVec<[Val; 8]>,
    pub value: Vals,
    pub reentered: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct EvalStats(pub [(u64, u64); 3]);

impl EvalStats {
    pub fn record(&mut self, outcome: Outcome, ns: u64) {
        let slot = &mut self.0[outcome as usize];
        slot.0 += 1;
        slot.1 += ns;
    }

    pub fn add(&mut self, other: Self) {
        for (dst, src) in self.0.iter_mut().zip(other.0) {
            dst.0 += src.0;
            dst.1 += src.1;
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct OutcomeCounts {
    pub hits: u64,
    pub misses: u64,
    pub cycles: u64,
}

impl OutcomeCounts {
    pub fn record(&mut self, outcome: Outcome) {
        match outcome {
            Outcome::Hit => self.hits += 1,
            Outcome::Miss => self.misses += 1,
            Outcome::Cycle => self.cycles += 1,
        }
    }

    pub fn add(&mut self, other: Self) {
        self.hits += other.hits;
        self.misses += other.misses;
        self.cycles += other.cycles;
    }
}

pub(crate) enum Stage {
    Tag(Loc, u32, Val),
    Kid(Loc, u32),
}

#[derive(Default)]
pub(crate) struct Scratch {
    pub anchor: Loc,
    pub local_tree_rev: u32,
    pub local_tag_vers: FxHashMap<u32, u32>,
    pub local_subtrees: FxHashMap<u64, Arc<SubtreeSlice>>,
    pub wrote: Vec<Edge>,
    pub out: Vec<u8>,
    pub in_emit: bool,
    pub tmp_buf: Vec<u8>,
    pub tmp_spans: Vec<(u32, u32)>,
    pub mounts: Vec<(Loc, String, String)>,
    pub counts: OutcomeCounts,
    pub cut_reason: &'static str,
    pub eval_stats: Vec<EvalStats>,
    pub verified: FxHashMap<u32, bool>,
    pub busy_hash: Vec<u64>,
    pub busy: Vec<ActiveCall>,
    pub dep_keys: Vec<(DepKey, u32)>,
    pub dep_memos: Vec<u32>,
    pub dk_floor: usize,
    pub dm_floor: usize,
    pub low: usize,
    pub busy_funcs: SmallVec<[u32; 8]>,
    pub no_crag: bool,
    pub staged: Vec<Stage>,
    pub steps: u64,
}

impl Scratch {
    pub(crate) fn tmp_bytes(&self, id: u32) -> &[u8] {
        let (offset, len) = self.tmp_spans[id as usize];
        &self.tmp_buf[offset as usize..(offset + len) as usize]
    }

    pub(crate) fn str_val(&mut self, symbols: &SymbolTable, text: &str) -> Option<Val> {
        if text.is_empty() {
            return None;
        }
        if !self.in_emit {
            return Some(Val::Sym(symbols.intern(text)));
        }
        let offset = self.tmp_buf.len() as u32;
        let id = self.tmp_spans.len() as u32;
        self.tmp_buf.extend_from_slice(text.as_bytes());
        self.tmp_spans.push((offset, text.len() as u32));
        Some(Val::Tmp(id))
    }
}

pub struct Cx<'a> {
    pub plan: &'a BoundPlan,
    pub session: &'a Session,
    pub(crate) local_tree: Option<Tree>,
    pub cur_item: u32,
    pub phase_idx: u16,
    pub scope: usize,
    pub track_deps: bool,
    pub(crate) deadline: Option<Instant>,
    pub(crate) s: Scratch,
}

pub(crate) fn push_unique<T: PartialEq>(list: &mut Vec<T>, floor: usize, item: T) {
    if list.len() == floor || list.last() != Some(&item) {
        list.push(item);
    }
}

pub(crate) fn tree_ref<'a>(
    local: &'a Option<Tree>,
    cur_item: u32,
    session: &'a Session,
    tree_id: u32,
) -> &'a Tree {
    local
        .as_ref()
        .filter(|_| tree_id == cur_item)
        .unwrap_or(&session.items[tree_id as usize].tree)
}

impl<'a> Cx<'a> {
    pub(crate) fn new(
        plan: &'a BoundPlan,
        session: &'a Session,
        cur_item: u32,
        phase_idx: u16,
        scope: usize,
        track_deps: bool,
    ) -> Self {
        let cfg = &session.cfg;
        let eval_stats = if cfg.observe {
            vec![EvalStats::default(); plan.func_count() + 1]
        } else {
            Vec::new()
        };
        let deadline =
            (cfg.budget_ms > 0).then(|| Instant::now() + Duration::from_millis(cfg.budget_ms));
        Self {
            plan,
            session,
            local_tree: None,
            cur_item,
            phase_idx,
            scope,
            track_deps,
            deadline,
            s: Scratch {
                low: usize::MAX,
                eval_stats,
                ..Default::default()
            },
        }
    }

    #[inline]
    pub fn symbols(&self) -> &'a SymbolTable {
        &self.session.symbols
    }

    #[inline]
    pub fn intern(&self, text: &str) -> u32 {
        self.session.symbols.intern(text)
    }

    #[inline]
    pub fn resolve(&self, sym: u32) -> &'a str {
        self.session.symbols.resolve(sym)
    }

    #[inline]
    pub fn add_steps(&mut self, delta: u64) {
        self.s.steps += delta;
    }

    pub fn with_transient_strings<R>(&mut self, body: impl FnOnce(&mut Self) -> R) -> R {
        let prev_in_emit = std::mem::replace(&mut self.s.in_emit, true);
        let buf_mark = self.s.tmp_buf.len();
        let spans_mark = self.s.tmp_spans.len();
        let result = body(self);
        self.s.tmp_buf.truncate(buf_mark);
        self.s.tmp_spans.truncate(spans_mark);
        self.s.in_emit = prev_in_emit;
        result
    }

    pub fn queue_mount(&mut self, seat: Loc, text: String, grammar: String) {
        self.s.mounts.push((seat, text, grammar));
    }

    pub fn is_cut(&self) -> bool {
        !self.s.cut_reason.is_empty()
    }

    pub fn mark_mutated(&mut self) {
        self.s.local_tree_rev = self.s.local_tree_rev.wrapping_add(1);
        self.s.verified.clear();
    }

    pub(crate) fn record(&mut self, slot: u32, outcome: Outcome, ns: u64) {
        self.s.counts.record(outcome);
        if let Some(stats) = self.s.eval_stats.get_mut(slot as usize) {
            stats.record(outcome, ns);
        }
    }

    pub fn roots(&self, values: &[Val]) -> Vec<Loc> {
        let sees = &self.plan.ir.scopes[self.scope].sees;
        let mut out = Vec::new();
        for &val in values {
            match val {
                Val::Node(loc) | Val::Marked(loc) => out.push(loc),
                Val::Sym(set_sym) => out.extend(
                    self.session
                        .set_members(set_sym, sees)
                        .map(|(tree_id, root, _)| Loc::new(tree_id, root)),
                ),
                _ => {}
            }
        }
        out
    }

    pub(crate) fn local_delta(&self, key: DepKey) -> u32 {
        match key {
            DepKey::Tree(tree_id) if tree_id == self.cur_item => self.s.local_tree_rev,
            DepKey::Tag(tree_id, tag) if tree_id == self.cur_item => {
                let tag_ver = if self.s.local_tag_vers.is_empty() {
                    0
                } else {
                    self.s.local_tag_vers.get(&tag).copied().unwrap_or(0)
                };
                self.s.local_tree_rev.wrapping_add(tag_ver)
            }
            _ => 0,
        }
    }

    pub fn dep_version(&self, key: DepKey) -> u32 {
        let base = self.session.rel.version(key);
        let delta = self.local_delta(key);
        if delta > 0 {
            base.wrapping_add(0x8000_0000).wrapping_add(delta)
        } else {
            base
        }
    }

    #[inline]
    pub fn read_key(&mut self, key: DepKey) {
        if !self.track_deps {
            return;
        }
        let ver = self.dep_version(key);
        push_unique(&mut self.s.dep_keys, self.s.dk_floor, (key, ver));
    }

    pub(crate) fn push_dep_frame(&mut self) -> DepFrame {
        let dep_keys_mark = self.s.dep_keys.len();
        let dep_memos_mark = self.s.dep_memos.len();
        let prev_dk_floor = std::mem::replace(&mut self.s.dk_floor, dep_keys_mark);
        let prev_dm_floor = std::mem::replace(&mut self.s.dm_floor, dep_memos_mark);
        DepFrame {
            dep_keys_mark,
            dep_memos_mark,
            prev_dk_floor,
            prev_dm_floor,
        }
    }

    pub(crate) fn take_deps(&mut self, frame: DepFrame) -> FxHashMap<DepKey, u32> {
        let map = self.session.crag.flatten_deps(
            &self.s.dep_keys[frame.dep_keys_mark..],
            &self.s.dep_memos[frame.dep_memos_mark..],
        );
        self.s.dep_keys.truncate(frame.dep_keys_mark);
        self.s.dep_memos.truncate(frame.dep_memos_mark);
        self.s.dk_floor = frame.prev_dk_floor;
        self.s.dm_floor = frame.prev_dm_floor;
        map
    }

    pub fn tree(&self, tree_id: u32) -> &Tree {
        tree_ref(&self.local_tree, self.cur_item, self.session, tree_id)
    }

    pub fn node(&mut self, at: Loc) -> Node<'_> {
        self.read_key(DepKey::Tree(at.tree));
        Node {
            tree: self.tree(at.tree),
            symbols: &self.session.symbols,
            id: at.node,
            ti: at.tree,
        }
    }

    pub fn local_tree_mut(&mut self, tree_id: u32) -> &mut Tree {
        debug_assert_eq!(tree_id, self.cur_item);
        self.local_tree.get_or_insert_with(|| {
            let mut cloned = self.session.items[tree_id as usize].tree.clone();
            cloned.born = vec![0; cloned.nodes.len() / 64 + 1];
            cloned
        })
    }

    pub fn node_tag(&mut self, at: Loc, key: u32) -> Option<Val> {
        let dep = if key == NAMED || key == LABELLED {
            DepKey::Tree(at.tree)
        } else {
            DepKey::Tag(at.tree, key)
        };
        self.read_key(dep);
        self.tree(at.tree).tag(at.node, key)
    }

    pub fn set_tag(&mut self, at: Loc, key: u32, val: Val) {
        let val = if matches!(val, Val::Tmp(_)) {
            Val::Sym(self.symbol(val))
        } else {
            val
        };
        let local = self.local_tree_mut(at.tree);
        if local.tag(at.node, key) != Some(val) {
            local.set_tag(at.node, key, val);
            *self.s.local_tag_vers.entry(key).or_default() += 1;
            self.s.verified.clear();
        }
    }

    pub fn edges(&mut self, kind: u16, at: Loc, slot: usize) -> SmallVec<[(Loc, &[Val]); 4]> {
        self.read_key(DepKey::edge(self.phase_idx, at, kind, slot as u32));
        self.session.rel.edges(kind, at, slot, self.phase_idx)
    }

    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, attrs: &[Val]) {
        assert!(!self.s.no_crag);
        let attrs_id = if self.s.in_emit && attrs.iter().any(|val| matches!(val, Val::Tmp(_))) {
            let resolved: SmallVec<[Val; 4]> = attrs
                .iter()
                .map(|&val| {
                    if matches!(val, Val::Tmp(_)) {
                        Val::Sym(self.symbol(val))
                    } else {
                        val
                    }
                })
                .collect();
            self.session.crag.vals.push(&resolved)
        } else {
            self.session.crag.vals.push(attrs)
        };
        self.s.wrote.push(Edge {
            kind,
            from,
            to,
            attrs: attrs_id,
        });
    }

    pub fn up(&mut self, at: Loc, depth: usize) -> Option<Loc> {
        self.node(at)
            .tree
            .ancestors(at.node)
            .nth(depth)
            .map(|node_id| Loc::new(at.tree, node_id))
    }

    pub fn owner(&mut self, at: Loc) -> Loc {
        self.read_key(DepKey::Tree(at.tree));
        let tree = self.tree(at.tree);
        let scope_kinds = &self.plan.ir.scope_kinds;
        let node_id = tree
            .owner
            .get(at.node as usize)
            .copied()
            .unwrap_or_else(|| {
                tree.ancestors(at.node)
                    .find(|&anc| {
                        scope_kinds.contains(&tree.nodes[anc as usize].spec.kind)
                            || tree.nodes[anc as usize].parent == NONE
                    })
                    .unwrap_or(at.node)
            });
        Loc::new(at.tree, node_id)
    }

    pub fn text(&mut self, val: Val) -> Cow<'_, str> {
        match val {
            Val::Sym(sym) => self.session.symbols.resolve(sym).into(),
            Val::Tmp(tmp_id) => std::str::from_utf8(self.s.tmp_bytes(tmp_id))
                .unwrap_or("")
                .into(),
            Val::Int(num) => num.to_string().into(),
            Val::Node(loc) | Val::Marked(loc) => self.node(loc).text().into(),
            Val::Stop => "".into(),
        }
    }

    pub fn write_out(&mut self, val: Val) {
        match val {
            Val::Int(num) => {
                let _ = write!(&mut self.s.out, "{num}");
            }
            Val::Sym(sym) => self
                .s
                .out
                .extend_from_slice(self.session.symbols.resolve(sym).as_bytes()),
            Val::Tmp(tmp_id) => {
                let (offset, len) = self.s.tmp_spans[tmp_id as usize];
                self.s
                    .out
                    .extend_from_slice(&self.s.tmp_buf[offset as usize..(offset + len) as usize]);
            }
            Val::Node(loc) | Val::Marked(loc) => {
                self.read_key(DepKey::Tree(loc.tree));
                let tree = tree_ref(&self.local_tree, self.cur_item, self.session, loc.tree);
                self.s
                    .out
                    .extend_from_slice(tree.text(loc.node, &self.session.symbols).as_bytes());
            }
            Val::Stop => {}
        }
    }

    pub fn str_of(&mut self, val: Val) -> Option<Val> {
        match val {
            Val::Sym(_) | Val::Tmp(_) => (!self.text(val).is_empty()).then_some(val),
            Val::Node(loc) | Val::Marked(loc) => {
                self.read_key(DepKey::Tree(loc.tree));
                let tree = tree_ref(&self.local_tree, self.cur_item, self.session, loc.tree);
                let text = tree.text(loc.node, &self.session.symbols);
                self.s.str_val(&self.session.symbols, text)
            }
            Val::Int(num) => self.s.str_val(&self.session.symbols, &num.to_string()),
            Val::Stop => None,
        }
    }

    pub fn str_val(&mut self, text: &str) -> Option<Val> {
        self.s.str_val(&self.session.symbols, text)
    }

    pub fn symbol(&mut self, val: Val) -> u32 {
        match val {
            Val::Sym(sym) => sym,
            Val::Tmp(tmp_id) => self
                .session
                .symbols
                .intern(std::str::from_utf8(self.s.tmp_bytes(tmp_id)).unwrap_or("")),
            Val::Int(num) => self.session.symbols.intern(&num.to_string()),
            Val::Node(loc) | Val::Marked(loc) => {
                self.read_key(DepKey::Tree(loc.tree));
                let tree = tree_ref(&self.local_tree, self.cur_item, self.session, loc.tree);
                let spec = &tree.nodes[loc.node as usize].spec;
                if spec.sym != 0 || spec.flags & SYNTH != 0 {
                    spec.sym
                } else {
                    let text = tree.text(loc.node, &self.session.symbols);
                    self.session.symbols.intern(text)
                }
            }
            Val::Stop => 0,
        }
    }

    pub(crate) fn apply_staged(&mut self) {
        let mut mutated = false;
        for staged in std::mem::take(&mut self.s.staged) {
            match staged {
                Stage::Tag(at, key, val) => self.set_tag(at, key, val),
                Stage::Kid(at, kid) => {
                    if !mutated {
                        self.mark_mutated();
                        mutated = true;
                    }
                    self.local_tree_mut(at.tree).splice(kid, at.node, NONE);
                }
            }
        }
    }
}
