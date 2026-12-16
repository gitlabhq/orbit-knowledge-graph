use std::any::{Any, TypeId};
use std::fmt;
use std::io::Write;
use std::ops::Deref;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::symbols::{LABELLED, NAMED, Sym, SymStr};
use crate::base::val::{Loc, Val, Vals};
use crate::program::{Outcome, Program};
use crate::session::{DepKey, Edge, MemoEntry, MemoKey, Session, SubtreeSlice};
use crate::tree::{ColdData, NONE, SYNTH, Tree};

pub const MAX_REENTRY_DEPTH: u32 = 32;

pub struct Args<'a> {
    pub pos: &'a [Vals],
    pub named_keys: &'a [Sym],
    pub named_vals: &'a [Vals],
}

impl<'a> Args<'a> {
    #[inline]
    pub fn arg(&self, pos: usize) -> &'a [Val] {
        self.pos.get(pos).map_or(&[], Vals::as_slice)
    }

    #[inline]
    pub fn live(&self, pos: usize) -> impl Iterator<Item = Val> + 'a {
        self.arg(pos).iter().copied().filter(|&v| v != Val::Stop)
    }

    #[inline]
    pub fn named(&self, sym: Sym) -> Option<&'a [Val]> {
        self.named_keys
            .iter()
            .position(|&k| k == sym)
            .map(|i| self.named_vals[i].as_slice())
    }
}

pub type Native = fn(&mut Cx<'_>, &Args<'_>) -> Vals;
pub type EvalStats = [(u64, u64); 4];
pub type OutcomeCounts = [u64; 4];

#[derive(Default)]
pub(crate) struct ProfAcc {
    pub eval_stats: Vec<EvalStats>,
    pub native_stats: Vec<(u64, u64)>,
    pub slow: Vec<(u32, u64)>,
    pub sample_tick: u64,
}

impl ProfAcc {
    pub(crate) fn new(funcs: usize, natives: usize, seed: u64) -> Self {
        Self {
            eval_stats: vec![EvalStats::default(); funcs],
            native_stats: vec![(0, 0); natives],
            slow: Vec::new(),
            sample_tick: seed,
        }
    }

    #[inline]
    pub(crate) fn sample_now(&mut self) -> Option<Duration> {
        self.sample_tick = self.sample_tick.wrapping_add(1);
        (self.sample_tick & 63 == 0).then(|| ThreadTime::now().as_duration())
    }

    #[inline]
    pub(crate) fn sample_ns(started: Duration) -> u64 {
        ThreadTime::now()
            .as_duration()
            .saturating_sub(started)
            .as_nanos() as u64
            * 64
    }

    pub(crate) fn push_slow(&mut self, item: u32, ns: u64) {
        if self.slow.len() == 5 && ns <= self.slow[4].1 {
            return;
        }
        self.slow.push((item, ns));
        self.slow.sort_unstable_by_key(|a| std::cmp::Reverse(a.1));
        self.slow.truncate(5);
    }

    pub(crate) fn merge(&mut self, other: Self) {
        for (dst, src) in self.eval_stats.iter_mut().zip(other.eval_stats) {
            for (d, s) in dst.iter_mut().zip(src) {
                d.0 += s.0;
                d.1 += s.1;
            }
        }
        for (dst, src) in self.native_stats.iter_mut().zip(other.native_stats) {
            dst.0 += src.0;
            dst.1 += src.1;
        }
        for (item, ns) in other.slow {
            self.push_slow(item, ns);
        }
    }
}

#[derive(Clone, Debug)]
pub enum TextVal<'a> {
    Borrowed(&'a str),
    Resolved(SymStr),
    Owned(String),
}

impl TextVal<'_> {
    #[inline]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(text) => text,
            Self::Resolved(sym) => sym.as_str(),
            Self::Owned(text) => text.as_str(),
        }
    }

    #[inline]
    pub fn into_owned(self) -> String {
        match self {
            Self::Owned(text) => text,
            other => other.as_str().to_owned(),
        }
    }
}

impl Deref for TextVal<'_> {
    type Target = str;

    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for TextVal<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub struct BoundPlan {
    pub program: Program,
    pub natives: Vec<Native>,
}

impl BoundPlan {
    #[inline]
    pub fn func_count(&self) -> usize {
        self.program.funcs.len()
    }
}

pub(crate) struct Closure {
    pub func: u32,
    pub caps: SmallVec<[Vals; 2]>,
}

pub(crate) struct BoundPat {
    pub pat: u32,
    pub caps: SmallVec<[Vals; 2]>,
}

pub(crate) struct Memo {
    pub func: u32,
    pub batch: bool,
    pub call_hash: u64,
    pub depth: usize,
    pub dep: DepFrame,
    pub wrote_mark: usize,
    pub out_mark: usize,
    pub saved_low: usize,
    pub start_steps: u64,
    pub started: Option<Duration>,
    pub had_cycle: bool,
    pub cache: bool,
}

pub(crate) struct Batch {
    pub func: u32,
    pub items: Vals,
    pub next: usize,
    pub rest: SmallVec<[Vals; 3]>,
    pub out: Vals,
}

pub(crate) struct Frame {
    pub bp: usize,
    pub pc: usize,
    pub entry: usize,
    pub arity: usize,
    pub locals: usize,
    pub closure_mark: usize,
    pub pat_mark: usize,
    pub memo: Option<Memo>,
    pub batch: u32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DepFrame {
    pub dep_keys_mark: usize,
    pub prev_dk_floor: usize,
    pub prev_dk_tree: Option<u32>,
    pub dep_memos_mark: usize,
    pub prev_dm_floor: usize,
}

pub struct ActiveCall {
    pub key: MemoKey,
    pub value: Vals,
    pub reentered: bool,
    pub prev_hash: u32,
}

pub(crate) enum Stage {
    Tag(Loc, Sym, Val),
    Kid(Loc, u32),
}

pub(crate) type L1Entry = (TypeId, u64, Arc<dyn Any + Send + Sync>);

#[derive(Default)]
pub(crate) struct Scratch {
    pub anchor: Loc,
    pub mutated: bool,
    pub tagged: FxHashSet<Sym>,
    pub local_subtrees: FxHashMap<u64, Arc<SubtreeSlice>>,
    pub wrote: Vec<Edge>,
    pub out: Vec<u8>,
    pub in_emit: bool,
    pub tmp_buf: Vec<u8>,
    pub tmp_spans: Vec<(u32, u32)>,
    pub counts: OutcomeCounts,
    pub cut_reason: &'static str,
    pub stack: Vec<Vals>,
    pub frames: Vec<Frame>,
    pub batches: Vec<Batch>,
    pub closures: Vec<Closure>,
    pub pats: Vec<BoundPat>,
    pub l1: [Option<L1Entry>; 8],
    pub reentry_depth: u32,
    pub busy_hash: Vec<u64>,
    pub busy: Vec<ActiveCall>,
    pub busy_counts: Vec<u32>,
    pub busy_head: FxHashMap<u64, u32>,
    pub dep_keys: Vec<DepKey>,
    pub dk_floor: usize,
    pub dk_tree: Option<u32>,
    pub dep_memos: Vec<Arc<MemoEntry>>,
    pub dm_floor: usize,
    pub low: usize,
    pub busy_funcs: SmallVec<[(u32, bool); 8]>,
    pub staged: Vec<Stage>,
    pub steps: u64,
}

impl Scratch {
    pub(crate) fn tmp_bytes(&self, id: u32) -> &[u8] {
        let (offset, len) = self.tmp_spans[id as usize];
        &self.tmp_buf[offset as usize..(offset + len) as usize]
    }

    pub(crate) fn str_val(&mut self, session: &Session, text: &str) -> Option<Val> {
        if text.is_empty() {
            return None;
        }
        if !self.in_emit {
            return Some(Val::Str(session.intern(text)));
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
    pub(crate) cur_tree: Option<Arc<Tree>>,
    pub(crate) last_tree: Option<(u32, Arc<Tree>)>,
    pub(crate) last_cold: Option<(u32, Arc<ColdData>)>,
    pub cur_item: u32,
    pub(crate) cur_tree_ver: u32,
    pub phase_idx: u16,
    pub scope: usize,
    pub track_deps: bool,
    pub cache_memos: bool,
    pub(crate) deadline: Option<Instant>,
    pub(crate) prof: Option<&'a mut ProfAcc>,
    pub(crate) s: Scratch,
}

pub enum TreeRef<'a> {
    Borrowed(&'a Tree),
    Owned(Arc<Tree>),
}

impl Deref for TreeRef<'_> {
    type Target = Tree;

    #[inline]
    fn deref(&self) -> &Tree {
        match self {
            Self::Borrowed(tree) => tree,
            Self::Owned(tree) => tree,
        }
    }
}

struct LineStarts(Box<[u32]>);

#[inline]
fn cold_node_text<'a>(
    cur_item: u32,
    local_tree: &'a Option<Tree>,
    last_cold: &'a Option<(u32, Arc<ColdData>)>,
    loc: Loc,
) -> &'a str {
    match local_tree
        .as_ref()
        .filter(|_| loc.tree == cur_item)
        .and_then(|local| local.cold.as_ref())
    {
        Some(cold) => cold.source_text(loc.node),
        None => last_cold
            .as_ref()
            .expect("last_cold")
            .1
            .source_text(loc.node),
    }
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
        let deadline =
            (cfg.budget_ms > 0).then(|| Instant::now() + Duration::from_millis(cfg.budget_ms));
        let cur_tree = (cur_item != u32::MAX).then(|| session.tree(cur_item));
        let cur_tree_ver = if cur_item != u32::MAX {
            session.rel.version(DepKey::Tree(cur_item))
        } else {
            0
        };
        let cache_memos = track_deps
            && !plan
                .program
                .phases
                .get(phase_idx as usize)
                .is_some_and(|p| p.exclusive);
        Self {
            plan,
            session,
            local_tree: None,
            cur_tree,
            last_tree: None,
            last_cold: None,
            cur_item,
            cur_tree_ver,
            phase_idx,
            scope,
            track_deps,
            cache_memos,
            deadline,
            prof: None,
            s: Scratch {
                low: usize::MAX,
                ..Default::default()
            },
        }
    }

    pub(crate) fn with_prof(mut self, prof: Option<&'a mut ProfAcc>) -> Self {
        self.prof = prof;
        self
    }

    #[inline]
    pub(crate) fn sample_now(&mut self) -> Option<Duration> {
        self.prof.as_deref_mut()?.sample_now()
    }

    #[inline]
    pub fn intern(&self, text: &str) -> Sym {
        self.session.intern(text)
    }

    #[inline]
    pub fn resolve(&self, sym: Sym) -> SymStr {
        self.session.resolve(sym)
    }

    #[inline]
    pub fn tick(&mut self, cost: u64) -> bool {
        let prev = self.s.steps;
        self.s.steps = prev.saturating_add(cost);
        if self.is_cut() {
            return false;
        }
        if self.session.cfg.max_steps > 0 && self.s.steps > self.session.cfg.max_steps {
            self.s.cut_reason = "steps";
            return false;
        }
        if (prev >> 15) != (self.s.steps >> 15) {
            self.s.cut_reason = if self.session.aborted() {
                "abort"
            } else if self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                "timeout"
            } else if self.session.cfg.max_edges > 0
                && self.s.wrote.len() > self.session.cfg.max_edges
            {
                "edges"
            } else {
                self.s.cut_reason
            };
        }
        !self.is_cut()
    }

    pub fn cached<T: Send + Sync + 'static>(
        &mut self,
        key: u64,
        approx_bytes: impl FnOnce(&T) -> usize,
        init: impl FnOnce(&Self) -> T,
    ) -> Arc<T> {
        let tid = TypeId::of::<T>();
        for pos in 0..self.s.l1.len() {
            if let Some((t, k, hit)) = &self.s.l1[pos]
                && *t == tid
                && *k == key
                && let Ok(typed) = Arc::clone(hit).downcast::<T>()
            {
                if pos > 0 {
                    self.s.l1[..=pos].rotate_right(1);
                }
                return typed;
            }
        }
        let val = self.session.cached(key, approx_bytes, || init(self));
        self.s.l1.rotate_right(1);
        self.s.l1[0] = Some((tid, key, val.clone()));
        val
    }

    pub fn graft(&mut self, seat: Loc, mount_kind: Sym, sub: &Tree, scope: u32) {
        self.session.register_long_strings(&sub.long_strings);
        self.mark_mutated();
        self.local_tree_mut(seat.tree)
            .graft(seat.node, mount_kind, sub, scope);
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

    pub fn is_cut(&self) -> bool {
        !self.s.cut_reason.is_empty()
    }

    pub fn mark_mutated(&mut self) {
        self.s.mutated = true;
        self.s.local_subtrees.clear();
    }

    pub(crate) fn record(&mut self, slot: u32, outcome: Outcome, ns: u64) {
        let idx = outcome as usize;
        self.s.counts[idx] += 1;
        if let Some(prof) = self.prof.as_deref_mut()
            && let Some(stats) = prof.eval_stats.get_mut(slot as usize)
        {
            stats[idx].0 += 1;
            stats[idx].1 += ns;
        }
    }

    pub fn roots(&self, values: &[Val]) -> Vec<Loc> {
        let sees = &self.plan.program.scope_sees[self.scope];
        let mut out = Vec::new();
        for &val in values {
            match val {
                Val::Node(loc) | Val::Marked(loc) => out.push(loc),
                Val::Str(set_sym) => out.extend(
                    self.session
                        .set_members(set_sym, sees)
                        .map(|(tree_id, root, _)| Loc::new(tree_id, root)),
                ),
                _ => {}
            }
        }
        out
    }

    #[inline]
    pub fn local_clean(&self) -> bool {
        self.local_tree.is_none()
    }

    #[inline]
    pub(crate) fn dep_dirty(&self, key: DepKey) -> bool {
        match key {
            DepKey::Tree(tree_id) if tree_id == self.cur_item => self.s.mutated,
            DepKey::Tag(tree_id, tag) if tree_id == self.cur_item => {
                self.s.mutated || self.s.tagged.contains(&tag)
            }
            _ => false,
        }
    }

    #[inline]
    pub fn dep_version(&self, key: DepKey) -> u32 {
        match key {
            DepKey::Tree(tree_id) if tree_id == self.cur_item => self.cur_tree_ver,
            DepKey::Tag(tree_id, _) if tree_id == self.cur_item => self
                .cur_tree_ver
                .max(self.session.rel.versions.get(&key).copied().unwrap_or(0)),
            _ => self.session.rel.version(key),
        }
    }

    #[inline]
    pub fn read_key(&mut self, key: DepKey) {
        if !self.track_deps || matches!(key, DepKey::Tree(t) if self.s.dk_tree == Some(t)) {
            return;
        }
        self.record_dep_key(key);
    }

    #[cold]
    fn record_dep_key(&mut self, key: DepKey) {
        if let DepKey::Tree(t) = key {
            self.s.dk_tree = Some(t);
        }
        let slice = &self.s.dep_keys[self.s.dk_floor..];
        if !slice[slice.len().saturating_sub(8)..].contains(&key) {
            self.s.dep_keys.push(key);
        }
    }

    pub(crate) fn push_dep_frame(&mut self) -> DepFrame {
        let dk = self.s.dep_keys.len();
        let dm = self.s.dep_memos.len();
        DepFrame {
            dep_keys_mark: dk,
            prev_dk_floor: std::mem::replace(&mut self.s.dk_floor, dk),
            prev_dk_tree: self.s.dk_tree.take(),
            dep_memos_mark: dm,
            prev_dm_floor: std::mem::replace(&mut self.s.dm_floor, dm),
        }
    }

    pub(crate) fn push_dep_memo(&mut self, entry: Arc<MemoEntry>) {
        if !self.track_deps {
            return;
        }
        let list = &mut self.s.dep_memos;
        if list.len() == self.s.dm_floor
            || list.last().is_none_or(|last| !Arc::ptr_eq(last, &entry))
        {
            list.push(entry);
        }
    }

    pub(crate) fn take_deps(&mut self, frame: DepFrame) -> FxHashMap<DepKey, u32> {
        let mut map = FxHashMap::default();
        for idx in frame.dep_keys_mark..self.s.dep_keys.len() {
            let dep_key = self.s.dep_keys[idx];
            map.entry(dep_key)
                .or_insert_with(|| self.dep_version(dep_key));
        }
        self.s.dep_keys.truncate(frame.dep_keys_mark);
        self.s.dk_floor = frame.prev_dk_floor;
        self.s.dk_tree = frame.prev_dk_tree;
        if self.s.dep_memos.len() > frame.dep_memos_mark {
            let mut visited = FxHashSet::default();
            let mut stack: Vec<Arc<MemoEntry>> =
                self.s.dep_memos.drain(frame.dep_memos_mark..).collect();
            while let Some(entry) = stack.pop() {
                if !visited.insert(Arc::as_ptr(&entry) as usize) {
                    continue;
                }
                for &dep_key in &entry.deps {
                    map.entry(dep_key)
                        .or_insert_with(|| self.dep_version(dep_key));
                }
                for child in &entry.children {
                    if !visited.contains(&(Arc::as_ptr(child) as usize)) {
                        stack.push(Arc::clone(child));
                    }
                }
            }
        }
        self.s.dm_floor = frame.prev_dm_floor;
        map
    }

    #[inline]
    fn local(&self, tree_id: u32) -> Option<&Tree> {
        self.local_tree
            .as_ref()
            .filter(|_| tree_id == self.cur_item)
    }

    #[inline]
    fn cache_tree(&mut self, tree_id: u32) -> &Arc<Tree> {
        if !self
            .last_tree
            .as_ref()
            .is_some_and(|&(id, _)| id == tree_id)
        {
            self.last_tree = Some((tree_id, self.session.tree(tree_id)));
        }
        &self.last_tree.as_ref().expect("last_tree").1
    }

    #[inline]
    pub(crate) fn cur_tree_ref(&self) -> &Tree {
        match &self.local_tree {
            Some(local) => local,
            None => self.cur_tree.as_deref().expect("cur_tree"),
        }
    }

    #[inline]
    pub fn tree(&self, tree_id: u32) -> TreeRef<'_> {
        if let Some(local) = self.local(tree_id) {
            return TreeRef::Borrowed(local);
        }
        if tree_id == self.cur_item
            && let Some(ref cur) = self.cur_tree
        {
            return TreeRef::Borrowed(cur);
        }
        match &self.last_tree {
            Some((id, last)) if *id == tree_id => TreeRef::Borrowed(last),
            _ => TreeRef::Owned(self.session.tree(tree_id)),
        }
    }

    #[inline]
    pub(crate) fn tree_arc(&mut self, tree_id: u32) -> Arc<Tree> {
        if tree_id == self.cur_item
            && let Some(ref cur) = self.cur_tree
        {
            return Arc::clone(cur);
        }
        Arc::clone(self.cache_tree(tree_id))
    }

    #[inline]
    fn ensure_tree(&mut self, tree_id: u32) -> &Tree {
        if tree_id == self.cur_item {
            if let Some(ref local) = self.local_tree {
                return local;
            }
            if let Some(ref cur) = self.cur_tree {
                return cur;
            }
        }
        self.cache_tree(tree_id)
    }

    #[inline]
    fn ensure_cold(&mut self, tree_id: u32) -> &ColdData {
        if !self
            .last_cold
            .as_ref()
            .is_some_and(|&(id, _)| id == tree_id)
        {
            self.last_cold = Some((tree_id, self.session.cold(tree_id)));
        }
        &self.last_cold.as_ref().expect("last_cold").1
    }

    pub fn node_kind(&mut self, at: Loc) -> Sym {
        self.read_key(DepKey::Tree(at.tree));
        self.ensure_tree(at.tree).kind(at.node)
    }

    fn ensure_local_tree(&mut self, tree_id: u32) -> &mut Tree {
        debug_assert_eq!(tree_id, self.cur_item);
        self.local_tree.get_or_insert_with(|| {
            let mut cloned = match &self.cur_tree {
                Some(cur) => (**cur).clone(),
                None => (*self.session.tree(tree_id)).clone(),
            };
            cloned.born = vec![0; cloned.nodes.len() / 64 + 1];
            cloned
        })
    }

    pub fn local_tree_mut(&mut self, tree_id: u32) -> &mut Tree {
        let session = self.session;
        let tree = self.ensure_local_tree(tree_id);
        if tree.cold.is_none() {
            tree.cold = Some((*session.cold(tree_id)).clone());
        }
        tree.unfreeze();
        tree
    }

    pub fn raw_tag(&self, at: Loc, key: Sym) -> Option<Val> {
        self.tree(at.tree).tag(at.node, key)
    }

    pub fn node_tag(&mut self, at: Loc, key: Sym) -> Option<Val> {
        let dep = if key == NAMED || key == LABELLED {
            DepKey::Tree(at.tree)
        } else {
            DepKey::Tag(at.tree, key)
        };
        self.read_key(dep);
        self.ensure_tree(at.tree).tag(at.node, key)
    }

    pub fn span(&mut self, at: Loc) -> (u32, u32) {
        self.read_key(DepKey::Tree(at.tree));
        match self.local(at.tree).and_then(|local| local.cold.as_ref()) {
            Some(cold) => cold.span(at.node),
            None => self.ensure_cold(at.tree).span(at.node),
        }
    }

    pub fn position(&mut self, at: Loc, offset: u32, is_end: bool) -> [i64; 2] {
        self.read_key(DepKey::Tree(at.tree));
        if let Some(local) = self.local(at.tree)
            && let Some(cold) = local.cold.as_ref()
        {
            let lines = cold.line_starts();
            return cold.position_with_lines(&lines, local.trim, offset, is_end);
        }
        let trim = self.ensure_tree(at.tree).trim;
        let key = ((at.tree as u64) << 32) | (self.dep_version(DepKey::Tree(at.tree)) as u64);
        let lines: Arc<LineStarts> = self.cached(
            key,
            |l: &LineStarts| l.0.len() * 4 + 64,
            |cx| LineStarts(cx.session.cold(at.tree).line_starts()),
        );
        self.ensure_cold(at.tree)
            .position_with_lines(&lines.0, trim, offset, is_end)
    }

    pub fn line(&mut self, at: Loc) -> i64 {
        let (start, _) = self.span(at);
        self.position(at, start, false)[0]
    }

    pub fn set_tag(&mut self, at: Loc, key: Sym, val: Val) {
        let val = if matches!(val, Val::Tmp(_)) {
            Val::Str(self.symbol(val))
        } else {
            val
        };
        if self.raw_tag(at, key) == Some(val) {
            return;
        }
        self.ensure_local_tree(at.tree).set_tag(at.node, key, val);
        self.s.tagged.insert(key);
        self.s.local_subtrees.clear();
    }

    pub fn edges(
        &mut self,
        kind: u16,
        at: Loc,
        slot: usize,
    ) -> SmallVec<[(Loc, SmallVec<[Val; 4]>); 4]> {
        self.read_key(DepKey::edge(self.phase_idx, at, kind, slot as u32));
        self.session
            .rel
            .edges(&self.session.store, kind, at, slot, self.phase_idx)
    }

    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, attrs: &[Val]) {
        let resolved: SmallVec<[Val; 4]> =
            if self.s.in_emit && attrs.iter().any(|val| matches!(val, Val::Tmp(_))) {
                attrs
                    .iter()
                    .map(|&val| match val {
                        Val::Tmp(_) => Val::Str(self.symbol(val)),
                        other => other,
                    })
                    .collect()
            } else {
                SmallVec::from_slice(attrs)
            };
        self.s.wrote.push(Edge {
            phase: self.phase_idx,
            kind,
            from,
            to,
            attrs: resolved,
        });
    }

    #[inline]
    pub fn up(&mut self, at: Loc, depth: usize) -> Option<Loc> {
        self.read_key(DepKey::Tree(at.tree));
        if depth == 0 {
            return Some(at);
        }
        self.ensure_tree(at.tree)
            .ancestors(at.node)
            .nth(depth)
            .map(|node_id| Loc::new(at.tree, node_id))
    }

    fn resolve_node_sym(&mut self, loc: Loc) -> Option<Sym> {
        self.read_key(DepKey::Tree(loc.tree));
        let tree = self.ensure_tree(loc.tree);
        let node = &tree.nodes[loc.node as usize];
        if node.sym != 0 || node.flags & SYNTH != 0 {
            return Some(tree.sym(loc.node));
        }
        let has_local_cold = loc.tree == self.cur_item
            && self
                .local_tree
                .as_ref()
                .is_some_and(|local| local.cold.is_some());
        if !has_local_cold {
            self.ensure_cold(loc.tree);
        }
        None
    }

    pub(crate) fn node_text_eq(&mut self, loc: Loc, lit_sym: Sym) -> bool {
        match self.resolve_node_sym(loc) {
            Some(sym) => sym == lit_sym,
            None => {
                let text = cold_node_text(self.cur_item, &self.local_tree, &self.last_cold, loc);
                *self.session.resolve(lit_sym) == *text
            }
        }
    }

    pub fn text(&mut self, val: Val) -> TextVal<'_> {
        match val {
            Val::Str(sym) => TextVal::Resolved(self.session.resolve(sym)),
            Val::Tmp(tmp_id) => {
                TextVal::Borrowed(std::str::from_utf8(self.s.tmp_bytes(tmp_id)).unwrap_or(""))
            }
            Val::Int(num) => TextVal::Owned(num.to_string()),
            Val::Node(loc) | Val::Marked(loc) => match self.resolve_node_sym(loc) {
                Some(sym) => TextVal::Resolved(self.session.resolve(sym)),
                None => TextVal::Borrowed(cold_node_text(
                    self.cur_item,
                    &self.local_tree,
                    &self.last_cold,
                    loc,
                )),
            },
            Val::Stop | Val::Code(_) | Val::Pat(_) => TextVal::Borrowed(""),
        }
    }

    pub fn write_out(&mut self, val: Val) {
        match val {
            Val::Int(num) => {
                let _ = write!(&mut self.s.out, "{num}");
            }
            Val::Str(sym) => self
                .s
                .out
                .extend_from_slice(self.session.resolve(sym).as_bytes()),
            Val::Tmp(tmp_id) => {
                let (o, l) = self.s.tmp_spans[tmp_id as usize];
                self.s
                    .out
                    .extend_from_slice(&self.s.tmp_buf[o as usize..(o + l) as usize]);
            }
            Val::Node(loc) | Val::Marked(loc) => match self.resolve_node_sym(loc) {
                Some(sym) => self
                    .s
                    .out
                    .extend_from_slice(self.session.resolve(sym).as_bytes()),
                None => {
                    let t = cold_node_text(self.cur_item, &self.local_tree, &self.last_cold, loc);
                    self.s.out.extend_from_slice(t.as_bytes());
                }
            },
            Val::Stop | Val::Code(_) | Val::Pat(_) => {}
        }
    }

    pub fn str_of(&mut self, val: Val) -> Option<Val> {
        match val {
            Val::Str(sym) => (!sym.is_empty()).then_some(val),
            Val::Tmp(tmp_id) => (!self.s.tmp_bytes(tmp_id).is_empty()).then_some(val),
            Val::Int(num) => self.s.str_val(self.session, &num.to_string()),
            Val::Node(loc) | Val::Marked(loc) => match self.resolve_node_sym(loc) {
                Some(sym) if !self.s.in_emit => (!sym.is_empty()).then_some(Val::Str(sym)),
                Some(sym) => self.s.str_val(self.session, &self.session.resolve(sym)),
                None => self.s.str_val(
                    self.session,
                    cold_node_text(self.cur_item, &self.local_tree, &self.last_cold, loc),
                ),
            },
            Val::Stop | Val::Code(_) | Val::Pat(_) => None,
        }
    }

    pub fn str_val(&mut self, text: &str) -> Option<Val> {
        self.s.str_val(self.session, text)
    }

    pub fn symbol(&mut self, val: Val) -> Sym {
        match val {
            Val::Str(sym) => sym,
            Val::Node(loc) | Val::Marked(loc) => self.resolve_node_sym(loc).unwrap_or_else(|| {
                self.session.intern(cold_node_text(
                    self.cur_item,
                    &self.local_tree,
                    &self.last_cold,
                    loc,
                ))
            }),
            Val::Stop | Val::Code(_) | Val::Pat(_) => Sym::EMPTY,
            other => {
                let session = self.session;
                session.intern(&self.text(other))
            }
        }
    }

    #[inline]
    pub(crate) fn apply_staged(&mut self) {
        if !self.s.staged.is_empty() {
            self.apply_staged_slow();
        }
    }

    #[cold]
    fn apply_staged_slow(&mut self) {
        let mut staged = std::mem::take(&mut self.s.staged);
        let mut mutated = false;
        for item in staged.drain(..) {
            match item {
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
        self.s.staged = staged;
    }
}
