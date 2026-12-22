use std::any::{Any, TypeId};
use std::fmt;
use std::io::Write;
use std::ops::Deref;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::symbols::{LABELLED, NAMED, ROOT, Sym, SymStr};
use crate::base::val::{Loc, Val, Vals};
use crate::program::{Outcome, Program};
use crate::session::{DepKey, Edge, MemoDeps, MemoEntry, MemoKey, Session, SubtreeSlice, kind_tag};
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
    pub call_stacks: FxHashMap<SmallVec<[u32; 8]>, (u64, u64)>,
    pub sample_tick: u64,
}

impl ProfAcc {
    pub(crate) fn new(funcs: usize, natives: usize, seed: u64) -> Self {
        Self {
            eval_stats: vec![EvalStats::default(); funcs],
            native_stats: vec![(0, 0); natives],
            slow: Vec::new(),
            call_stacks: FxHashMap::default(),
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
        for (stack, (calls, ns)) in other.call_stacks {
            let e = self.call_stacks.entry(stack).or_default();
            e.0 += calls;
            e.1 += ns;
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

pub(crate) struct Capture {
    pub id: u32,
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
    pub func: u32,
    pub bp: usize,
    pub pc: usize,
    pub entry: usize,
    pub arity: usize,
    pub locals: usize,
    pub cap_mark: usize,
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

pub(crate) struct CycleEntry {
    pub key: MemoKey,
    pub vals: Vals,
    pub wrote: SmallVec<[Edge; 2]>,
    pub out: Vec<u8>,
}

#[derive(Default)]
pub(crate) struct Scratch {
    pub anchor: Loc,
    pub mutated: bool,
    pub tagged: FxHashSet<Sym>,
    pub local_subtrees: FxHashMap<u64, Arc<SubtreeSlice>>,
    pub local_memo: FxHashMap<u64, Arc<MemoEntry>>,
    pub cycle_memo: FxHashMap<u64, CycleEntry>,
    pub cycle_floor: usize,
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
    pub captures: Vec<Capture>,
    pub l1: [Option<L1Entry>; 8],
    pub reentry_depth: u32,
    pub busy_hash: Vec<u64>,
    pub busy: Vec<ActiveCall>,
    pub busy_counts: Vec<u32>,
    pub busy_head: FxHashMap<u64, u32>,
    pub dep_keys: Vec<DepKey>,
    pub dk_floor: usize,
    pub dk_tree: Option<u32>,
    pub dep_memos: Vec<Arc<MemoDeps>>,
    pub dm_floor: usize,
    pub low: usize,
    pub staged: Vec<Stage>,
    pub steps: u64,
}

impl Scratch {
    pub(crate) fn tmp_bytes(&self, id: u32) -> &[u8] {
        let (offset, len) = self.tmp_spans[id as usize];
        &self.tmp_buf[offset as usize..(offset + len) as usize]
    }

    pub(crate) fn tmp_str(&self, id: u32) -> &str {
        std::str::from_utf8(self.tmp_bytes(id)).unwrap_or("")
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

pub(crate) enum CurTree {
    None,
    Shared(u32, Arc<Tree>),
    Local(u32, Box<Tree>),
}

pub(crate) struct TreeAccess {
    pub(crate) cur: CurTree,
    pub(crate) last_tree: [Option<(u32, Arc<Tree>)>; 8],
    pub(crate) last_cold: [Option<(u32, Arc<ColdData>)>; 8],
}

#[inline]
fn cache_slot<T>(
    slots: &mut [Option<(u32, Arc<T>)>; 8],
    id: u32,
    load: impl FnOnce() -> Arc<T>,
) -> &Arc<T> {
    let slot = &mut slots[(id as usize) & 7];
    if !slot.as_ref().is_some_and(|&(k, _)| k == id) {
        *slot = Some((id, load()));
    }
    &slot.as_ref().expect("slot").1
}

enum RawText<'a> {
    Sym(Sym),
    Str(&'a str),
    Tmp(u32),
    Int(i64),
    Empty,
}

impl TreeAccess {
    #[inline]
    pub(crate) fn cur_tree_ref(&self) -> &Tree {
        match &self.cur {
            CurTree::Local(_, t) => t,
            CurTree::Shared(_, t) => t,
            CurTree::None => unreachable!("cur_tree"),
        }
    }

    #[inline]
    pub(crate) fn tree(&mut self, session: &Session, id: u32) -> &Tree {
        match &self.cur {
            CurTree::Local(k, t) if *k == id => t,
            CurTree::Shared(k, t) if *k == id => t,
            _ => cache_slot(&mut self.last_tree, id, || session.tree(id)),
        }
    }

    #[inline]
    pub(crate) fn tree_arc(&mut self, session: &Session, id: u32) -> Arc<Tree> {
        if let CurTree::Shared(k, ref arc) = self.cur
            && k == id
        {
            return Arc::clone(arc);
        }
        Arc::clone(cache_slot(&mut self.last_tree, id, || session.tree(id)))
    }

    #[inline]
    pub(crate) fn cold(&mut self, session: &Session, id: u32) -> &ColdData {
        if let CurTree::Local(k, t) = &self.cur
            && *k == id
            && let Some(cold) = t.cold.as_ref()
        {
            return cold;
        }
        cache_slot(&mut self.last_cold, id, || session.cold(id))
    }

    #[inline]
    fn raw_text(&mut self, session: &Session, val: Val) -> RawText<'_> {
        match val {
            Val::Str(sym) => RawText::Sym(sym),
            Val::Tmp(id) => RawText::Tmp(id),
            Val::Int(n) => RawText::Int(n),
            Val::Node(loc) | Val::Marked(loc) => {
                let tree = self.tree(session, loc.tree);
                let node = &tree.nodes[loc.node as usize];
                if node.sym != 0 || node.flags & SYNTH != 0 {
                    RawText::Sym(tree.sym(loc.node))
                } else {
                    RawText::Str(self.cold(session, loc.tree).source_text(loc.node))
                }
            }
            Val::Stop | Val::Code(_) | Val::Pat(_) => RawText::Empty,
        }
    }

    pub(crate) fn ensure_local(&mut self, session: &Session, id: u32) -> &mut Tree {
        if !matches!(self.cur, CurTree::Local(k, _) if k == id) {
            let owned = match std::mem::replace(&mut self.cur, CurTree::None) {
                CurTree::Shared(k, arc) if k == id => Arc::unwrap_or_clone(arc),
                _ => Arc::unwrap_or_clone(session.tree(id)),
            };
            self.cur = CurTree::Local(id, Box::new(owned));
        }
        let CurTree::Local(_, t) = &mut self.cur else {
            unreachable!()
        };
        t
    }

    pub(crate) fn take_local(&mut self) -> Option<Tree> {
        match std::mem::replace(&mut self.cur, CurTree::None) {
            CurTree::Local(_, t) => Some(*t),
            _ => None,
        }
    }
}

pub struct Cx<'a> {
    pub plan: &'a BoundPlan,
    pub session: &'a Session,
    pub(crate) t: TreeAccess,
    pub cur_item: u32,
    pub(crate) cur_tree_ver: u32,
    pub phase_idx: u16,
    pub scope: usize,
    pub track_deps: bool,
    pub cache_memos: bool,
    pub(crate) deadline: Option<Duration>,
    pub(crate) phase_deadline: Option<Instant>,
    pub(crate) prof: Option<&'a mut ProfAcc>,
    pub(crate) s: Scratch,
}

struct LineStarts(Box<[u32]>);

impl<'a> Cx<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        plan: &'a BoundPlan,
        session: &'a Session,
        cur_item: u32,
        phase_idx: u16,
        scope: usize,
        track_deps: bool,
        initial: Option<Tree>,
        prof: Option<&'a mut ProfAcc>,
    ) -> Self {
        let phase_budget = plan
            .program
            .phases
            .get(phase_idx as usize)
            .and_then(|p| {
                (!p.tree_budget.is_empty())
                    .then(|| session.cfg.budgets.get(&p.tree_budget).copied())
                    .flatten()
            })
            .unwrap_or(session.cfg.budget_ms);
        let deadline = (phase_budget > 0)
            .then(|| ThreadTime::now().as_duration() + Duration::from_millis(phase_budget));
        let cur = match initial {
            Some(tree) => CurTree::Local(cur_item, Box::new(tree)),
            None if cur_item != u32::MAX => CurTree::Shared(cur_item, session.tree(cur_item)),
            None => CurTree::None,
        };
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
            t: TreeAccess {
                cur,
                last_tree: Default::default(),
                last_cold: Default::default(),
            },
            cur_item,
            cur_tree_ver,
            phase_idx,
            scope,
            track_deps,
            cache_memos,
            deadline,
            phase_deadline: None,
            prof,
            s: Scratch {
                low: usize::MAX,
                cycle_floor: usize::MAX,
                ..Default::default()
            },
        }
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
        let next = prev.saturating_add(cost);
        self.s.steps = next;
        if self.is_cut()
            || (self.session.cfg.max_steps > 0 && next > self.session.cfg.max_steps)
            || (prev >> 15) != (next >> 15)
        {
            return self.tick_slow();
        }
        true
    }

    #[cold]
    fn tick_slow(&mut self) -> bool {
        if self.is_cut() {
            return false;
        }
        if self.session.cfg.max_steps > 0 && self.s.steps > self.session.cfg.max_steps {
            self.s.cut_reason = "steps";
            return false;
        }
        self.s.cut_reason = if self.session.aborted() {
            "abort"
        } else if self
            .phase_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            "phase_timeout"
        } else if self
            .deadline
            .is_some_and(|deadline| ThreadTime::now().as_duration() >= deadline)
        {
            "timeout"
        } else if self.session.cfg.max_edges > 0 && self.s.wrote.len() > self.session.cfg.max_edges
        {
            "edges"
        } else {
            self.s.cut_reason
        };
        !self.is_cut()
    }

    pub fn cached<T: Send + Sync + 'static>(
        &mut self,
        key: u64,
        approx_bytes: impl FnOnce(&T) -> usize,
        init: impl FnOnce(&mut Self) -> T,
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
        let val = self.session.ephemeral_get(key).unwrap_or_else(|| {
            let v = Arc::new(init(self));
            self.session.ephemeral_put(key, &v, approx_bytes(&v));
            v
        });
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
        self.s.local_memo.clear();
        self.s.cycle_memo.clear();
        self.s.cycle_floor = usize::MAX;
    }

    pub(crate) fn record_stack(&mut self, leaf: u32, calls: u64, ns: u64) {
        let Some(prof) = self.prof.as_deref_mut() else {
            return;
        };
        let mut stack: SmallVec<[u32; 8]> = self
            .s
            .frames
            .iter()
            .filter(|f| f.batch == u32::MAX)
            .map(|f| f.func)
            .collect();
        stack.push(leaf);
        let entry = prof.call_stacks.entry(stack).or_default();
        entry.0 += calls;
        entry.1 += ns;
    }

    pub(crate) fn record(&mut self, slot: u32, outcome: Outcome, ns: u64) {
        let idx = outcome as usize;
        self.s.counts[idx] += 1;
        let sampled_calls = if let Some(prof) = self.prof.as_deref_mut()
            && let Some(stats) = prof.eval_stats.get_mut(slot as usize)
        {
            stats[idx].0 += 1;
            stats[idx].1 += ns;
            if stats[idx].0 & 63 == 0 { 64 } else { 0 }
        } else {
            return;
        };
        if sampled_calls > 0 || ns > 0 {
            self.record_stack(slot, sampled_calls, ns);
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
        !matches!(self.t.cur, CurTree::Local(..))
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

    pub(crate) fn push_dep_memo(&mut self, entry: Arc<MemoDeps>) {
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

    #[inline]
    pub(crate) fn restore_dep_frame(&mut self, dep: DepFrame) {
        self.s.dk_floor = dep.prev_dk_floor;
        self.s.dk_tree = dep.prev_dk_tree;
        self.s.dm_floor = dep.prev_dm_floor;
    }

    pub(crate) fn take_deps(&mut self, frame: DepFrame) -> FxHashMap<DepKey, u32> {
        let mut map = FxHashMap::default();
        for idx in frame.dep_keys_mark..self.s.dep_keys.len() {
            let dep_key = self.s.dep_keys[idx];
            map.entry(dep_key)
                .or_insert_with(|| self.dep_version(dep_key));
        }
        self.s.dep_keys.truncate(frame.dep_keys_mark);
        if self.s.dep_memos.len() > frame.dep_memos_mark {
            let mut visited = FxHashSet::default();
            let mut stack: Vec<_> = self.s.dep_memos.drain(frame.dep_memos_mark..).collect();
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
        self.restore_dep_frame(frame);
        map
    }

    #[inline]
    pub fn tree(&mut self, tree_id: u32) -> &Tree {
        self.t.tree(self.session, tree_id)
    }

    #[inline]
    pub(crate) fn tree_arc(&mut self, tree_id: u32) -> Arc<Tree> {
        self.t.tree_arc(self.session, tree_id)
    }

    pub fn node_kind(&mut self, at: Loc) -> Sym {
        self.read_key(DepKey::Tree(at.tree));
        self.tree(at.tree).kind(at.node)
    }

    pub fn file_root(&mut self, loc: Loc) -> Loc {
        self.read_key(DepKey::Tree(loc.tree));
        if (loc.tree != self.cur_item || self.local_clean())
            && let Some(meta) = self.session.items.get(loc.tree as usize)
            && !meta.has_mounts
        {
            return Loc::new(loc.tree, meta.root);
        }
        let tree = self.tree(loc.tree);
        let root = if tree.mounts.is_empty() {
            tree.root
        } else {
            tree.ancestors(loc.node)
                .find(|&n| tree.tag(n, ROOT).is_some())
                .unwrap_or(tree.root)
        };
        Loc::new(loc.tree, root)
    }

    pub fn local_tree_mut(&mut self, tree_id: u32) -> &mut Tree {
        let session = self.session;
        let tree = self.t.ensure_local(session, tree_id);
        if tree.cold.is_none() {
            tree.cold = Some((*session.cold(tree_id)).clone());
        }
        tree.unfreeze();
        tree
    }

    pub fn node_tag(&mut self, at: Loc, key: Sym) -> Option<Val> {
        let dep = if key == NAMED || key == LABELLED {
            DepKey::Tree(at.tree)
        } else {
            DepKey::Tag(at.tree, key)
        };
        self.read_key(dep);
        self.tree(at.tree).tag(at.node, key)
    }

    pub fn span(&mut self, at: Loc) -> (u32, u32) {
        self.read_key(DepKey::Tree(at.tree));
        self.t.cold(self.session, at.tree).span(at.node)
    }

    pub fn position(&mut self, at: Loc, offset: u32, is_end: bool) -> [i64; 2] {
        self.read_key(DepKey::Tree(at.tree));
        let trim = self.tree(at.tree).trim;
        let key = ((at.tree as u64) << 32) | (self.dep_version(DepKey::Tree(at.tree)) as u64);
        let lines: Arc<LineStarts> = self.cached(
            key,
            |l: &LineStarts| l.0.len() * 4 + 64,
            |cx| LineStarts(cx.t.cold(cx.session, at.tree).line_starts()),
        );
        self.t
            .cold(self.session, at.tree)
            .position_with_lines(&lines.0, trim, offset, is_end)
    }

    pub fn line(&mut self, at: Loc) -> i64 {
        let (start, _) = self.span(at);
        self.position(at, start, false)[0]
    }

    #[inline]
    fn resolve_tmp(&mut self, val: Val) -> Val {
        match val {
            Val::Tmp(_) => Val::Str(self.symbol(val)),
            other => other,
        }
    }

    pub fn set_tag(&mut self, at: Loc, key: Sym, val: Val) {
        let val = self.resolve_tmp(val);
        if self.tree(at.tree).tag(at.node, key) == Some(val) {
            return;
        }
        self.t
            .ensure_local(self.session, at.tree)
            .set_tag(at.node, key, val);
        self.s.tagged.insert(key);
        if key == NAMED || key == LABELLED {
            self.s.local_subtrees.clear();
        } else {
            let dep = DepKey::Tag(at.tree, key);
            self.s
                .local_subtrees
                .retain(|_, slice| !slice.deps.iter().any(|&(dk, _)| dk == dep));
        }
    }

    pub fn edges(
        &mut self,
        kind: u16,
        at: Loc,
        slot: usize,
    ) -> SmallVec<[(Loc, SmallVec<[Val; 1]>); 4]> {
        let from_kind = if slot == 0 && !self.session.rel.wild_kind_trees.contains(&at.tree) {
            kind_tag(self.tree(at.tree).kind(at.node))
        } else {
            0
        };
        self.read_key(DepKey::edge(
            self.phase_idx,
            at.tree,
            kind,
            slot as u8,
            from_kind,
        ));
        self.session.rel.edges(
            &self.session.store,
            kind,
            at,
            slot,
            from_kind,
            self.phase_idx,
        )
    }

    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, attrs: &[Val]) {
        if self.session.cfg.max_edges > 0 && self.s.wrote.len() >= self.session.cfg.max_edges {
            self.s.cut_reason = "edges";
            return;
        }
        let end = attrs
            .iter()
            .rposition(|v| *v != Val::Stop)
            .map_or(0, |i| i + 1);
        let attrs = &attrs[..end];
        let resolved: SmallVec<[Val; 1]> =
            if self.s.in_emit && attrs.iter().any(|val| matches!(val, Val::Tmp(_))) {
                attrs.iter().map(|&val| self.resolve_tmp(val)).collect()
            } else {
                SmallVec::from_slice(attrs)
            };
        let from_kind = if self.session.rel.wild_kind_trees.contains(&from.tree) {
            0
        } else {
            kind_tag(self.tree(from.tree).kind(from.node))
        };
        self.s.wrote.push(Edge {
            phase: self.phase_idx,
            kind,
            from_kind,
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
        self.tree(at.tree)
            .ancestors(at.node)
            .nth(depth)
            .map(|node_id| Loc::new(at.tree, node_id))
    }

    #[inline]
    fn read_val(&mut self, val: Val) {
        if let Some(loc) = val.loc() {
            self.read_key(DepKey::Tree(loc.tree));
        }
    }

    pub(crate) fn val_text_eq(&mut self, val: Val, lit: Sym) -> bool {
        self.read_val(val);
        match self.t.raw_text(self.session, val) {
            RawText::Sym(sym) => sym == lit,
            RawText::Str(s) => *self.session.resolve(lit) == *s,
            RawText::Tmp(id) => self.session.resolve(lit).as_bytes() == self.s.tmp_bytes(id),
            RawText::Int(n) => *self.session.resolve(lit) == n.to_string(),
            RawText::Empty => lit.is_empty(),
        }
    }

    pub fn text(&mut self, val: Val) -> TextVal<'_> {
        self.read_val(val);
        match self.t.raw_text(self.session, val) {
            RawText::Sym(sym) => TextVal::Resolved(self.session.resolve(sym)),
            RawText::Str(s) => TextVal::Borrowed(s),
            RawText::Tmp(id) => TextVal::Borrowed(self.s.tmp_str(id)),
            RawText::Int(n) => TextVal::Owned(n.to_string()),
            RawText::Empty => TextVal::Borrowed(""),
        }
    }

    pub fn write_out(&mut self, val: Val) {
        self.read_val(val);
        match self.t.raw_text(self.session, val) {
            RawText::Sym(sym) => self
                .s
                .out
                .extend_from_slice(self.session.resolve(sym).as_bytes()),
            RawText::Str(s) => self.s.out.extend_from_slice(s.as_bytes()),
            RawText::Tmp(id) => {
                let (o, l) = self.s.tmp_spans[id as usize];
                self.s
                    .out
                    .extend_from_slice(&self.s.tmp_buf[o as usize..(o + l) as usize]);
            }
            RawText::Int(n) => {
                let _ = write!(&mut self.s.out, "{n}");
            }
            RawText::Empty => {}
        }
    }

    pub fn write_kv(&mut self, keys: &[Sym], vals: &[Vals]) {
        let mut first = true;
        for (&key, values) in keys.iter().zip(vals) {
            for &val in values.iter().filter(|&&v| v != Val::Stop) {
                self.read_val(val);
                let raw = self.t.raw_text(self.session, val);
                let empty = match raw {
                    RawText::Sym(sym) => sym.is_empty(),
                    RawText::Str(s) => s.is_empty(),
                    RawText::Tmp(id) => self.s.tmp_bytes(id).is_empty(),
                    RawText::Int(_) => false,
                    RawText::Empty => true,
                };
                if empty {
                    continue;
                }
                if !first {
                    self.s.out.push(b'\t');
                }
                first = false;
                self.s
                    .out
                    .extend_from_slice(self.session.resolve(key).as_bytes());
                self.s.out.push(b'=');
                match raw {
                    RawText::Sym(sym) => {
                        write_escaped_bytes(&mut self.s.out, self.session.resolve(sym).as_bytes());
                    }
                    RawText::Str(s) => write_escaped_bytes(&mut self.s.out, s.as_bytes()),
                    RawText::Tmp(id) => {
                        let (o, l) = self.s.tmp_spans[id as usize];
                        write_escaped_bytes(
                            &mut self.s.out,
                            &self.s.tmp_buf[o as usize..(o + l) as usize],
                        );
                    }
                    RawText::Int(n) => {
                        let _ = write!(&mut self.s.out, "{n}");
                    }
                    RawText::Empty => {}
                }
            }
        }
        if !first {
            self.s.out.push(b'\n');
        }
    }

    pub fn str_of(&mut self, val: Val) -> Option<Val> {
        self.read_val(val);
        match self.t.raw_text(self.session, val) {
            RawText::Sym(sym) if !self.s.in_emit || matches!(val, Val::Str(_)) => {
                (!sym.is_empty()).then_some(Val::Str(sym))
            }
            RawText::Sym(sym) => self.s.str_val(self.session, &self.session.resolve(sym)),
            RawText::Str(s) => self.s.str_val(self.session, s),
            RawText::Tmp(id) => (!self.s.tmp_bytes(id).is_empty()).then_some(val),
            RawText::Int(n) => self.s.str_val(self.session, &n.to_string()),
            RawText::Empty => None,
        }
    }

    pub fn str_val(&mut self, text: &str) -> Option<Val> {
        self.s.str_val(self.session, text)
    }

    pub fn symbol(&mut self, val: Val) -> Sym {
        self.read_val(val);
        match self.t.raw_text(self.session, val) {
            RawText::Sym(sym) => sym,
            RawText::Str(s) => self.session.intern(s),
            RawText::Tmp(id) => self.session.intern(self.s.tmp_str(id)),
            RawText::Int(n) => self.session.intern(&n.to_string()),
            RawText::Empty => Sym::EMPTY,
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

fn write_escaped_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let esc: &[u8] = match b {
            b'\\' => b"\\\\",
            b'\t' => b"\\t",
            b'\n' => b"\\n",
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..i]);
        out.extend_from_slice(esc);
        start = i + 1;
    }
    out.extend_from_slice(&bytes[start..]);
}
