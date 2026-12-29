use std::fmt;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use cpu_time::ThreadTime;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::hash;
use crate::base::symbols::{LABELLED, NAMED, ROOT, Sym, SymStr};
use crate::base::val::{Loc, Val, Vals, dedup_by};
use crate::program::{Outcome, Program};
use crate::session::{DepKey, Edge, EdgeFrom, MemoDeps, Session, kind_tag};
use crate::sink::{Event, Signals};
use crate::tree::{ColdData, NONE, SYNTH, TagMap, Tree};

struct KeyEdges(u16, u32, Sym, Arc<[Loc]>);
struct NodeEdges(u16, Loc, u8, u16, Arc<[(Loc, SmallVec<[Val; 1]>)]>);

static EMPTY_DEPS: LazyLock<Arc<MemoDeps>> =
    LazyLock::new(|| MemoDeps::new(Box::new([]), Box::new([])));

pub struct Args<'a>(pub &'a [Vals]);

impl<'a> Args<'a> {
    #[inline]
    pub fn arg(&self, pos: usize) -> &'a [Val] {
        self.0.get(pos).map_or(&[], Vals::as_slice)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

pub type Native = fn(&View<'_>, &mut Writes, &Args<'_>) -> Vals;
pub type OutcomeCounts = [u64; 4];

#[inline]
pub(crate) fn sample_ns(started: Duration) -> u64 {
    ThreadTime::now()
        .as_duration()
        .saturating_sub(started)
        .as_nanos() as u64
        * 64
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
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

pub struct BoundPlan {
    pub program: Program,
    pub natives: Vec<Native>,
    pub native_modules: Vec<&'static str>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DepFrame {
    pub dep_keys_mark: usize,
    pub prev_dk_floor: usize,
    pub prev_dk_tree: Option<u32>,
    pub dep_memos_mark: usize,
    pub prev_dm_floor: usize,
}

pub(crate) enum Stage {
    Tag(Loc, Sym, Val),
    Kid(Loc, u32),
}

#[inline]
fn cache_slot<T, const N: usize>(
    slots: &mut [Option<(u32, Arc<T>)>; N],
    id: u32,
    load: impl FnOnce() -> Arc<T>,
) -> &Arc<T> {
    let slot = &mut slots[(id as usize) & (N - 1)];
    if !slot.as_ref().is_some_and(|&(k, _)| k == id) {
        *slot = Some((id, load()));
    }
    &slot.as_ref().expect("slot").1
}

enum RawText<'a> {
    Sym(Sym),
    Str(&'a str),
    Int(i64),
}

#[derive(Default)]
pub struct Writes {
    pub(crate) cur_item: u32,
    pub(crate) cur_tree_ver: u32,
    pub(crate) phase_idx: u16,
    pub(crate) track_deps: bool,
    pub(crate) local: Option<(u32, Box<Tree>)>,
    pub(crate) cur_tree: Option<Arc<Tree>>,
    pub(crate) cur_cold: Option<Arc<ColdData>>,
    pub(crate) last_tree: [Option<(u32, Arc<Tree>)>; 32],
    pub(crate) last_cold: [Option<(u32, Arc<ColdData>)>; 32],
    pub(crate) last_tags: [Option<(u32, Arc<TagMap>)>; 16],
    pub(crate) scope_cache: Vec<u32>,
    pub(crate) anchor: Loc,
    pub(crate) mutated: bool,
    pub(crate) tags: FxHashMap<(u32, Sym), Val>,
    pub(crate) tagged: FxHashSet<Sym>,
    pub(crate) wrote: Vec<Edge>,
    pub(crate) node_edges: usize,
    pub(crate) out: Vec<u8>,
    pub(crate) counts: OutcomeCounts,
    pub(crate) sample_tick: u64,
    pub(crate) dep_keys: Vec<DepKey>,
    pub(crate) dk_floor: usize,
    pub(crate) dk_tree: Option<u32>,
    pub(crate) dep_memos: Vec<Arc<MemoDeps>>,
    pub(crate) dm_floor: usize,
    pub(crate) staged: Vec<Stage>,
    pub(crate) steps: u64,
    pub(crate) max_steps: u64,
    pub(crate) max_edges: usize,
    pub(crate) deadline: Option<Duration>,
    pub(crate) phase_deadline: Option<Instant>,
    pub(crate) abort: Option<Arc<AtomicBool>>,
    pub(crate) cut_reason: &'static str,
}

impl Writes {
    pub(crate) fn new(
        plan: &BoundPlan,
        session: &Session,
        cur_item: u32,
        phase_idx: u16,
        track_deps: bool,
        initial: Option<Tree>,
        phase_deadline: Option<Instant>,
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
        let (local, cur_tree) = match initial {
            Some(tree) => (Some((cur_item, Box::new(tree))), None),
            None => (None, (cur_item != u32::MAX).then(|| session.tree(cur_item))),
        };
        Self {
            cur_item,
            cur_tree_ver: if cur_item != u32::MAX {
                session.rel.version(DepKey::Tree(cur_item))
            } else {
                0
            },
            phase_idx,
            track_deps,
            local,
            cur_tree,
            max_steps: session.cfg.max_steps,
            max_edges: session.cfg.max_edges,
            deadline: (phase_budget > 0)
                .then(|| ThreadTime::now().as_duration() + Duration::from_millis(phase_budget)),
            phase_deadline,
            abort: session.cfg.abort.clone(),
            ..Default::default()
        }
    }

    #[inline]
    pub fn is_cut(&self) -> bool {
        !self.cut_reason.is_empty()
    }

    #[inline]
    pub fn local_clean(&self) -> bool {
        self.local.is_none() && self.tags.is_empty()
    }

    #[inline]
    pub(crate) fn sample_now(&mut self, view: &View<'_>) -> Option<Duration> {
        if !view.signals.is_profiling() {
            return None;
        }
        self.sample_tick = self.sample_tick.wrapping_add(1);
        (self.sample_tick & 63 == 0).then(|| ThreadTime::now().as_duration())
    }

    fn phase_name(&self, view: &View<'_>) -> String {
        view.plan
            .program
            .phases
            .get(self.phase_idx as usize)
            .map_or("", |p| p.name.as_str())
            .to_owned()
    }

    pub(crate) fn note_call(
        &mut self,
        view: &View<'_>,
        func: u32,
        outcome: Outcome,
        ns: u64,
        stack: impl FnOnce() -> String,
    ) {
        let idx = outcome as usize;
        self.counts[idx] += 1;
        if view.signals.is_profiling() && (ns > 0 || self.counts[idx] & 63 == 0) {
            let name = view.plan.program.funcs.get(func as usize).map_or_else(
                || "<lookup>".to_owned(),
                |meta| view.session.resolve(meta.name).as_str().to_owned(),
            );
            view.signals.send(Event::Call {
                phase: self.phase_name(view),
                func: name,
                stack: stack(),
                outcome: idx as u8,
                calls: 64,
                ns,
            });
        }
    }

    pub(crate) fn note_leaf(
        &mut self,
        view: &View<'_>,
        id: u16,
        ns: u64,
        stack: impl FnOnce() -> String,
    ) {
        if view.signals.is_profiling() && ns > 0 {
            let sym = view
                .session
                .resolve(view.plan.program.native_names[id as usize]);
            let module = view
                .plan
                .native_modules
                .get(id as usize)
                .copied()
                .unwrap_or("");
            let native = if module.is_empty() {
                sym.as_str().to_owned()
            } else {
                format!("{module}::{}", sym.as_str())
            };
            view.signals.send(Event::Leaf {
                phase: self.phase_name(view),
                native,
                stack: stack(),
                calls: 64,
                ns,
            });
        }
    }

    #[inline]
    pub fn tick(&mut self, cost: u64) -> bool {
        let prev = self.steps;
        let next = prev.saturating_add(cost);
        self.steps = next;
        if self.is_cut()
            || (self.max_steps > 0 && next > self.max_steps)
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
        self.cut_reason = if self.max_steps > 0 && self.steps > self.max_steps {
            "steps"
        } else if self
            .abort
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            "abort"
        } else if self.phase_deadline.is_some_and(|d| Instant::now() >= d) {
            "phase_timeout"
        } else if self
            .deadline
            .is_some_and(|d| ThreadTime::now().as_duration() >= d)
        {
            "timeout"
        } else if self.max_edges > 0 && self.node_edges > self.max_edges {
            "edges"
        } else {
            ""
        };
        !self.is_cut()
    }

    #[inline]
    pub fn read_key(&mut self, key: DepKey) {
        if !self.track_deps || matches!(key, DepKey::Tree(t) if self.dk_tree == Some(t)) {
            return;
        }
        if let DepKey::Tree(tree) = key {
            self.dk_tree = Some(tree);
        }
        let slice = &self.dep_keys[self.dk_floor..];
        if !slice[slice.len().saturating_sub(8)..].contains(&key) {
            self.dep_keys.push(key);
        }
    }

    pub(crate) fn push_dep_frame(&mut self) -> DepFrame {
        let (dk, dm) = (self.dep_keys.len(), self.dep_memos.len());
        DepFrame {
            dep_keys_mark: dk,
            prev_dk_floor: std::mem::replace(&mut self.dk_floor, dk),
            prev_dk_tree: self.dk_tree.take(),
            dep_memos_mark: dm,
            prev_dm_floor: std::mem::replace(&mut self.dm_floor, dm),
        }
    }

    pub(crate) fn push_dep_memo(&mut self, entry: Arc<MemoDeps>) {
        if self.track_deps
            && !Arc::ptr_eq(&entry, &EMPTY_DEPS)
            && (self.dep_memos.len() == self.dm_floor
                || self
                    .dep_memos
                    .last()
                    .is_none_or(|last| !Arc::ptr_eq(last, &entry)))
        {
            self.dep_memos.push(entry);
            if self.dep_memos.len() - self.dm_floor >= 64 {
                let mut set = FxHashSet::default();
                Self::drain_memos_into(&mut self.dep_memos, self.dm_floor, &mut set);
                if !set.is_empty() {
                    self.dep_memos
                        .push(MemoDeps::new(set.into_iter().collect(), Box::new([])));
                }
            }
        }
    }

    fn drain_memos_into(memos: &mut Vec<Arc<MemoDeps>>, mark: usize, out: &mut FxHashSet<DepKey>) {
        if memos.len() <= mark {
            return;
        }
        let mut visited = FxHashSet::default();
        let mut stack: Vec<&MemoDeps> = memos[mark..].iter().map(Arc::as_ref).collect();
        while let Some(entry) = stack.pop() {
            if !visited.insert(entry as *const MemoDeps as usize) {
                continue;
            }
            out.extend(entry.deps.iter().copied());
            for child in &entry.children {
                if !visited.contains(&(Arc::as_ptr(child) as usize)) {
                    stack.push(child);
                }
            }
        }
        memos.truncate(mark);
    }

    #[inline]
    pub(crate) fn restore_dep_frame(&mut self, dep: DepFrame) {
        self.dk_floor = dep.prev_dk_floor;
        self.dk_tree = dep.prev_dk_tree;
        self.dm_floor = dep.prev_dm_floor;
    }

    pub(crate) fn finish_dep_frame(&mut self, dep: DepFrame) -> Arc<MemoDeps> {
        let raw_keys = &self.dep_keys[dep.dep_keys_mark..];
        let raw_memos = &self.dep_memos[dep.dep_memos_mark..];
        if raw_keys.is_empty() && raw_memos.is_empty() {
            self.restore_dep_frame(dep);
            return Arc::clone(&EMPTY_DEPS);
        }
        if raw_keys.is_empty() && raw_memos.len() == 1 {
            let single = self.dep_memos.pop().expect("single memo");
            self.restore_dep_frame(dep);
            self.push_dep_memo(Arc::clone(&single));
            return single;
        }
        let child_weight: u32 = raw_memos
            .iter()
            .fold(0u32, |acc, c| acc.saturating_add(c.weight));
        let memo_deps = if raw_memos.len() > 1 && child_weight > 32768 {
            let mut set: FxHashSet<DepKey> = FxHashSet::with_capacity_and_hasher(
                raw_keys.len() + (child_weight as usize / 16).min(16384),
                Default::default(),
            );
            set.extend(raw_keys.iter().copied());
            Self::drain_memos_into(&mut self.dep_memos, dep.dep_memos_mark, &mut set);
            self.dep_keys.truncate(dep.dep_keys_mark);
            MemoDeps::new(set.into_iter().collect(), Box::new([]))
        } else {
            let deps: Box<[DepKey]> = dedup_by::<[DepKey; 8], _>(raw_keys, |&dk| dk)
                .as_slice()
                .into();
            let children: Box<[Arc<MemoDeps>]> =
                dedup_by::<[Arc<MemoDeps>; 8], _>(raw_memos, |c| Arc::as_ptr(c) as usize)
                    .into_vec()
                    .into_boxed_slice();
            self.dep_keys.truncate(dep.dep_keys_mark);
            self.dep_memos.truncate(dep.dep_memos_mark);
            MemoDeps::new(deps, children)
        };
        self.restore_dep_frame(dep);
        self.push_dep_memo(Arc::clone(&memo_deps));
        memo_deps
    }

    pub(crate) fn rollback_memo(&mut self, wrote_mark: usize, out_mark: usize, dep: DepFrame) {
        self.wrote.truncate(wrote_mark);
        self.node_edges = self.node_edges.min(wrote_mark);
        self.out.truncate(out_mark);
        self.dep_keys.truncate(dep.dep_keys_mark);
        self.dk_tree = None;
        self.dep_memos.truncate(dep.dep_memos_mark);
    }

    pub(crate) fn take_deps(&mut self, frame: DepFrame) -> Vec<DepKey> {
        let mut keys = self.dep_keys.split_off(frame.dep_keys_mark);
        if self.dep_memos.len() > frame.dep_memos_mark {
            let mut set: FxHashSet<DepKey> = keys.into_iter().collect();
            Self::drain_memos_into(&mut self.dep_memos, frame.dep_memos_mark, &mut set);
            keys = set.into_iter().collect();
        }
        self.restore_dep_frame(frame);
        keys.sort_unstable();
        keys.dedup();
        keys
    }

    pub(crate) fn local_tree_mut(&mut self, session: &Session, id: u32) -> &mut Tree {
        if !self.local.as_ref().is_some_and(|&(k, _)| k == id) {
            let arc = if id == self.cur_item {
                self.cur_tree.take().unwrap_or_else(|| session.tree(id))
            } else {
                let slot = &mut self.last_tree[(id as usize) & 31];
                match slot.take() {
                    Some((k, arc)) if k == id => arc,
                    other => {
                        *slot = other;
                        session.tree(id)
                    }
                }
            };
            let mut owned = Arc::unwrap_or_clone(arc);
            if owned.cold.is_none() {
                owned.cold = Some((*session.cold(id)).clone());
            }
            self.local = Some((id, Box::new(owned)));
        }
        &mut self.local.as_mut().expect("local").1
    }

    pub fn set_tag(&mut self, view: &View<'_>, at: Loc, key: Sym, val: Val) {
        if let Some((id, tree)) = &mut self.local
            && *id == at.tree
        {
            if tree.tag(at.node, key) != Some(val) {
                tree.set_tag(at.node, key, val);
                self.tagged.insert(key);
            }
            return;
        }
        if view.node_tag(self, at, key) != Some(val) {
            self.tags.insert((at.node, key), val);
            self.tagged.insert(key);
        }
    }

    pub fn graft(&mut self, view: &View<'_>, seat: Loc, mount_kind: Sym, sub: &Tree, scope: u32) {
        view.session.register_long_strings(&sub.long_strings);
        self.mutated = true;
        self.local_tree_mut(view.session, seat.tree)
            .graft(seat.node, mount_kind, sub, scope);
    }

    pub(crate) fn link(&mut self, view: &View<'_>, kind: u16, from: Loc, to: Loc, attrs: &[Val]) {
        if self.max_edges > 0 && self.node_edges >= self.max_edges {
            self.cut_reason = "edges";
            return;
        }
        let end = attrs
            .iter()
            .rposition(|v| *v != Val::Str(Sym::EMPTY))
            .map_or(0, |i| i + 1);
        let from_kind = if view.session.rel.wild_kind_trees.contains(&from.tree) {
            0
        } else {
            kind_tag(view.tree(self, from.tree).kind(from.node))
        };
        self.node_edges += 1;
        self.wrote.push(Edge {
            phase: self.phase_idx,
            kind,
            from_kind,
            from: EdgeFrom::Node(from),
            to,
            attrs: SmallVec::from_slice(&attrs[..end]),
        });
    }

    pub(crate) fn link_key(&mut self, kind: u16, scope: u32, key: Sym, to: Loc) {
        self.wrote.push(Edge {
            phase: self.phase_idx,
            kind,
            from_kind: kind_tag(key),
            from: EdgeFrom::Key(scope, key),
            to,
            attrs: SmallVec::new(),
        });
    }

    pub(crate) fn write_kv(&mut self, view: &View<'_>, keys: &[Sym], vals: &[Vals]) {
        let (mut first, mut buf) = (true, Vec::new());
        for (&key, values) in keys.iter().zip(vals) {
            for &val in values {
                buf.clear();
                {
                    let text = view.text(self, val);
                    if text.is_empty() {
                        continue;
                    }
                    write_escaped_bytes(&mut buf, text.as_bytes());
                }
                if !first {
                    self.out.push(b'\t');
                }
                first = false;
                self.out
                    .extend_from_slice(view.session.resolve(key).as_bytes());
                self.out.push(b'=');
                self.out.extend_from_slice(&buf);
            }
        }
        if !first {
            self.out.push(b'\n');
        }
    }

    #[inline]
    pub(crate) fn apply_staged(&mut self, view: &View<'_>) -> bool {
        if self.staged.is_empty() {
            return false;
        }
        let mut staged = std::mem::take(&mut self.staged);
        let mut mutated = false;
        for item in staged.drain(..) {
            match item {
                Stage::Tag(at, key, val) => self.set_tag(view, at, key, val),
                Stage::Kid(at, kid) => {
                    self.mutated = true;
                    mutated = true;
                    self.local_tree_mut(view.session, at.tree)
                        .splice(kid, at.node, NONE);
                }
            }
        }
        self.staged = staged;
        mutated
    }
}

pub struct View<'a> {
    pub plan: &'a BoundPlan,
    pub session: &'a Session,
    pub signals: &'a Signals,
    pub phase_idx: u16,
    pub scope: usize,
    pub cache_memos: bool,
}

impl<'a> View<'a> {
    #[inline]
    pub fn scope_name(&self) -> &str {
        &self.plan.program.scope_names[self.scope]
    }

    #[inline]
    pub fn scope_index(&self, name: &str) -> Option<usize> {
        self.plan.program.scope_names.iter().position(|s| s == name)
    }

    #[inline]
    pub fn item_name(&self, tree_id: u32) -> &str {
        &self.session.items[tree_id as usize].name
    }

    #[inline]
    pub fn item_name_sym(&self, tree_id: u32) -> Sym {
        self.session.items[tree_id as usize].name_sym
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
    pub fn str_val(&self, text: &str) -> Option<Val> {
        (!text.is_empty()).then(|| Val::Str(self.session.intern(text)))
    }

    #[inline]
    pub fn dep_version(&self, writes: &Writes, key: DepKey) -> u32 {
        match key {
            DepKey::Tree(tree) if tree == writes.cur_item => writes.cur_tree_ver,
            DepKey::Tag(tree, _) if tree == writes.cur_item => writes
                .cur_tree_ver
                .max(self.session.rel.versions.get(&key).copied().unwrap_or(0)),
            _ => self.session.rel.version(key),
        }
    }

    #[inline]
    pub fn tree<'w>(&self, writes: &'w mut Writes, id: u32) -> &'w Tree {
        if let Some((local_id, tree)) = &writes.local
            && *local_id == id
        {
            return tree;
        }
        if id == writes.cur_item {
            return writes.cur_tree.get_or_insert_with(|| self.session.tree(id));
        }
        cache_slot(&mut writes.last_tree, id, || self.session.tree(id))
    }

    #[inline]
    pub fn cold<'w>(&self, writes: &'w mut Writes, id: u32) -> &'w ColdData {
        if let Some((local_id, tree)) = &writes.local
            && *local_id == id
            && let Some(cold) = tree.cold.as_ref()
        {
            return cold;
        }
        if id == writes.cur_item {
            return writes.cur_cold.get_or_insert_with(|| self.session.cold(id));
        }
        cache_slot(&mut writes.last_cold, id, || self.session.cold(id))
    }

    #[inline]
    pub fn node_kind(&self, writes: &mut Writes, at: Loc) -> Sym {
        writes.read_key(DepKey::Tree(at.tree));
        self.tree(writes, at.tree).kind(at.node)
    }

    pub fn node_tag(&self, writes: &mut Writes, at: Loc, key: Sym) -> Option<Val> {
        writes.read_key(if key == NAMED || key == LABELLED {
            DepKey::Tree(at.tree)
        } else {
            DepKey::Tag(at.tree, key)
        });
        if at.tree == writes.cur_item
            && let Some(&val) = writes.tags.get(&(at.node, key))
        {
            return Some(val);
        }
        if self.session.has_tags(at.tree)
            && let Some(&val) = cache_slot(&mut writes.last_tags, at.tree, || {
                self.session.tree_tags(at.tree)
            })
            .get(&(at.node, key))
        {
            return Some(val);
        }
        self.tree(writes, at.tree).tag(at.node, key)
    }

    pub fn root_of(&self, writes: &mut Writes, loc: Loc) -> Loc {
        if (loc.tree != writes.cur_item || writes.local.is_none())
            && let Some(meta) = self.session.items.get(loc.tree as usize)
            && !meta.has_mounts
        {
            return Loc::new(loc.tree, meta.root);
        }
        writes.read_key(DepKey::Tree(loc.tree));
        let tree = self.tree(writes, loc.tree);
        let root = if tree.mounts.is_empty() {
            tree.root
        } else {
            tree.ancestors(loc.node)
                .find(|&node| tree.tag(node, ROOT).is_some())
                .unwrap_or(tree.root)
        };
        Loc::new(loc.tree, root)
    }

    #[inline]
    pub fn up(&self, writes: &mut Writes, at: Loc, depth: usize) -> Option<Loc> {
        writes.read_key(DepKey::Tree(at.tree));
        if depth == 0 {
            return Some(at);
        }
        self.tree(writes, at.tree)
            .ancestors(at.node)
            .nth(depth)
            .map(|n| Loc::new(at.tree, n))
    }

    pub fn scope_owner(&self, writes: &mut Writes, at: Loc) -> Option<Loc> {
        let parent = self.up(writes, at, 1)?;
        let scope_kinds = &self.plan.program.scope_kinds;
        if parent.tree == writes.cur_item && writes.local_clean() {
            const UNSET: u32 = u32::MAX - 1;
            let pnode = parent.node as usize;
            if let Some(&cached) = writes.scope_cache.get(pnode)
                && cached != UNSET
            {
                return Some(Loc::new(parent.tree, cached));
            }
            let tree = Arc::clone(
                writes
                    .cur_tree
                    .get_or_insert_with(|| self.session.tree(parent.tree)),
            );
            let n = tree.nodes.len();
            if writes.scope_cache.len() != n {
                writes.scope_cache.clear();
                writes.scope_cache.resize(n, UNSET);
            }
            if pnode < n {
                let mut cur = parent.node;
                let mut trail: SmallVec<[u32; 16]> = SmallVec::new();
                let found = loop {
                    let c = writes.scope_cache[cur as usize];
                    if c != UNSET {
                        break c;
                    }
                    if scope_kinds.contains(&tree.kind(cur))
                        || tree.nodes[cur as usize].parent == NONE
                    {
                        writes.scope_cache[cur as usize] = cur;
                        break cur;
                    }
                    trail.push(cur);
                    cur = tree.nodes[cur as usize].parent;
                };
                for node in trail {
                    writes.scope_cache[node as usize] = found;
                }
                return Some(Loc::new(parent.tree, found));
            }
        }
        let tree = self.tree(writes, parent.tree);
        tree.ancestors(parent.node)
            .find(|&anc| {
                scope_kinds.contains(&tree.kind(anc)) || tree.nodes[anc as usize].parent == NONE
            })
            .map(|anc| Loc::new(parent.tree, anc))
            .or(Some(parent))
    }

    pub fn roots(&self, values: &[Val]) -> Vec<Loc> {
        let sees = &self.plan.program.scope_sees[self.scope];
        let mut out = Vec::new();
        for &val in values {
            match val {
                Val::Node(loc) | Val::Marked(loc) => out.push(loc),
                Val::Str(set_sym) => {
                    out.extend(
                        self.session
                            .set_members(set_sym, sees)
                            .map(|(t, r, _)| Loc::new(t, r)),
                    );
                }
                _ => {}
            }
        }
        out
    }

    pub fn span(&self, writes: &mut Writes, at: Loc) -> (u32, u32) {
        writes.read_key(DepKey::Tree(at.tree));
        self.cold(writes, at.tree).span(at.node)
    }

    pub fn position(&self, writes: &mut Writes, at: Loc, offset: u32, is_end: bool) -> [i64; 2] {
        writes.read_key(DepKey::Tree(at.tree));
        let trim = self.tree(writes, at.tree).trim;
        self.cold(writes, at.tree).position(trim, offset, is_end)
    }

    pub fn push_edges(
        &self,
        writes: &mut Writes,
        kind: u16,
        at: Loc,
        slot: usize,
        without: u8,
        out: &mut Vals,
    ) {
        let slot_u8 = slot as u8;
        let emit = |list: &[(Loc, SmallVec<[Val; 1]>)], out: &mut Vals| {
            for (to, attrs) in list {
                if without == u8::MAX
                    || attrs
                        .get(without as usize)
                        .is_none_or(|v| *v == Val::Str(Sym::EMPTY))
                {
                    out.push(Val::Node(*to));
                }
            }
        };
        let cacheable = at.tree != writes.cur_item && self.cache_memos && writes.local_clean();
        let (hot, epoch, h) = if cacheable {
            let hot = self.session.store.hot();
            let epoch = hot.phase_gen();
            let h = hash(&(kind, at, slot_u8));
            if let Some(hit) = hot
                .get::<NodeEdges>(epoch, h)
                .filter(|e| e.0 == kind && e.1 == at && e.2 == slot_u8)
            {
                writes.read_key(DepKey::edge(self.phase_idx, at.tree, kind, slot_u8, hit.3));
                emit(&hit.4, out);
                return;
            }
            (Some(hot), epoch, h)
        } else {
            (None, 0, 0)
        };
        let from_kind = if slot == 0 && !self.session.rel.wild_kind_trees.contains(&at.tree) {
            kind_tag(self.tree(writes, at.tree).kind(at.node))
        } else {
            0
        };
        writes.read_key(DepKey::edge(
            self.phase_idx,
            at.tree,
            kind,
            slot_u8,
            from_kind,
        ));
        let res = self.session.rel.edges(
            &self.session.store,
            kind,
            EdgeFrom::Node(at),
            slot,
            from_kind,
            self.phase_idx,
        );
        emit(&res, out);
        if let Some(hot) = hot {
            let shared: Arc<[(Loc, SmallVec<[Val; 1]>)]> = res.into_iter().collect();
            let bytes = 64 + shared.len() * std::mem::size_of::<(Loc, SmallVec<[Val; 1]>)>();
            hot.insert(
                epoch,
                h,
                Arc::new(NodeEdges(kind, at, slot_u8, from_kind, shared)),
                bytes,
            );
        }
    }

    pub fn key_edges(&self, writes: &mut Writes, kind: u16, scope: u32, key: Sym) -> Arc<[Loc]> {
        let bucket = scope | (1u32 << 31);
        let fk = kind_tag(key);
        writes.read_key(DepKey::edge(u16::MAX, bucket, kind, 0, fk));
        if !self
            .session
            .rel
            .edge_vers
            .contains_key(&(bucket, kind, 0, fk))
        {
            return Arc::from([]);
        }
        let hot = self.session.store.hot();
        let epoch = hot.phase_gen();
        let h = hash(&(kind, scope, key));
        if let Some(hit) = hot
            .get::<KeyEdges>(epoch, h)
            .filter(|e| e.0 == kind && e.1 == scope && e.2 == key)
        {
            return Arc::clone(&hit.3);
        }
        let locs: Arc<[Loc]> = self
            .session
            .rel
            .edges(
                &self.session.store,
                kind,
                EdgeFrom::Key(scope, key),
                0,
                fk,
                u16::MAX,
            )
            .into_iter()
            .map(|(loc, _)| loc)
            .collect();
        let bytes = 64 + locs.len() * std::mem::size_of::<Loc>();
        hot.insert(
            epoch,
            h,
            Arc::new(KeyEdges(kind, scope, key, Arc::clone(&locs))),
            bytes,
        );
        locs
    }

    #[inline]
    fn raw_text<'w>(&self, writes: &'w mut Writes, val: Val) -> RawText<'w> {
        if let Some(loc) = val.loc() {
            writes.read_key(DepKey::Tree(loc.tree));
        }
        match val {
            Val::Str(sym) => RawText::Sym(sym),
            Val::Int(num) => RawText::Int(num),
            Val::Node(loc) | Val::Marked(loc) => {
                let sym = {
                    let tree = self.tree(writes, loc.tree);
                    let node = &tree.nodes[loc.node as usize];
                    (node.sym != 0 || node.flags & SYNTH != 0).then(|| tree.sym(loc.node))
                };
                match sym {
                    Some(sym) => RawText::Sym(sym),
                    None => RawText::Str(self.cold(writes, loc.tree).source_text(loc.node)),
                }
            }
        }
    }

    pub(crate) fn val_text_eq(&self, writes: &mut Writes, val: Val, lit: Sym) -> bool {
        match self.raw_text(writes, val) {
            RawText::Sym(sym) => sym == lit,
            RawText::Str(text) => *self.session.resolve(lit) == *text,
            RawText::Int(num) => *self.session.resolve(lit) == num.to_string(),
        }
    }

    pub fn text<'w>(&self, writes: &'w mut Writes, val: Val) -> TextVal<'w> {
        match self.raw_text(writes, val) {
            RawText::Sym(sym) => TextVal::Resolved(self.session.resolve(sym)),
            RawText::Str(text) => TextVal::Borrowed(text),
            RawText::Int(num) => TextVal::Owned(num.to_string()),
        }
    }

    pub fn symbol(&self, writes: &mut Writes, val: Val) -> Sym {
        match self.raw_text(writes, val) {
            RawText::Sym(sym) => sym,
            RawText::Str(text) => self.session.intern(text),
            RawText::Int(num) => self.session.intern(&num.to_string()),
        }
    }

    pub fn str_of(&self, writes: &mut Writes, val: Val) -> Option<Val> {
        let sym = self.symbol(writes, val);
        (!sym.is_empty()).then_some(Val::Str(sym))
    }
}

fn write_escaped_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut start = 0;
    for (idx, &byte) in bytes.iter().enumerate() {
        let escaped: &[u8] = match byte {
            b'\\' => b"\\\\",
            b'\t' => b"\\t",
            b'\n' => b"\\n",
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..idx]);
        out.extend_from_slice(escaped);
        start = idx + 1;
    }
    out.extend_from_slice(&bytes[start..]);
}
