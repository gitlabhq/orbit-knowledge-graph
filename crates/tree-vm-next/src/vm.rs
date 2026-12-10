use std::borrow::Cow;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use rayon::prelude::*;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::crag::{Crag, Deps, Effects, MemoKey};
use crate::load::{Pass, Phase, Plan};
use crate::rel::{DepKey, Edge, Rel, SubtreeCache};
use crate::term::{self, Call, Elem, Env, Expr};
use crate::tree::{MOUNTED_FLAG, NAMED_FLAG, NONE, Node, SYNTH, Tree};
use crate::val::{Loc, TRUE, Val, Vals, dedup, hash_vals_128, intern, live, resolve};

pub trait OutputSink: Send + Sync {
    fn write_bytes(&self, bytes: &[u8]);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit,
    Miss,
    Cycle,
}

pub enum Event<'a> {
    PhaseEnd {
        phase: &'a str,
        mode: &'a str,
        items: usize,
        laps: usize,
        edges: usize,
        memos: usize,
        hits: u64,
        misses: u64,
        cycles: u64,
        ns: u64,
    },
    Lap {
        phase: &'a str,
        lap: usize,
        stale: usize,
        flips: usize,
        ns: u64,
    },
    EvalSummary {
        phase: &'a str,
        rows: &'a [(u32, u8, u64, u64)],
    },
    ItemCut {
        phase: &'a str,
        file: &'a str,
        reason: &'a str,
        ms: u64,
    },
}

pub trait EventSink: Send + Sync {
    fn on(&self, event: Event<'_>);
}
pub struct NoopSink;
impl EventSink for NoopSink {
    fn on(&self, _: Event<'_>) {}
}

pub type Native = fn(&mut Cx<'_>, &Call, &Env) -> Vals;
pub type MountFn<'a> = dyn Fn(u32, &str, &str, &str) -> Option<(Tree, u32)> + Sync + 'a;

#[derive(Debug, Clone)]
pub enum Body {
    Expr(Expr),
    Cases(Vec<Case>),
}
#[derive(Debug, Clone)]
pub struct Case {
    pub name: String,
    pub term: Elem,
    pub depth: usize,
    pub body: Expr,
}
#[derive(Debug, Clone)]
pub struct Define {
    pub name: String,
    pub name_sym: u32,
    pub params: Vec<u32>,
    pub body: Body,
    pub memo: bool,
}
pub enum Function {
    Native(Native),
    Define(Define),
}
#[derive(Default, Clone)]
pub struct Scope {
    pub names: FxHashMap<u32, u32>,
    pub data: FxHashMap<u32, Vals>,
    pub sees: Vec<u32>,
}

pub struct Program {
    pub functions: Vec<Function>,
    pub scopes: Vec<Scope>,
    pub edges: Vec<String>,
    pub attrs: Vec<String>,
    pub scope_kinds: Vec<u32>,
    pub root: u32,
}

#[derive(Clone, Default)]
pub struct Item {
    pub tree: Tree,
    pub set: u32,
    pub scope: u32,
    pub base_scope: u32,
    pub version: u32,
    pub alive: bool,
    pub rewritten: bool,
}

#[derive(Clone, Default)]
pub struct Config {
    pub reference: bool,
    pub observe: bool,
    pub drop_memos: bool,
    pub max_memos: usize,
    pub budget_ms: u64,
    pub max_edges: usize,
    pub abort: Option<Arc<AtomicBool>>,
}

#[derive(Clone, Default)]
pub struct State {
    pub items: Vec<Item>,
    pub rel: Rel,
    pub crag: Crag,
    pub bits: Arc<[u32]>,
    pub item_deps: FxHashMap<(usize, u32), Deps>,
    pub item_out: FxHashMap<(usize, u32), Box<[u8]>>,
    pub cfg: Config,
}

impl State {
    #[inline]
    pub fn aborted(&self) -> bool {
        self.cfg
            .abort
            .as_ref()
            .is_some_and(|a| a.load(Ordering::Relaxed))
    }

    pub fn add_tree(&mut self, mut tree: Tree, set: u32, scope: u32) -> u32 {
        let id = self.items.len() as u32;
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, intern("root"), TRUE);
        self.items.push(Item {
            tree,
            set,
            scope,
            base_scope: scope,
            version: 1,
            alive: true,
            rewritten: false,
        });
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump(DepKey::Set(set));
        id
    }

    fn invalidate(&mut self, id: u32, set: u32) {
        self.item_deps.retain(|&(_, f), _| f != id);
        self.item_out.retain(|&(_, f), _| f != id);
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump(DepKey::Set(set));
    }

    pub fn replace_tree(&mut self, id: u32, mut tree: Tree) {
        for (p, owner) in self.rel.retract_tree(id) {
            self.item_deps.remove(&(p as usize, owner));
        }
        let item = &mut self.items[id as usize];
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, intern("root"), TRUE);
        (
            item.tree,
            item.scope,
            item.version,
            item.alive,
            item.rewritten,
        ) = (tree, item.base_scope, item.version + 1, true, false);
        let set = item.set;
        self.invalidate(id, set);
    }

    pub fn remove_tree(&mut self, id: u32) {
        for (p, owner) in self.rel.retract_tree(id) {
            self.item_deps.remove(&(p as usize, owner));
        }
        let item = &mut self.items[id as usize];
        (item.alive, item.version) = (false, item.version + 1);
        let set = item.set;
        self.invalidate(id, set);
    }
}

const LAP_SHARDS: usize = 64;
const LAP_SHARD_CAP: usize = 24_000;

struct SharedEntry {
    val: Box<[Val]>,
    effects: Effects,
    dep_keys: Box<[(DepKey, u32)]>,
}
pub struct SharedLapCache([RwLock<FxHashMap<MemoKey, Arc<SharedEntry>>>; LAP_SHARDS]);

impl Default for SharedLapCache {
    fn default() -> Self {
        Self(std::array::from_fn(|_| RwLock::new(FxHashMap::default())))
    }
}

impl SharedLapCache {
    fn shard(&self, k: &MemoKey) -> &RwLock<FxHashMap<MemoKey, Arc<SharedEntry>>> {
        &self.0[(FxBuildHasher.hash_one(k) as usize) & (LAP_SHARDS - 1)]
    }
    fn get(&self, k: &MemoKey) -> Option<Arc<SharedEntry>> {
        self.shard(k).read().expect("lap").get(k).cloned()
    }
    fn insert(&self, k: MemoKey, e: SharedEntry) {
        let mut g = self.shard(&k).write().expect("lap");
        if g.len() >= LAP_SHARD_CAP {
            g.clear();
        }
        g.insert(k, Arc::new(e));
    }
}

pub struct Cx<'a> {
    pub program: &'a Program,
    pub items: &'a [Item],
    pub rel: &'a Rel,
    pub crag: &'a mut Crag,
    pub shared_lap: Option<&'a SharedLapCache>,
    pub local_tree: Option<&'a mut Tree>,
    pub cfg: &'a Config,
    pub cur_item: u32,
    pub mutated_tree: bool,
    pub tag_overlay: FxHashMap<(u32, u32), Val>,
    pub tag_overlay_ver: FxHashMap<u32, u32>,
    pub local_overlay_rev: u32,
    pub local_subtrees: FxHashMap<u64, (u32, Arc<SubtreeCache>)>,
    pub phase_idx: u16,
    pub scope: usize,
    pub anchor: Loc,
    pub track_deps: bool,
    pub deps_stack: Vec<Deps>,
    pub spare_deps: Vec<Deps>,
    pub open: FxHashMap<MemoKey, usize>,
    pub busy: Vec<(Vals, bool)>,
    pub low: usize,
    pub wrote: Vec<Edge>,
    pub out: Vec<u8>,
    pub staged: Vec<(Loc, u32)>,
    pub staged_tags: Vec<(Loc, u32, Val)>,
    pub holders: Vec<u32>,
    pub mounts: Vec<(Loc, String, String)>,
    pub hits: u64,
    pub misses: u64,
    pub cycles: u64,
    pub steps: u64,
    pub deadline: Option<Instant>,
    pub cut: bool,
    pub cut_reason: &'static str,
    pub eval_stats: FxHashMap<(u32, u8), (u64, u64)>,
}

impl<'a> Cx<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        program: &'a Program,
        items: &'a [Item],
        rel: &'a Rel,
        crag: &'a mut Crag,
        shared_lap: Option<&'a SharedLapCache>,
        local_tree: Option<&'a mut Tree>,
        cur_item: u32,
        phase_idx: u16,
        scope: usize,
        track_deps: bool,
        cfg: &'a Config,
    ) -> Self {
        Cx {
            program,
            items,
            rel,
            crag,
            shared_lap,
            local_tree,
            cfg,
            cur_item,
            phase_idx,
            scope,
            track_deps,
            mutated_tree: false,
            tag_overlay: FxHashMap::default(),
            tag_overlay_ver: FxHashMap::default(),
            local_overlay_rev: 0,
            local_subtrees: FxHashMap::default(),
            anchor: Loc::default(),
            deps_stack: vec![Deps::default()],
            spare_deps: Vec::new(),
            open: FxHashMap::default(),
            busy: Vec::new(),
            low: usize::MAX,
            wrote: Vec::new(),
            out: Vec::new(),
            staged: Vec::new(),
            staged_tags: Vec::new(),
            holders: Vec::new(),
            mounts: Vec::new(),
            hits: 0,
            misses: 0,
            cycles: 0,
            steps: 0,
            deadline: (cfg.budget_ms > 0)
                .then(|| Instant::now() + Duration::from_millis(cfg.budget_ms)),
            cut: false,
            cut_reason: "",
            eval_stats: FxHashMap::default(),
        }
    }

    #[inline]
    pub fn aborted(&self) -> bool {
        self.cfg
            .abort
            .as_ref()
            .is_some_and(|a| a.load(Ordering::Relaxed))
    }

    #[inline]
    pub fn push_deps(&mut self) {
        let mut d = self.spare_deps.pop().unwrap_or_default();
        d.clear();
        self.deps_stack.push(d);
    }

    #[inline]
    pub fn recycle_deps(&mut self, mut d: Deps) {
        if self.spare_deps.len() < 32 && d.keys.capacity() <= 64 && d.memos.capacity() <= 64 {
            d.clear();
            self.spare_deps.push(d);
        }
    }

    #[inline]
    pub fn deps_touch_overlay(&self, deps: &Deps) -> bool {
        !self.tag_overlay_ver.is_empty()
            && deps.keys.keys().any(|k| matches!(*k, DepKey::Tag(t, tk) if t == self.cur_item && self.tag_overlay_ver.contains_key(&tk)))
    }

    #[inline]
    pub fn record_eval(&mut self, func_sym: u32, outcome: Outcome, ns: u64) {
        if self.cfg.observe {
            let o = match outcome {
                Outcome::Hit => 0,
                Outcome::Miss => 1,
                Outcome::Cycle => 2,
            };
            let e = self.eval_stats.entry((func_sym, o)).or_default();
            (e.0, e.1) = (e.0 + 1, e.1 + ns);
        }
    }

    #[inline]
    pub fn dep_version(&self, k: DepKey) -> u32 {
        let base = self.rel.version(k);
        if let DepKey::Tag(t, tk) = k
            && t == self.cur_item
            && let Some(&d) = self.tag_overlay_ver.get(&tk)
        {
            return base.wrapping_add(d);
        }
        base
    }

    #[inline]
    pub fn read_key(&mut self, k: DepKey) {
        if !self.track_deps {
            return;
        }
        if self.cfg.drop_memos
            && !matches!(k, DepKey::Edge(..) | DepKey::KindPhases(..))
            && (self.tag_overlay_ver.is_empty()
                || !matches!(k, DepKey::Tag(t, _) if t == self.cur_item))
        {
            return;
        }
        let v = self.dep_version(k);
        if let Some(top) = self.deps_stack.last_mut() {
            top.record_key(k, v);
        }
    }

    #[inline]
    pub fn tree(&self, ti: u32) -> &Tree {
        if ti == self.cur_item
            && let Some(ref local) = self.local_tree
        {
            return local;
        }
        &self.items[ti as usize].tree
    }

    #[inline]
    pub fn node(&mut self, at: Loc) -> Node<'_> {
        self.read_key(DepKey::Tree(at.tree));
        Node {
            tree: self.tree(at.tree),
            id: at.node,
            ti: at.tree,
        }
    }

    #[inline]
    pub fn local_tree_mut(&mut self, ti: u32) -> &mut Tree {
        debug_assert_eq!(ti, self.cur_item);
        self.local_tree
            .as_deref_mut()
            .expect("rewrite-only tree mutation")
    }

    #[inline]
    pub fn node_kind(&mut self, at: Loc) -> u32 {
        self.read_key(DepKey::Tree(at.tree));
        self.tree(at.tree).nodes[at.node as usize].spec.kind
    }

    #[inline]
    pub fn node_tag(&mut self, at: Loc, k: u32) -> Option<Val> {
        if k == crate::val::NAMED || k == crate::val::LABELLED {
            self.read_key(DepKey::Tree(at.tree));
            return self.tree(at.tree).tag(at.node, k);
        }
        self.read_key(DepKey::Tag(at.tree, k));
        if at.tree == self.cur_item
            && let Some(&v) = self.tag_overlay.get(&(at.node, k))
        {
            return Some(v);
        }
        self.tree(at.tree).tag(at.node, k)
    }

    pub fn set_tag(&mut self, at: Loc, k: u32, v: Val) {
        if at.tree == self.cur_item
            && let Some(ref mut local) = self.local_tree
        {
            if local.tag(at.node, k) != Some(v) {
                local.set_tag(at.node, k, v);
            }
            return;
        }
        let prev = self
            .tag_overlay
            .get(&(at.node, k))
            .copied()
            .or_else(|| self.tree(at.tree).tag(at.node, k));
        if prev != Some(v) {
            self.tag_overlay.insert((at.node, k), v);
            *self.tag_overlay_ver.entry(k).or_default() += 1;
            self.local_overlay_rev = self.local_overlay_rev.wrapping_add(1);
        }
    }

    pub fn edges(&mut self, kind: u16, at: Loc, slot: usize) -> SmallVec<[&Edge; 4]> {
        let max_p = self.phase_idx;
        if self.track_deps {
            self.read_key(DepKey::KindPhases(kind, max_p));
            for p in self.rel.visible_phases(kind, max_p) {
                self.read_key(DepKey::Edge(p, at, kind, slot as u32));
            }
        }
        self.rel.edges(kind, at, slot, max_p)
    }

    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, attrs: Box<[Val]>) {
        self.wrote.push(Edge {
            kind,
            from,
            to,
            attrs,
        });
    }

    pub fn up(&mut self, at: Loc, depth: usize) -> Option<Loc> {
        self.read_key(DepKey::Tree(at.tree));
        let (t, mut cur) = (self.tree(at.tree), at.node);
        for _ in 0..depth {
            cur = t.nodes[cur as usize].parent;
            if cur == NONE {
                return None;
            }
        }
        Some(Loc::new(at.tree, cur))
    }

    pub fn owner(&mut self, at: Loc) -> Loc {
        self.read_key(DepKey::Tree(at.tree));
        let t = self.tree(at.tree);
        if let Some(&o) = t.owner.get(at.node as usize) {
            return Loc::new(at.tree, o);
        }
        let mut n = at.node;
        while !self
            .program
            .scope_kinds
            .contains(&t.nodes[n as usize].spec.kind)
            && t.nodes[n as usize].parent != NONE
        {
            n = t.nodes[n as usize].parent;
        }
        Loc::new(at.tree, n)
    }

    pub fn text(&mut self, v: Val) -> Cow<'_, str> {
        match v {
            Val::Sym(s) => resolve(s).into(),
            Val::Int(i) => i.to_string().into(),
            Val::Node(l) | Val::Type(l) => {
                self.read_key(DepKey::Tree(l.tree));
                self.tree(l.tree).text(l.node).into()
            }
            Val::Stop => "".into(),
        }
    }

    pub fn symbol(&mut self, v: Val) -> u32 {
        match v {
            Val::Sym(s) => s,
            other => intern(&self.text(other)),
        }
    }

    pub fn arg(&mut self, c: &Call, i: usize, env: &Env) -> Vals {
        c.args.get(i).map_or_else(Vals::new, |e| self.eval(e, env))
    }
    pub fn named<'c>(&self, c: &'c Call, name: &str) -> Option<&'c Expr> {
        let n = intern(name);
        c.named.iter().find(|x| x.0 == n).map(|x| &x.1)
    }
    pub fn sym(&mut self, c: &Call, i: usize, env: &Env) -> &'static str {
        let v = self.arg(c, i, env);
        resolve(v.first().map_or(0, |x| self.symbol(*x)))
    }
    pub fn apply(&mut self, c: &Call, i: usize, env: &Env, x: Vals) -> Vals {
        c.args
            .get(i)
            .map_or_else(Vals::new, |e| self.apply_expr(e, env, x))
    }

    pub fn apply_expr(&mut self, e: &Expr, env: &Env, x: Vals) -> Vals {
        match e {
            Expr::Lambda(p, body) => {
                let mut env = env.clone();
                env.push((*p, x));
                self.eval(body, &env)
            }
            other => self.eval(other, env),
        }
    }

    pub fn apply_staged(&mut self) {
        for (at, k, v) in std::mem::take(&mut self.staged_tags) {
            self.set_tag(at, k, v);
        }
        for (at, holder) in std::mem::take(&mut self.staged) {
            if self.tree(at.tree).nodes[holder as usize].first != NONE {
                self.mutated_tree = true;
                let t = self.local_tree_mut(at.tree);
                while t.nodes[holder as usize].first != NONE {
                    t.splice(t.nodes[holder as usize].first, at.node, NONE);
                }
            }
            let (mut flags, moved, bits) = {
                let t = self.local_tree_mut(at.tree);
                let f = t.nodes[holder as usize].spec.flags & !(NAMED_FLAG | MOUNTED_FLAG | SYNTH);
                t.nodes[holder as usize].spec.flags &= !f;
                (
                    f,
                    t.tags.remove(&holder).unwrap_or_default(),
                    t.bits.clone(),
                )
            };
            while flags != 0 {
                let b = flags.trailing_zeros();
                flags &= flags - 1;
                if let Some(&k) = bits.get((b - 1) as usize) {
                    self.set_tag(at, k, TRUE);
                }
            }
            for (k, v) in moved {
                self.set_tag(at, k, v);
            }
            self.holders.push(holder);
        }
    }

    pub fn eval(&mut self, e: &Expr, env: &Env) -> Vals {
        self.steps += 1;
        if self.steps & 4095 == 0 {
            if self.aborted() {
                (self.cut, self.cut_reason) = (true, "abort");
            } else if self.deadline.is_some_and(|d| Instant::now() >= d) {
                (self.cut, self.cut_reason) = (true, "timeout");
            } else if self.cfg.max_edges > 0 && self.wrote.len() > self.cfg.max_edges {
                (self.cut, self.cut_reason) = (true, "edges");
            }
        }
        if self.cut {
            return Vals::new();
        }
        match e {
            Expr::Var(v) => term::get(env, *v).cloned().unwrap_or_default(),
            Expr::Lit(v) => v.clone(),
            Expr::Or(alts) => alts
                .iter()
                .find_map(|a| {
                    let v = self.eval(a, env);
                    (!v.is_empty()).then_some(v)
                })
                .unwrap_or_default(),
            Expr::Lambda(..) => Vals::new(),
            Expr::Term(t) => {
                let (at, mut out) = (self.anchor, Vec::new());
                term::build(self, at, t, env, &mut out);
                out.into_iter()
                    .map(|n| Val::Node(Loc::new(at.tree, n)))
                    .collect()
            }
            Expr::Call(c) => match self.program.scopes[self.scope].names.get(&c.f) {
                None => Vals::new(),
                Some(&f) => match &self.program.functions[f as usize] {
                    Function::Native(n) => n(self, c, env),
                    Function::Define(d) => {
                        let args: SmallVec<[Vals; 4]> =
                            (0..c.args.len()).map(|i| self.arg(c, i, env)).collect();
                        self.call_define(d, f, args)
                    }
                },
            },
        }
    }

    fn make_key(&self, func: u32, args: &[Vals]) -> MemoKey {
        let mut flat: SmallVec<[Val; 4]> = SmallVec::from_elem(Val::Int(self.scope as i64), 1);
        for a in args {
            if a.len() <= 4 {
                flat.extend_from_slice(a);
            } else {
                let h = hash_vals_128(a);
                flat.extend_from_slice(&[
                    Val::Node(Loc::new(u32::MAX, a.len() as u32)),
                    Val::Int(h as i64),
                    Val::Int((h >> 64) as i64),
                ]);
            }
            flat.push(Val::Stop);
        }
        MemoKey {
            phase: self.phase_idx,
            func,
            args: flat,
        }
    }

    fn is_shareable(&self, args: &[Vals]) -> bool {
        self.shared_lap.is_some()
            && self.tag_overlay_ver.is_empty()
            && !args.iter().any(|a| {
                a.len() <= 4
                    && a.iter()
                        .any(|v| v.loc().is_some_and(|l| l.tree == self.cur_item))
            })
    }

    #[inline]
    pub fn read_memo(&mut self, id: u32) {
        if self.track_deps
            && let Some(m) = self.crag.get(id)
            && let Some(top) = self.deps_stack.last_mut()
        {
            top.record_memo(id, m.serial);
        }
    }

    pub fn verify_memo(&mut self, id: u32, serial: u32) -> bool {
        if self.cfg.reference {
            return false;
        }
        let rev = self.rel.rev;
        let Some(m) = self.crag.get(id).filter(|m| m.serial == serial) else {
            return false;
        };
        if m.verified_at == rev && self.tag_overlay_ver.is_empty() {
            return true;
        }
        let keys_ok = m.dep_keys.iter().all(|&(k, v)| self.dep_version(k) == v);
        if !keys_ok {
            return false;
        }
        let children: SmallVec<[(u32, u32); 8]> = m.dep_memos.iter().copied().collect();
        let ok = children.into_iter().all(|(cid, cser)| {
            stacker::maybe_grow(1 << 16, 1 << 22, || self.verify_memo(cid, cser))
        });
        if ok && self.tag_overlay_ver.is_empty() {
            self.crag.mark_verified(id, serial, rev);
        }
        ok
    }

    fn replay(&mut self, effects: &Effects, val: Vals, name_sym: u32) -> Vals {
        if !effects.is_empty() {
            self.wrote.extend(effects.edges.iter().cloned());
            self.out.extend_from_slice(&effects.out);
        }
        self.hits += 1;
        self.record_eval(name_sym, Outcome::Hit, 0);
        val
    }

    fn memo_lookup(&mut self, key: &MemoKey, share: bool, name_sym: u32) -> Option<Vals> {
        if !self.track_deps || self.cfg.reference {
            return None;
        }
        if share && let Some(e) = self.shared_lap.and_then(|s| s.get(key)) {
            if let Some(top) = self.deps_stack.last_mut() {
                for &(k, v) in &e.dep_keys {
                    top.record_key(k, v);
                }
            }
            return Some(self.replay(&e.effects, Vals::from_slice(&e.val), name_sym));
        }
        if let Some(id) = self.crag.find(key) {
            let serial = self.crag.get(id).expect("memo").serial;
            if self.verify_memo(id, serial) {
                self.read_memo(id);
                let effects = self.crag.get(id).expect("memo").effects.clone();
                let val = self.crag.vals_of(id);
                return Some(self.replay(&effects, val, name_sym));
            }
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    fn memo_store(
        &mut self,
        key: MemoKey,
        vals: &Vals,
        wm: usize,
        om: usize,
        depth: usize,
        mut deps: Deps,
        share: bool,
    ) {
        let current = !self.track_deps
            || (!self.deps_touch_overlay(&deps)
                && deps.keys.iter().all(|(&k, &v)| self.dep_version(k) == v));
        if self.track_deps && !self.cfg.reference && !self.cut && self.low >= depth && current {
            self.low = usize::MAX;
            let effects = Effects {
                edges: self.wrote[wm..].into(),
                out: self.out[om..].into(),
            };
            if share && let Some(shared) = self.shared_lap {
                self.crag.flatten_deps(&mut deps);
                if let Some(top) = self.deps_stack.last_mut() {
                    for (&k, &v) in &deps.keys {
                        top.record_key(k, v);
                    }
                }
                let dep_keys = if deps.keys.is_empty() {
                    Box::default()
                } else {
                    deps.keys.drain().collect()
                };
                shared.insert(
                    key,
                    SharedEntry {
                        val: vals.iter().copied().collect(),
                        effects,
                        dep_keys,
                    },
                );
            } else {
                let id = self
                    .crag
                    .upsert(key, vals, effects, &mut deps, self.rel.rev);
                self.read_memo(id);
            }
            self.recycle_deps(deps);
        } else if let Some(top) = self.deps_stack.last_mut() {
            top.merge_from(deps);
        } else {
            self.recycle_deps(deps);
        }
    }

    fn eval_body(&mut self, d: &Define, args: &[Vals]) -> Vals {
        let mut env: Env = d.params.iter().copied().zip(args.iter().cloned()).collect();
        match &d.body {
            Body::Expr(e) => self.eval(e, &env),
            Body::Cases(cs) => self.cases(cs.iter(), &mut env),
        }
    }

    fn call_define(&mut self, d: &Define, f: u32, mut args: SmallVec<[Vals; 4]>) -> Vals {
        if !d.memo {
            if args.is_empty() || args[0].len() == 1 {
                return self.eval_body(d, &args);
            }
            let (first, mut out) = (args[0].clone(), Vals::new());
            for v in first {
                args[0] = v.one();
                out.extend(self.eval_body(d, &args));
            }
            return dedup(out);
        }
        if args.is_empty() || args[0].len() == 1 {
            return self.invoke_define(d, f, &args);
        }
        let first = args[0].clone();
        let batch = first.len() > 4
            && self.track_deps
            && !self.cfg.reference
            && self.tag_overlay_ver.is_empty();
        let bkey = batch.then(|| {
            (
                self.is_shareable(&args[1..]),
                self.make_key(f | 0x8000_0000, &args),
            )
        });
        if let Some((share, ref k)) = bkey
            && let Some(hit) = self.memo_lookup(k, share, d.name_sym)
        {
            return hit;
        }
        let saved = bkey.as_ref().map(|_| {
            self.push_deps();
            (
                self.wrote.len(),
                self.out.len(),
                std::mem::replace(&mut self.low, usize::MAX),
                self.busy.len(),
            )
        });
        let mut out = Vals::new();
        for v in first {
            args[0] = v.one();
            out.extend(self.invoke_define(d, f, &args));
        }
        let out = dedup(out);
        if let (Some((share, k)), Some((wm, om, saved_low, depth))) = (bkey, saved) {
            let deps = self.deps_stack.pop().unwrap_or_default();
            self.memo_store(k, &out, wm, om, depth, deps, share);
            self.low = self.low.min(saved_low);
        }
        out
    }

    fn invoke_define(&mut self, d: &Define, f: u32, args: &[Vals]) -> Vals {
        let (share, key) = (self.is_shareable(args), self.make_key(f, args));
        if let Some(&depth) = self.open.get(&key) {
            self.busy[depth].1 = true;
            self.low = self.low.min(depth);
            self.cycles += 1;
            self.record_eval(d.name_sym, Outcome::Cycle, 0);
            return self.busy[depth].0.clone();
        }
        if let Some(hit) = self.memo_lookup(&key, share, d.name_sym) {
            return hit;
        }
        let t0 = (self.cfg.observe && (self.misses & 15 == 0)).then(Instant::now);
        let (wm, om, saved_low, depth) = (
            self.wrote.len(),
            self.out.len(),
            std::mem::replace(&mut self.low, usize::MAX),
            self.busy.len(),
        );
        self.open.insert(key.clone(), depth);
        self.busy.push((Vals::new(), false));
        let (vals, deps) = stacker::maybe_grow(1 << 16, 1 << 22, || {
            loop {
                self.wrote.truncate(wm);
                self.out.truncate(om);
                self.push_deps();
                let got = self.eval_body(d, args);
                let deps = self.deps_stack.pop().unwrap_or_default();
                if !self.busy[depth].1 || self.busy[depth].0 == got || self.cut {
                    break (got, deps);
                }
                self.busy[depth] = (got, false);
                self.recycle_deps(deps);
            }
        });
        self.busy.pop();
        self.open.remove(&key);
        self.memo_store(key, &vals, wm, om, depth, deps, share);
        self.low = self.low.min(saved_low);
        self.misses += 1;
        self.record_eval(
            d.name_sym,
            Outcome::Miss,
            t0.map_or(0, |t| (t.elapsed().as_nanos() as u64) * 16),
        );
        vals
    }

    pub fn cases<'c>(&mut self, cases: impl IntoIterator<Item = &'c Case>, env: &mut Env) -> Vals {
        let (at, mark) = (env.first().and_then(|v| v.1.first().copied()), env.len());
        for c in cases {
            env.truncate(mark);
            let ok = match at.and_then(Val::loc) {
                Some(l) => self
                    .up(l, c.depth)
                    .is_some_and(|a| term::matches(self, &c.term, a, env)),
                None => matches!(c.term, Elem::Any),
            };
            if ok {
                let v = self.eval(&c.body, env);
                if !v.is_empty() {
                    env.truncate(mark);
                    return live(&v);
                }
            }
        }
        env.truncate(mark);
        Vals::new()
    }

    fn into_result(mut self, f: u32, t0: Instant) -> ItemResult {
        let (deps, cut) = (self.deps_stack.pop().unwrap_or_default(), self.cut);
        ItemResult {
            f,
            deps,
            wrote: if cut { Vec::new() } else { self.wrote },
            out: if cut { Vec::new() } else { self.out },
            tag_overlay: if cut {
                FxHashMap::default()
            } else {
                self.tag_overlay
            },
            eval_stats: self.eval_stats,
            hits: self.hits,
            misses: self.misses,
            cycles: self.cycles,
            mutated_tree: self.mutated_tree,
            cut_reason: self.cut_reason,
            ms: t0.elapsed().as_millis() as u64,
        }
    }
}

struct ItemResult {
    f: u32,
    deps: Deps,
    wrote: Vec<Edge>,
    out: Vec<u8>,
    tag_overlay: FxHashMap<(u32, u32), Val>,
    eval_stats: FxHashMap<(u32, u8), (u64, u64)>,
    hits: u64,
    misses: u64,
    cycles: u64,
    mutated_tree: bool,
    cut_reason: &'static str,
    ms: u64,
}

pub fn run_pipeline(
    plan: &Plan,
    state: &mut State,
    mount: &MountFn<'_>,
    out_sink: &dyn OutputSink,
    events: &dyn EventSink,
) {
    for (&base, conds) in &plan.variants {
        let files: Vec<u32> = (0..state.items.len() as u32)
            .filter(|&f| {
                state.items[f as usize].alive && state.items[f as usize].base_scope == base
            })
            .collect();
        let (mut mask, mut cx) = (
            0u32,
            Cx::new(
                &plan.program,
                &state.items,
                &state.rel,
                &mut state.crag,
                None,
                None,
                u32::MAX,
                0,
                base as usize,
                false,
                &state.cfg,
            ),
        );
        for (b, terms) in conds.iter().enumerate() {
            let hit = files.iter().any(|&f| {
                cx.tree(f).order(cx.tree(f).root).into_iter().any(|n| {
                    terms
                        .iter()
                        .any(|t| term::matches(&mut cx, t, Loc::new(f, n), &mut Default::default()))
                })
            });
            mask |= (hit as u32) << b;
        }
        drop(cx);
        for f in files {
            let item = &mut state.items[f as usize];
            if item.scope != base + mask {
                (item.scope, item.rewritten) = (base + mask, false);
            }
        }
    }
    let mut pi = 0;
    while pi < plan.phases.len() && !state.aborted() {
        if plan.phases[pi].local_rewrite {
            let mut end = pi + 1;
            while end < plan.phases.len()
                && plan.phases[end].local_rewrite
                && plan.phases[end].walks == plan.phases[pi].walks
            {
                end += 1;
            }
            run_local_rewrite_group(plan, pi..end, state, mount, events);
            pi = end;
        } else {
            run_fixpoint_phase(plan, pi, state, mount, out_sink, events);
            pi += 1;
        }
    }
    for item in &mut state.items {
        if item.alive {
            item.rewritten = true;
        }
    }
}

fn run_local_rewrite_group(
    plan: &Plan,
    range: std::ops::Range<usize>,
    state: &mut State,
    mount: &MountFn<'_>,
    events: &dyn EventSink,
) {
    let (walks, t0) = (&plan.phases[range.start].walks, Instant::now());
    let label: String = range
        .clone()
        .map(|i| plan.phases[i].name.as_str())
        .collect::<Vec<_>>()
        .join("+");
    let targets: Vec<u32> = (0..state.items.len() as u32)
        .filter(|&f| {
            state.items[f as usize].alive
                && !state.items[f as usize].rewritten
                && walks.contains(&state.items[f as usize].set)
        })
        .collect();
    if targets.is_empty() {
        return;
    }
    let mut work: Vec<(u32, Item)> = targets
        .iter()
        .map(|&f| (f, std::mem::take(&mut state.items[f as usize])))
        .collect();
    let can_compact: Vec<bool> = targets
        .iter()
        .map(|&f| !state.rel.has_edge_refs(f))
        .collect();
    let (empty_rel, scope_kinds, cfg) = (Rel::default(), &plan.program.scope_kinds, &state.cfg);
    work.par_iter_mut()
        .zip(can_compact.par_iter())
        .for_each(|((ti, item), &compact_ok)| {
            if cfg
                .abort
                .as_ref()
                .is_some_and(|a| a.load(Ordering::Relaxed))
            {
                return;
            }
            let (item_t0, host, mut crag, mut cut) =
                (Instant::now(), item.scope as usize, Crag::default(), "");
            for pi in range.clone() {
                let mut cx = Cx::new(
                    &plan.program,
                    &[],
                    &empty_rel,
                    &mut crag,
                    None,
                    Some(&mut item.tree),
                    *ti,
                    pi as u16,
                    host,
                    false,
                    cfg,
                );
                run_item_regions(&mut cx, plan, mount, *ti, host, pi, &plan.phases[pi]);
                if cx.cut {
                    cut = cx.cut_reason;
                    break;
                }
            }
            if !cut.is_empty() && cut != "abort" {
                events.on(Event::ItemCut {
                    phase: &label,
                    file: &item.tree.name,
                    reason: cut,
                    ms: item_t0.elapsed().as_millis() as u64,
                });
            }
            if compact_ok {
                item.tree.compact(*ti, scope_kinds);
            } else {
                item.tree.freeze(scope_kinds);
            }
        });
    let count = work.len();
    for (ti, mut item) in work {
        let set = item.set;
        item.version += 1;
        state.items[ti as usize] = item;
        state.rel.bump(DepKey::Tree(ti));
        state.rel.bump(DepKey::Set(set));
    }
    events.on(Event::PhaseEnd {
        phase: &label,
        mode: "rewrite",
        items: count,
        laps: 1,
        edges: state.rel.edge_count(),
        memos: state.crag.len(),
        hits: 0,
        misses: 0,
        cycles: 0,
        ns: t0.elapsed().as_nanos() as u64,
    });
}

fn run_fixpoint_phase(
    plan: &Plan,
    pi: usize,
    state: &mut State,
    mount: &MountFn<'_>,
    out_sink: &dyn OutputSink,
    events: &dyn EventSink,
) {
    let (phase, t0, n) = (&plan.phases[pi], Instant::now(), state.items.len());
    for item in &mut state.items {
        if item.alive {
            item.tree.freeze(&plan.program.scope_kinds);
        }
    }
    let (mut laps, mut total_items, mut hits, mut misses, mut cycles) = (0, 0, 0u64, 0u64, 0u64);
    let mut phase_evals: FxHashMap<(u32, u8), (u64, u64)> = FxHashMap::default();

    while !state.aborted() {
        let lap_t0 = Instant::now();
        laps += 1;
        if !state.cfg.reference {
            crate::std::sync_stale_indexes(plan, pi, state);
        }
        let (rel, items, deps, reference) = (
            &state.rel,
            &state.items,
            &state.item_deps,
            state.cfg.reference,
        );
        let stale: Vec<u32> = (0..n as u32)
            .into_par_iter()
            .filter(|&f| {
                items[f as usize].alive
                    && phase.walks.contains(&items[f as usize].set)
                    && (reference
                        || deps
                            .get(&(pi, f))
                            .is_none_or(|d| d.keys.iter().any(|(&k, &v)| rel.version(k) != v)))
            })
            .collect();
        if stale.is_empty() {
            break;
        }
        total_items += stale.len();
        let mut deltas = Vec::new();
        let mut apply = |state: &mut State, mut res: ItemResult| {
            let f = res.f;
            if !res.cut_reason.is_empty() && res.cut_reason != "abort" {
                events.on(Event::ItemCut {
                    phase: &phase.name,
                    file: &state.items[f as usize].tree.name,
                    reason: res.cut_reason,
                    ms: res.ms,
                });
            }
            if !res.tag_overlay.is_empty() {
                let mut touched = FxHashSet::default();
                for ((node, k), v) in res.tag_overlay {
                    state.items[f as usize].tree.set_tag(node, k, v);
                    touched.insert(k);
                }
                for k in touched {
                    state.rel.bump(DepKey::Tag(f, k));
                }
            }
            for (k, v) in res.deps.keys.iter_mut() {
                if matches!(*k, DepKey::Tree(t) | DepKey::Tag(t, _) if t == f) {
                    *v = state.rel.version(*k);
                }
            }
            (hits, misses, cycles) = (hits + res.hits, misses + res.misses, cycles + res.cycles);
            for (k, (c, ns)) in res.eval_stats {
                let e = phase_evals.entry(k).or_default();
                (e.0, e.1) = (e.0 + c, e.1 + ns);
            }
            if !res.out.is_empty() || state.item_out.contains_key(&(pi, f)) {
                state.item_out.insert((pi, f), res.out.into_boxed_slice());
            }
            deltas.extend(state.rel.diff_item(pi as u16, f, &res.wrote));
            state.item_deps.insert((pi, f), res.deps);
        };

        if stale.len() >= 16 && !state.cfg.reference && !phase.mutates_tree {
            let (shared_lap, items, rel, cfg) = (
                SharedLapCache::default(),
                &state.items,
                &state.rel,
                &state.cfg,
            );
            let results: Vec<ItemResult> = stale
                .par_iter()
                .map_init(Crag::default, |local_crag, &f| {
                    let (t0, host) = (Instant::now(), items[f as usize].scope as usize);
                    let mut cx = Cx::new(
                        &plan.program,
                        items,
                        rel,
                        local_crag,
                        Some(&shared_lap),
                        None,
                        f,
                        pi as u16,
                        host,
                        true,
                        cfg,
                    );
                    if cx.aborted() {
                        (cx.cut, cx.cut_reason) = (true, "abort");
                    } else {
                        run_item_regions(&mut cx, plan, mount, f, host, pi, phase);
                    }
                    let mut res = cx.into_result(f, t0);
                    local_crag.flatten_deps(&mut res.deps);
                    local_crag.clear();
                    res
                })
                .collect();
            for res in results {
                apply(state, res);
            }
        } else {
            for &f in &stale {
                if state.aborted() {
                    break;
                }
                let (item_t0, host) = (Instant::now(), state.items[f as usize].scope as usize);
                let mut swapped = phase
                    .mutates_tree
                    .then(|| std::mem::take(&mut state.items[f as usize].tree));
                let mut res = {
                    let mut cx = Cx::new(
                        &plan.program,
                        &state.items,
                        &state.rel,
                        &mut state.crag,
                        None,
                        swapped.as_mut(),
                        f,
                        pi as u16,
                        host,
                        true,
                        &state.cfg,
                    );
                    run_item_regions(&mut cx, plan, mount, f, host, pi, phase);
                    cx.into_result(f, item_t0)
                };
                if let Some(mut tree) = swapped {
                    if res.mutated_tree {
                        tree.freeze(&plan.program.scope_kinds);
                        state.items[f as usize].version += 1;
                        let set = state.items[f as usize].set;
                        state.rel.bump(DepKey::Tree(f));
                        state.rel.bump(DepKey::Set(set));
                    }
                    state.items[f as usize].tree = tree;
                }
                state.crag.flatten_deps(&mut res.deps);
                if state.cfg.max_memos > 0 && state.crag.len() >= state.cfg.max_memos {
                    state.crag.clear();
                }
                apply(state, res);
            }
        }
        let flips = state.rel.commit(&deltas);
        events.on(Event::Lap {
            phase: &phase.name,
            lap: laps,
            stale: stale.len(),
            flips,
            ns: lap_t0.elapsed().as_nanos() as u64,
        });
        if flips == 0 {
            break;
        }
    }

    for f in 0..n as u32 {
        if state.items[f as usize].alive
            && let Some(bytes) = state.item_out.get(&(pi, f))
            && !bytes.is_empty()
        {
            out_sink.write_bytes(bytes);
        }
    }
    if !phase_evals.is_empty() {
        let rows: Vec<_> = phase_evals
            .into_iter()
            .map(|((f, o), (c, ns))| (f, o, c, ns))
            .collect();
        events.on(Event::EvalSummary {
            phase: &phase.name,
            rows: &rows,
        });
    }
    let memos_now = state.crag.len();
    if state.cfg.drop_memos {
        state.crag.clear();
        state.item_deps.clear();
        state.item_out.clear();
    }
    events.on(Event::PhaseEnd {
        phase: &phase.name,
        mode: "fixpoint",
        items: total_items,
        laps,
        edges: state.rel.edge_count(),
        memos: memos_now,
        hits,
        misses,
        cycles,
        ns: t0.elapsed().as_nanos() as u64,
    });
}

fn run_item_regions(
    cx: &mut Cx<'_>,
    plan: &Plan,
    mount: &MountFn<'_>,
    f: u32,
    host: usize,
    pi: usize,
    phase: &Phase,
) {
    let (mut regions, mut ran, mut i) = (vec![(NONE, host, None)], FxHashSet::default(), 0);
    while let Some(&(start, scope, outer)) = regions.get(i) {
        let at = Loc::new(f, start);
        for (sc, m) in outer.map(|o| (o, true)).into_iter().chain([(scope, false)]) {
            for pass in plan.passes[sc][pi]
                .iter()
                .filter(|p| p.mounted == m && ran.insert((start, &p.name)))
            {
                cx.scope = sc;
                while !cx.cut && run_pass(cx, plan, mount, at, pass, phase) && pass.repeat {}
            }
        }
        if i == 0 {
            let mounts = cx.tree(f).mounts.clone();
            regions.extend(mounts.into_iter().map(|(m, s)| (m, s as usize, Some(host))));
        }
        i += 1;
    }
}

fn run_pass(
    cx: &mut Cx<'_>,
    plan: &Plan,
    mount: &MountFn<'_>,
    at: Loc,
    pass: &Pass,
    phase: &Phase,
) -> bool {
    let (f, start, scope) = (at.tree, at.node, cx.scope);
    let t = cx.tree(f);
    if pass.any_kind.is_empty()
        && ((t.kind_mask & pass.kind_mask) == 0
            || !t
                .nodes
                .iter()
                .any(|n| pass.by_kind.contains_key(&n.spec.kind)))
    {
        return false;
    }
    let start = if start == NONE { t.root } else { start };
    let (mut n, mut changed, root, mut env) = (
        t.begin(start, !phase.bottom_up),
        false,
        plan.program.root,
        Env::new(),
    );
    if cx.local_tree.is_some() {
        let len = cx.tree(f).nodes.len();
        cx.local_tree_mut(f).born = vec![0; len / 64 + 1];
    }
    while n != NONE && !cx.cut {
        let t = cx.tree(f);
        let kind = t.nodes[n as usize].spec.kind;
        let skip = (cx.local_tree.is_some()
            && t.born
                .get(n as usize / 64)
                .is_none_or(|w| (w >> (n % 64)) & 1 == 1))
            || t.mounted(n);
        let mut next = None;
        for run in pass
            .by_kind
            .get(&kind)
            .unwrap_or(&pass.any_kind)
            .chunk_by(|a, b| a.0 == b.0)
            .filter(|_| !skip)
        {
            let (g, loc) = (&pass.groups[run[0].0], Loc::new(f, n));
            cx.anchor = loc;
            env.clear();
            env.push((root, Val::Node(loc).one()));
            let new: Vec<u32> = cx
                .cases(run.iter().map(|&(_, c)| &g[c]), &mut env)
                .iter()
                .filter_map(|x| x.loc())
                .filter(|l| l.tree == f)
                .map(|l| l.node)
                .collect();
            if new.is_empty() || new == [n] {
                continue;
            }
            cx.apply_staged();
            cx.mutated_tree = true;
            cx.local_tree_mut(f).replace(n, &new);
            (next, changed) = (Some(new[0]), true);
            break;
        }
        cx.apply_staged();
        for (seat, text, grammar) in std::mem::take(&mut cx.mounts) {
            let name = cx.tree(seat.tree).name.clone();
            if let Some((sub, s)) = mount(scope as u32, &grammar, &name, &text) {
                cx.mutated_tree = true;
                cx.local_tree_mut(seat.tree)
                    .graft(seat.node, plan.mount_kind, &sub, s);
            }
        }
        let t = cx.tree(f);
        n = match next {
            Some(r) if phase.bottom_up => t.step(r, start, false),
            Some(r) => r,
            None => t.step(n, start, !phase.bottom_up),
        };
    }
    changed
}
