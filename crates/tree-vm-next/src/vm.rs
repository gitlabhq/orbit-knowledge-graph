use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::{Id, hash};
use crate::load::{Pass, Phase, Plan};
use crate::store::{Crag, DepKey, Edge, Rel, SubtreeCache, cap_bytes, map_bytes, vec_bytes};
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

pub type Native = fn(&mut Cx<'_>, &Call, &mut Env) -> Vals;
pub type MountFn<'a> = dyn Fn(u32, &str, &str, &str) -> Option<(Tree, u32)> + Sync + 'a;

#[derive(Debug, Clone)]
pub enum Body {
    Expr(Expr),
    Cases(Vec<Case>),
}
#[derive(Debug, Clone)]
pub struct Case {
    pub term: Elem,
    pub depth: usize,
    pub body: Expr,
}
#[derive(Debug, Clone)]
pub struct Define {
    pub name_sym: u32,
    pub params: Vec<u32>,
    pub body: Body,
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

pub type ItemDeps = FxHashMap<(usize, u32), Box<[(DepKey, u32)]>>;

#[derive(Default)]
pub struct State {
    pub items: Vec<Item>,
    pub rel: Rel,
    pub crag: Crag,
    pub bits: Arc<[u32]>,
    pub item_deps: ItemDeps,
    pub item_out: FxHashMap<(usize, u32), Box<[u8]>>,
    pub cfg: Config,
}

impl State {
    pub fn aborted(&self) -> bool {
        self.cfg
            .abort
            .as_ref()
            .is_some_and(|a| a.load(Ordering::Relaxed))
    }

    fn bump_tree(&mut self, id: u32, set: u32) {
        self.rel.bump(DepKey::Source(id));
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump(DepKey::Set(set));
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
        });
        self.bump_tree(id, set);
        id
    }

    fn invalidate(&mut self, id: u32, set: u32) {
        for (p, owner) in self.rel.retract_tree(id) {
            self.item_deps.remove(&(p as usize, owner));
        }
        self.item_deps.retain(|&(_, f), _| f != id);
        self.item_out.retain(|&(_, f), _| f != id);
        self.bump_tree(id, set);
    }

    pub fn replace_tree(&mut self, id: u32, mut tree: Tree) {
        let set = self.items[id as usize].set;
        self.invalidate(id, set);
        let item = &mut self.items[id as usize];
        tree.bits = self.bits.clone();
        tree.set_tag(tree.root, intern("root"), TRUE);
        (item.tree, item.scope, item.version, item.alive) =
            (tree, item.base_scope, item.version + 1, true);
    }

    pub fn remove_tree(&mut self, id: u32) {
        let set = self.items[id as usize].set;
        self.invalidate(id, set);
        let item = &mut self.items[id as usize];
        (item.alive, item.version) = (false, item.version + 1);
    }

    pub fn bytes(&self) -> [(&'static str, usize); 11] {
        let (nodes, tags) = self.items.iter().fold((cap_bytes(&self.items), 0), |a, i| {
            let (n, t) = i.tree.bytes();
            (a.0 + n, a.1 + t)
        });
        let (edges, adj, attrs, indexes) = self.rel.bytes();
        let (memos, memo_pools) = self.crag.bytes();
        let item_deps = map_bytes(&self.item_deps)
            + self.item_deps.values().map(|d| vec_bytes(d)).sum::<usize>();
        let item_out =
            map_bytes(&self.item_out) + self.item_out.values().map(|b| vec_bytes(b)).sum::<usize>();
        [
            ("nodes", nodes),
            ("tags", tags),
            ("edges", edges),
            ("adj", adj),
            ("attrs", attrs),
            ("indexes", indexes),
            ("symbols", crate::val::symbol_bytes()),
            ("memos", memos),
            ("memo_pools", memo_pools),
            ("item_deps", item_deps),
            ("item_out", item_out),
        ]
    }
}

#[derive(Default)]
pub(crate) struct Scratch {
    pub anchor: Loc,
    pub mutated_tree: bool,
    pub local_tree_rev: u32,
    pub local_tag_vers: FxHashMap<u32, u32>,
    pub local_rev: u32,
    pub local_subtrees: FxHashMap<u64, Arc<SubtreeCache>>,
    pub verified: FxHashMap<u32, bool>,
    pub busy_hash: Vec<u64>,
    pub busy: Vec<(u32, SmallVec<[Val; 4]>, Vals, bool)>,
    pub dep_keys: Vec<(DepKey, u32)>,
    pub dep_memos: Vec<u32>,
    pub dk_floor: usize,
    pub dm_floor: usize,
    pub low: usize,
    pub wrote: Vec<Edge>,
    pub out: Vec<u8>,
    pub in_emit: bool,
    pub tmp_buf: Vec<u8>,
    pub tmp_spans: Vec<(u32, u32)>,
    pub staged: Vec<(Loc, u32)>,
    pub staged_tags: Vec<(Loc, u32, Val)>,
    pub holders: Vec<u32>,
    pub mounts: Vec<(Loc, String, String)>,
    pub hits: u64,
    pub misses: u64,
    pub cycles: u64,
    pub steps: u64,
    pub cut: bool,
    pub cut_reason: &'static str,
    pub eval_stats: Vec<[u64; 6]>,
    pub reach_stats: [u64; 4],
}

pub struct Cx<'a> {
    pub program: &'a Program,
    pub state: &'a State,
    local_tree: Option<Tree>,
    pub cur_item: u32,
    pub phase_idx: u16,
    pub scope: usize,
    pub track_deps: bool,
    deadline: Option<Instant>,
    pub(crate) s: Scratch,
}

impl<'a> Cx<'a> {
    pub(crate) fn new(
        program: &'a Program,
        state: &'a State,
        cur_item: u32,
        phase_idx: u16,
        scope: usize,
        track_deps: bool,
    ) -> Self {
        let cfg = &state.cfg;
        Cx {
            program,
            state,
            local_tree: None,
            cur_item,
            phase_idx,
            scope,
            track_deps,
            deadline: (cfg.budget_ms > 0)
                .then(|| Instant::now() + Duration::from_millis(cfg.budget_ms)),
            s: Scratch {
                low: usize::MAX,
                eval_stats: if cfg.observe {
                    vec![[0; 6]; program.functions.len()]
                } else {
                    Vec::new()
                },
                ..Default::default()
            },
        }
    }

    pub fn aborted(&self) -> bool {
        self.state.aborted()
    }

    pub fn mark_mutated(&mut self) {
        self.s.mutated_tree = true;
        self.s.local_tree_rev = self.s.local_tree_rev.wrapping_add(1);
        self.s.local_rev = self.s.local_rev.wrapping_add(1);
        self.s.verified.clear();
    }

    #[inline]
    pub fn record_fn(&mut self, f: u32, outcome: Outcome, ns: u64) {
        let idx = match outcome {
            Outcome::Hit => {
                self.s.hits += 1;
                0
            }
            Outcome::Miss => {
                self.s.misses += 1;
                2
            }
            Outcome::Cycle => {
                self.s.cycles += 1;
                4
            }
        };
        if let Some(row) = self.s.eval_stats.get_mut(f as usize) {
            (row[idx], row[idx + 1]) = (row[idx] + 1, row[idx + 1] + ns);
        }
    }

    #[inline]
    pub fn record_reach(&mut self, hit: bool) {
        if hit {
            (self.s.hits, self.s.reach_stats[0]) = (self.s.hits + 1, self.s.reach_stats[0] + 1);
        } else {
            (self.s.misses, self.s.reach_stats[2]) = (self.s.misses + 1, self.s.reach_stats[2] + 1);
        }
    }

    #[inline]
    pub fn dep_version(&self, k: DepKey) -> u32 {
        let base = self.state.rel.version(k);
        if self.s.local_rev == 0 {
            return base;
        }
        let delta = match k {
            DepKey::Tree(t) if t == self.cur_item => self.s.local_tree_rev,
            DepKey::Tag(t, tag) if t == self.cur_item => self
                .s
                .local_tree_rev
                .wrapping_add(self.s.local_tag_vers.get(&tag).copied().unwrap_or(0)),
            _ => 0,
        };
        if delta > 0 {
            base.wrapping_add(0x8000_0000).wrapping_add(delta)
        } else {
            base
        }
    }

    #[inline]
    pub fn read_key(&mut self, k: DepKey) {
        if !self.track_deps {
            return;
        }
        let v = self.dep_version(k);
        if self.state.cfg.drop_memos
            && !matches!(k, DepKey::Edge(..))
            && (self.s.local_rev == 0 || v == self.state.rel.version(k))
        {
            return;
        }
        if self.s.dep_keys.len() == self.s.dk_floor || self.s.dep_keys.last() != Some(&(k, v)) {
            self.s.dep_keys.push((k, v));
        }
    }

    #[inline]
    pub(crate) fn push_dep_frame(&mut self) -> (usize, usize, usize, usize) {
        let (dkm, dmm) = (self.s.dep_keys.len(), self.s.dep_memos.len());
        let (pfk, pfm) = (
            std::mem::replace(&mut self.s.dk_floor, dkm),
            std::mem::replace(&mut self.s.dm_floor, dmm),
        );
        (dkm, dmm, pfk, pfm)
    }

    pub(crate) fn take_deps(
        &mut self,
        (dkm, dmm, pfk, pfm): (usize, usize, usize, usize),
    ) -> FxHashMap<DepKey, u32> {
        let map = self
            .state
            .crag
            .flatten_deps(&self.s.dep_keys[dkm..], &self.s.dep_memos[dmm..]);
        self.s.dep_keys.truncate(dkm);
        self.s.dep_memos.truncate(dmm);
        (self.s.dk_floor, self.s.dm_floor) = (pfk, pfm);
        map
    }

    #[inline]
    pub fn tree(&self, ti: u32) -> &Tree {
        if ti == self.cur_item
            && let Some(ref local) = self.local_tree
        {
            return local;
        }
        &self.state.items[ti as usize].tree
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
        let items = &self.state.items;
        self.local_tree.get_or_insert_with(|| {
            let mut t = items[ti as usize].tree.clone();
            t.born = vec![0; t.nodes.len() / 64 + 1];
            t
        })
    }

    #[inline]
    pub fn node_kind(&mut self, at: Loc) -> u32 {
        self.read_key(DepKey::Tree(at.tree));
        self.tree(at.tree).nodes[at.node as usize].spec.kind
    }

    #[inline]
    pub fn node_tag(&mut self, at: Loc, k: u32) -> Option<Val> {
        self.read_key(if k == crate::val::NAMED || k == crate::val::LABELLED {
            DepKey::Tree(at.tree)
        } else {
            DepKey::Tag(at.tree, k)
        });
        self.tree(at.tree).tag(at.node, k)
    }

    pub fn set_tag(&mut self, at: Loc, k: u32, v: Val) {
        let v = match v {
            Val::Tmp(_) => Val::Sym(self.symbol(v)),
            other => other,
        };
        let local = self.local_tree_mut(at.tree);
        if local.tag(at.node, k) != Some(v) {
            local.set_tag(at.node, k, v);
            *self.s.local_tag_vers.entry(k).or_default() += 1;
            self.s.local_rev = self.s.local_rev.wrapping_add(1);
            self.s.verified.clear();
        }
    }

    pub fn edges(&mut self, kind: u16, at: Loc, slot: usize) -> SmallVec<[(Loc, &[Val]); 4]> {
        self.read_key(DepKey::edge(self.phase_idx, at, kind, slot as u32));
        self.state.rel.edges(kind, at, slot, self.phase_idx)
    }

    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, attrs: &[Val]) {
        let attrs = if attrs.iter().any(|v| matches!(v, Val::Tmp(_))) {
            let clean: SmallVec<[Val; 4]> = attrs
                .iter()
                .map(|&v| match v {
                    Val::Tmp(_) => Val::Sym(self.symbol(v)),
                    other => other,
                })
                .collect();
            self.state.crag.vals.push(&clean)
        } else {
            self.state.crag.vals.push(attrs)
        };
        self.s.wrote.push(Edge {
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
            Val::Tmp(i) => {
                let (off, len) = self.s.tmp_spans[i as usize];
                std::str::from_utf8(&self.s.tmp_buf[off as usize..(off + len) as usize])
                    .unwrap_or("")
                    .into()
            }
            Val::Int(i) => i.to_string().into(),
            Val::Node(l) | Val::Type(l) => {
                self.read_key(DepKey::Tree(l.tree));
                self.tree(l.tree).text(l.node).into()
            }
            Val::Stop => "".into(),
        }
    }

    pub fn write_out(&mut self, v: Val) {
        match v {
            Val::Sym(s) => self.s.out.extend_from_slice(resolve(s).as_bytes()),
            Val::Tmp(i) => {
                let (off, len) = self.s.tmp_spans[i as usize];
                self.s
                    .out
                    .extend_from_slice(&self.s.tmp_buf[off as usize..(off + len) as usize]);
            }
            Val::Int(i) => {
                use std::io::Write;
                let _ = write!(&mut self.s.out, "{i}");
            }
            Val::Node(l) | Val::Type(l) => {
                self.read_key(DepKey::Tree(l.tree));
                let t = if l.tree == self.cur_item {
                    self.local_tree
                        .as_ref()
                        .unwrap_or(&self.state.items[l.tree as usize].tree)
                } else {
                    &self.state.items[l.tree as usize].tree
                };
                self.s.out.extend_from_slice(t.text(l.node).as_bytes());
            }
            Val::Stop => {}
        }
    }

    pub fn node_text_val(&mut self, l: Loc) -> Option<Val> {
        self.read_key(DepKey::Tree(l.tree));
        let t = if l.tree == self.cur_item {
            self.local_tree
                .as_ref()
                .unwrap_or(&self.state.items[l.tree as usize].tree)
        } else {
            &self.state.items[l.tree as usize].tree
        };
        push_str_val(&mut self.s, t.text(l.node))
    }

    #[inline]
    pub fn str_val(&mut self, s: &str) -> Option<Val> {
        push_str_val(&mut self.s, s)
    }

    pub fn symbol(&mut self, v: Val) -> u32 {
        match v {
            Val::Sym(s) => s,
            other => intern(&self.text(other)),
        }
    }

    pub fn arg(&mut self, c: &Call, i: usize, env: &mut Env) -> Vals {
        c.args.get(i).map_or_else(Vals::new, |e| self.eval(e, env))
    }
    pub fn named<'c>(&self, c: &'c Call, name: &str) -> Option<&'c Expr> {
        let n = intern(name);
        c.named.iter().find(|x| x.0 == n).map(|x| &x.1)
    }
    pub fn sym(&mut self, c: &Call, i: usize, env: &mut Env) -> &'static str {
        let v = self.arg(c, i, env);
        resolve(v.first().map_or(0, |x| self.symbol(*x)))
    }
    pub fn apply(&mut self, c: &Call, i: usize, env: &mut Env, x: Vals) -> Vals {
        c.args
            .get(i)
            .map_or_else(Vals::new, |e| self.apply_expr(e, env, x))
    }
    pub fn apply_expr(&mut self, e: &Expr, env: &mut Env, x: Vals) -> Vals {
        match e {
            Expr::Lambda(p, body) => {
                env.push((*p, x));
                let r = self.eval(body, env);
                env.pop();
                r
            }
            other => self.eval(other, env),
        }
    }

    fn apply_staged(&mut self) {
        for (at, k, v) in std::mem::take(&mut self.s.staged_tags) {
            self.set_tag(at, k, v);
        }
        for (at, holder) in std::mem::take(&mut self.s.staged) {
            if self.tree(at.tree).nodes[holder as usize].first != NONE {
                self.mark_mutated();
                let t = self.local_tree_mut(at.tree);
                while t.nodes[holder as usize].first != NONE {
                    t.splice(t.nodes[holder as usize].first, at.node, NONE);
                }
            }
            let (mut flags, moved) = {
                let t = self.local_tree_mut(at.tree);
                let f = t.nodes[holder as usize].spec.flags & !(NAMED_FLAG | MOUNTED_FLAG | SYNTH);
                t.nodes[holder as usize].spec.flags &= !f;
                (f, t.tags.remove(&holder).unwrap_or_default())
            };
            while flags != 0 {
                let b = flags.trailing_zeros();
                flags &= flags - 1;
                if let Some(&k) = self.state.bits.get((b - 1) as usize) {
                    self.set_tag(at, k, TRUE);
                }
            }
            for (k, v) in moved {
                self.set_tag(at, k, v);
            }
            self.s.holders.push(holder);
        }
    }

    pub fn eval(&mut self, e: &Expr, env: &mut Env) -> Vals {
        self.s.steps += 1;
        if self.s.steps & 4095 == 0 {
            if self.aborted() {
                (self.s.cut, self.s.cut_reason) = (true, "abort");
            } else if self.deadline.is_some_and(|d| Instant::now() >= d) {
                (self.s.cut, self.s.cut_reason) = (true, "timeout");
            } else if self.state.cfg.max_edges > 0 && self.s.wrote.len() > self.state.cfg.max_edges
            {
                (self.s.cut, self.s.cut_reason) = (true, "edges");
            }
        }
        if self.s.cut {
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
                let (at, mut out) = (self.s.anchor, Vec::new());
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

    fn make_key(&self, args: &[Vals]) -> SmallVec<[Val; 4]> {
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
        flat
    }

    fn verify_memo(&mut self, id: u32) -> bool {
        if let Some(&ok) = self.s.verified.get(&id) {
            return ok;
        }
        let m = *self.state.crag.memos.get(Id(id));
        let ok = self
            .state
            .crag
            .dep_keys
            .get(m.dep_keys)
            .iter()
            .all(|&(k, v)| self.dep_version(k) == v)
            && self
                .state
                .crag
                .dep_memos
                .get(m.dep_memos)
                .iter()
                .all(|&cid| stacker::maybe_grow(1 << 16, 1 << 22, || self.verify_memo(cid)));
        self.s.verified.insert(id, ok);
        ok
    }

    fn memo_lookup(&mut self, h: u64, f: u32, key: &[Val], stat_f: u32) -> Option<Vals> {
        if !self.track_deps
            || self.state.cfg.reference
            || key.iter().any(|v| matches!(v, Val::Tmp(_)))
        {
            return None;
        }
        for id in self.state.crag.find(h, self.phase_idx, f, key) {
            if self.verify_memo(id.0) {
                if self.s.dep_memos.len() == self.s.dm_floor
                    || self.s.dep_memos.last() != Some(&id.0)
                {
                    self.s.dep_memos.push(id.0);
                }
                let m = *self.state.crag.memos.get(id);
                self.s
                    .wrote
                    .extend_from_slice(self.state.crag.edges.get(m.edges));
                self.s.out.extend_from_slice(self.state.crag.out.get(m.out));
                self.record_fn(stat_f, Outcome::Hit, 0);
                return Some(Vals::from_slice(self.state.crag.vals.get(m.val)));
            }
        }
        None
    }

    fn memo_store(
        &mut self,
        h: u64,
        f: u32,
        key: &[Val],
        vals: &Vals,
        (wm, om, dkm, dmm, depth): (usize, usize, usize, usize, usize),
        cost: u64,
    ) {
        let has_tmp = key.iter().any(|v| matches!(v, Val::Tmp(_)))
            || vals.iter().any(|v| matches!(v, Val::Tmp(_)));
        if !self.track_deps
            || self.state.cfg.reference
            || self.s.cut
            || has_tmp
            || self.s.low < depth
            || (cost < 8 && self.s.wrote[wm..].is_empty() && self.s.out[om..].is_empty())
        {
            return;
        }
        let raw_k = &self.s.dep_keys[dkm..];
        let tainted = self.s.local_rev > 0
            && raw_k
                .iter()
                .any(|&(k, _)| self.dep_version(k) != self.state.rel.version(k));
        if tainted || raw_k.iter().any(|&(k, v)| self.dep_version(k) != v) {
            return;
        }
        let dk = dedup_by(raw_k, |&(k, _)| k);
        let dm = dedup_by(&self.s.dep_memos[dmm..], |&m| m);
        self.s.low = usize::MAX;
        let id = self.state.crag.push(
            h,
            self.phase_idx,
            f,
            key,
            vals,
            &self.s.wrote[wm..],
            &self.s.out[om..],
            &dk,
            &dm,
        );
        self.s.verified.insert(id.0, true);
        self.s.dep_keys.truncate(dkm);
        self.s.dep_memos.truncate(dmm);
        self.s.dep_memos.push(id.0);
    }

    fn eval_body(&mut self, d: &Define, args: &[Vals]) -> Vals {
        let mut env: Env = d.params.iter().copied().zip(args.iter().cloned()).collect();
        match &d.body {
            Body::Expr(e) => self.eval(e, &mut env),
            Body::Cases(cs) => self.cases(cs.iter(), &mut env),
        }
    }

    fn call_define(&mut self, d: &Define, f: u32, mut args: SmallVec<[Vals; 4]>) -> Vals {
        if args.is_empty() || args[0].len() == 1 {
            return self.invoke_define(d, f, &args);
        }
        let first = args[0].clone();
        let bkey = (first.len() > 4 && self.track_deps && !self.state.cfg.reference).then(|| {
            let k = self.make_key(&args);
            let h = hash(&(self.phase_idx, f | 0x8000_0000, k.as_slice()));
            (h, k)
        });
        if let Some((h, ref k)) = bkey
            && let Some(hit) = self.memo_lookup(h, f | 0x8000_0000, k, f)
        {
            return hit;
        }
        let saved = bkey.as_ref().map(|_| {
            let df = self.push_dep_frame();
            (
                self.s.wrote.len(),
                self.s.out.len(),
                df,
                std::mem::replace(&mut self.s.low, usize::MAX),
                self.s.busy.len(),
                self.s.steps,
            )
        });
        let mut out = Vals::new();
        for v in first {
            args[0] = v.one();
            out.extend(self.invoke_define(d, f, &args));
        }
        let out = dedup(out);
        if let (Some((h, k)), Some((wm, om, (dkm, dmm, pfk, pfm), saved_low, depth, st))) =
            (bkey, saved)
        {
            (self.s.dk_floor, self.s.dm_floor) = (pfk, pfm);
            self.memo_store(
                h,
                f | 0x8000_0000,
                &k,
                &out,
                (wm, om, dkm, dmm, depth),
                self.s.steps - st,
            );
            self.s.low = self.s.low.min(saved_low);
        }
        out
    }

    fn invoke_define(&mut self, d: &Define, f: u32, args: &[Vals]) -> Vals {
        let key = self.make_key(args);
        let h = hash(&(self.phase_idx, f, key.as_slice()));
        if let Some((depth, _)) = self
            .s
            .busy_hash
            .iter()
            .enumerate()
            .rev()
            .find(|&(i, &bh)| bh == h && self.s.busy[i].0 == f && self.s.busy[i].1 == key)
        {
            self.s.busy[depth].3 = true;
            self.s.low = self.s.low.min(depth);
            self.record_fn(f, Outcome::Cycle, 0);
            return self.s.busy[depth].2.clone();
        }
        if let Some(hit) = self.memo_lookup(h, f, &key, f) {
            return hit;
        }
        let t0 = (self.state.cfg.observe && (self.s.misses & 15 == 0)).then(Instant::now);
        let (dkm, dmm, pfk, pfm) = self.push_dep_frame();
        let (wm, om, saved_low, depth, st) = (
            self.s.wrote.len(),
            self.s.out.len(),
            std::mem::replace(&mut self.s.low, usize::MAX),
            self.s.busy.len(),
            self.s.steps,
        );
        self.s.busy_hash.push(h);
        self.s.busy.push((f, key, Vals::new(), false));
        let mut had_cycle = false;
        let vals = stacker::maybe_grow(1 << 16, 1 << 22, || {
            loop {
                self.s.wrote.truncate(wm);
                self.s.out.truncate(om);
                self.s.dep_keys.truncate(dkm);
                self.s.dep_memos.truncate(dmm);
                let got = self.eval_body(d, args);
                if !self.s.busy[depth].3 || self.s.busy[depth].2 == got || self.s.cut {
                    break got;
                }
                had_cycle = true;
                (self.s.busy[depth].2, self.s.busy[depth].3) = (got, false);
            }
        });
        self.s.busy_hash.pop();
        let (_, key, _, _) = self.s.busy.pop().expect("busy");
        (self.s.dk_floor, self.s.dm_floor) = (pfk, pfm);
        let cost = if had_cycle { 64 } else { self.s.steps - st };
        self.memo_store(h, f, &key, &vals, (wm, om, dkm, dmm, depth), cost);
        self.s.low = self.s.low.min(saved_low);
        self.record_fn(
            f,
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
}

#[inline]
fn push_str_val(s: &mut Scratch, txt: &str) -> Option<Val> {
    if txt.is_empty() {
        return None;
    }
    if !s.in_emit {
        return Some(Val::Sym(intern(txt)));
    }
    let off = s.tmp_buf.len() as u32;
    s.tmp_buf.extend_from_slice(txt.as_bytes());
    let id = s.tmp_spans.len() as u32;
    s.tmp_spans.push((off, txt.len() as u32));
    Some(Val::Tmp(id))
}

fn dedup_by<T: Copy, K: Eq + std::hash::Hash>(
    raw: &[T],
    key: impl Fn(&T) -> K,
) -> SmallVec<[T; 8]> {
    let mut out = SmallVec::new();
    if raw.len() <= 16 {
        for &x in raw {
            let k = key(&x);
            if !out.iter().any(|y| key(y) == k) {
                out.push(x);
            }
        }
        return out;
    }
    let mut seen = FxHashSet::with_capacity_and_hasher(raw.len(), Default::default());
    for &x in raw {
        if seen.insert(key(&x)) {
            out.push(x);
        }
    }
    out
}

struct ItemResult {
    f: u32,
    tree: Option<Tree>,
    deps: FxHashMap<DepKey, u32>,
    s: Scratch,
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
        let mut cx = Cx::new(&plan.program, state, u32::MAX, 0, base as usize, false);
        let mask = conds.iter().enumerate().fold(0u32, |m, (b, terms)| {
            let hit = files.iter().any(|&f| {
                cx.tree(f).order(cx.tree(f).root).into_iter().any(|n| {
                    terms
                        .iter()
                        .any(|t| term::matches(&mut cx, t, Loc::new(f, n), &mut Default::default()))
                })
            });
            m | ((hit as u32) << b)
        });
        drop(cx);
        for f in files {
            if state.items[f as usize].scope != base + mask {
                let set = state.items[f as usize].set;
                state.invalidate(f, set);
                state.items[f as usize].scope = base + mask;
            }
        }
    }
    for pi in 0..plan.phases.len() {
        if state.aborted() {
            break;
        }
        run_phase(plan, pi, state, mount, out_sink, events);
    }
}

fn run_one(plan: &Plan, pi: usize, state: &State, f: u32, mount: &MountFn<'_>) -> ItemResult {
    let (t0, host, phase) = (
        Instant::now(),
        state.items[f as usize].scope as usize,
        &plan.phases[pi],
    );
    let mut cx = Cx::new(&plan.program, state, f, pi as u16, host, true);
    cx.read_key(DepKey::Source(f));
    if cx.aborted() {
        (cx.s.cut, cx.s.cut_reason) = (true, "abort");
    } else {
        run_item_regions(&mut cx, plan, mount, f, host, pi, phase);
    }
    let deps = cx.take_deps((0, 0, 0, 0));
    let mut tree = if cx.s.cut {
        cx.s.wrote.clear();
        cx.s.out.clear();
        cx.s.local_tag_vers.clear();
        None
    } else {
        cx.local_tree
    };
    if let Some(ref mut tr) = tree {
        if cx.s.mutated_tree && !state.rel.has_edge_refs(f) {
            tr.compact(f, &plan.program.scope_kinds);
        } else {
            tr.freeze(&plan.program.scope_kinds);
        }
    }
    ItemResult {
        f,
        tree,
        deps,
        s: cx.s,
        ms: t0.elapsed().as_millis() as u64,
    }
}

fn run_phase(
    plan: &Plan,
    pi: usize,
    state: &mut State,
    mount: &MountFn<'_>,
    out_sink: &dyn OutputSink,
    events: &dyn EventSink,
) {
    let (phase, t0, n) = (&plan.phases[pi], Instant::now(), state.items.len());
    let (mut laps, mut total_items, mut hits, mut misses, mut cycles) = (0, 0, 0u64, 0u64, 0u64);
    let (mut phase_evals, mut phase_reach) =
        (vec![[0u64; 6]; plan.program.functions.len()], [0; 4]);
    let memo_cap = if state.cfg.max_memos > 0 {
        state.cfg.max_memos
    } else if state.cfg.drop_memos {
        1_000_000
    } else {
        0
    };

    while !state.aborted() {
        let lap_t0 = Instant::now();
        laps += 1;
        if !state.cfg.reference {
            crate::std::sync_stale_indexes(plan, pi, state);
        }
        let stale: Vec<u32> = (0..n as u32)
            .into_par_iter()
            .filter(|&f| {
                let it = &state.items[f as usize];
                it.alive
                    && phase.walks.contains(&it.set)
                    && (state.cfg.reference
                        || state
                            .item_deps
                            .get(&(pi, f))
                            .is_none_or(|d| d.iter().any(|&(k, v)| state.rel.version(k) != v)))
            })
            .collect();
        if stale.is_empty() {
            break;
        }
        total_items += stale.len();
        let (mut deltas, parallel, stream_out) = (
            Vec::new(),
            stale.len() >= 16 && !state.cfg.reference,
            state.cfg.drop_memos && laps == 1,
        );

        for chunk in stale.chunks(2048) {
            if state.aborted() {
                break;
            }
            let exec = |&f| run_one(plan, pi, state, f, mount);
            let results: Vec<ItemResult> = if parallel {
                chunk.par_iter().map(exec).collect()
            } else {
                chunk
                    .iter()
                    .take_while(|_| !state.aborted())
                    .map(exec)
                    .collect()
            };

            for mut res in results {
                let f = res.f;
                if let Some(tree) = res.tree {
                    if res.s.mutated_tree {
                        state.items[f as usize].version += 1;
                        let set = state.items[f as usize].set;
                        state.rel.bump(DepKey::Tree(f));
                        state.rel.bump(DepKey::Set(set));
                    }
                    state.items[f as usize].tree = tree;
                }
                if !res.s.cut_reason.is_empty() && res.s.cut_reason != "abort" {
                    events.on(Event::ItemCut {
                        phase: &phase.name,
                        file: &state.items[f as usize].tree.name,
                        reason: res.s.cut_reason,
                        ms: res.ms,
                    });
                }
                for &k in res.s.local_tag_vers.keys() {
                    state.rel.bump(DepKey::Tag(f, k));
                }
                res.deps.retain(|k, _| match *k {
                    DepKey::Tree(t) if t == f => !phase.exclusive,
                    DepKey::Tag(t, tag) if t == f => {
                        !phase.exclusive && !res.s.local_tag_vers.contains_key(&tag)
                    }
                    _ => true,
                });
                (hits, misses, cycles) = (
                    hits + res.s.hits,
                    misses + res.s.misses,
                    cycles + res.s.cycles,
                );
                for (dst, src) in phase_evals.iter_mut().zip(res.s.eval_stats) {
                    (0..6).for_each(|i| dst[i] += src[i]);
                }
                (0..4).for_each(|i| phase_reach[i] += res.s.reach_stats[i]);
                if stream_out {
                    if !res.s.out.is_empty() {
                        out_sink.write_bytes(&res.s.out);
                    }
                } else if !res.s.out.is_empty() || state.item_out.contains_key(&(pi, f)) {
                    state.item_out.insert((pi, f), res.s.out.into_boxed_slice());
                }
                deltas.extend(
                    state
                        .rel
                        .diff_item(pi as u16, f, &res.s.wrote, &state.crag.vals),
                );
                state
                    .item_deps
                    .insert((pi, f), res.deps.into_iter().collect());
            }
            if memo_cap > 0 && state.crag.len() >= memo_cap {
                state.crag.reset();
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

    if !state.cfg.drop_memos {
        for f in 0..n as u32 {
            if state.items[f as usize].alive
                && let Some(bytes) = state.item_out.get(&(pi, f))
                && !bytes.is_empty()
            {
                out_sink.write_bytes(bytes);
            }
        }
    }
    if state.cfg.observe {
        let rows: Vec<(u32, u8, u64, u64)> = phase_evals
            .iter()
            .enumerate()
            .filter_map(|(fi, s)| match &plan.program.functions[fi] {
                Function::Define(d) => Some((d.name_sym, s.as_slice())),
                _ => None,
            })
            .chain([(intern("reach"), phase_reach.as_slice())])
            .flat_map(|(sym, s)| {
                s.as_chunks::<2>()
                    .0
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p[0] > 0)
                    .map(move |(o, p)| (sym, o as u8, p[0], p[1]))
            })
            .collect();
        if !rows.is_empty() {
            events.on(Event::EvalSummary {
                phase: &phase.name,
                rows: &rows,
            });
        }
    }
    let memos_now = state.crag.len();
    if state.cfg.drop_memos {
        state.crag.reset();
        state.rel.clear_ephemeral();
        state.item_deps.clear();
        state.item_out.clear();
    }
    events.on(Event::PhaseEnd {
        phase: &phase.name,
        mode: if phase.exclusive {
            "exclusive"
        } else {
            "shared"
        },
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
                while !cx.s.cut && run_pass(cx, plan, mount, at, pass, phase) && pass.repeat {}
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
    if let Some(ref mut lt) = cx.local_tree {
        lt.born = vec![0; lt.nodes.len() / 64 + 1];
    }
    while n != NONE && !cx.s.cut {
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
            cx.s.anchor = loc;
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
            cx.mark_mutated();
            cx.local_tree_mut(f).replace(n, &new);
            (next, changed) = (Some(new[0]), true);
            break;
        }
        cx.apply_staged();
        for (seat, text, grammar) in std::mem::take(&mut cx.s.mounts) {
            let name = cx.tree(seat.tree).name.clone();
            if let Some((sub, s)) = mount(scope as u32, &grammar, &name, &text) {
                cx.mark_mutated();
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
