use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::arena::Id;
use crate::load::{Pass, Phase, Plan};
use crate::store::{Crag, DepKey, Deps, Edge, Rel, SubtreeCache, cap_bytes, map_bytes, vec_bytes};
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
        self.rel.bump(DepKey::Source(id));
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump(DepKey::Set(set));
        id
    }

    fn invalidate(&mut self, id: u32, set: u32) {
        for (p, owner) in self.rel.retract_tree(id) {
            self.item_deps.remove(&(p as usize, owner));
        }
        self.item_deps.retain(|&(_, f), _| f != id);
        self.item_out.retain(|&(_, f), _| f != id);
        self.rel.bump(DepKey::Source(id));
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump(DepKey::Set(set));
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

    pub fn bytes(&self) -> [(&'static str, usize); 10] {
        let (mut nodes, mut tags) = (cap_bytes(&self.items), 0usize);
        for it in &self.items {
            let (n, t) = it.tree.bytes();
            (nodes, tags) = (nodes + n, tags + t);
        }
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
    pub open: FxHashMap<(u32, SmallVec<[Val; 4]>), usize>,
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
    pub cut: bool,
    pub cut_reason: &'static str,
    pub eval_stats: Vec<[u64; 6]>,
    pub reach_stats: [u64; 4],
}

pub struct Cx<'a> {
    pub program: &'a Program,
    pub items: &'a [Item],
    pub rel: &'a Rel,
    pub crag: &'a Crag,
    local_tree: Option<Tree>,
    pub cfg: &'a Config,
    pub cur_item: u32,
    pub phase_idx: u16,
    pub scope: usize,
    pub track_deps: bool,
    pub deps_stack: Vec<Deps>,
    deadline: Option<Instant>,
    pub(crate) s: Scratch,
}

impl<'a> Cx<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        program: &'a Program,
        items: &'a [Item],
        rel: &'a Rel,
        crag: &'a Crag,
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
            local_tree: None,
            cfg,
            cur_item,
            phase_idx,
            scope,
            track_deps,
            deps_stack: vec![Deps::default()],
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
        self.cfg
            .abort
            .as_ref()
            .is_some_and(|a| a.load(Ordering::Relaxed))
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
            row[idx] += 1;
            row[idx + 1] += ns;
        }
    }

    #[inline]
    pub fn record_reach(&mut self, hit: bool) {
        if hit {
            self.s.hits += 1;
            self.s.reach_stats[0] += 1;
        } else {
            self.s.misses += 1;
            self.s.reach_stats[2] += 1;
        }
    }

    #[inline]
    pub fn dep_version(&self, k: DepKey) -> u32 {
        let base = self.rel.version(k);
        if self.s.local_rev > 0 {
            match k {
                DepKey::Tree(t) if t == self.cur_item && self.s.local_tree_rev > 0 => {
                    return base
                        .wrapping_add(0x8000_0000)
                        .wrapping_add(self.s.local_tree_rev);
                }
                DepKey::Tag(t, tag) if t == self.cur_item => {
                    let tv = self.s.local_tag_vers.get(&tag).copied().unwrap_or(0);
                    if self.s.local_tree_rev > 0 || tv > 0 {
                        return base
                            .wrapping_add(0x8000_0000)
                            .wrapping_add(self.s.local_tree_rev)
                            .wrapping_add(tv);
                    }
                }
                _ => {}
            }
        }
        base
    }

    #[inline]
    pub fn read_key(&mut self, k: DepKey) {
        if !self.track_deps {
            return;
        }
        if self.cfg.drop_memos
            && !matches!(k, DepKey::Edge(..))
            && (self.s.local_rev == 0 || self.dep_version(k) == self.rel.version(k))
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
        let items = self.items;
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
        if k == crate::val::NAMED || k == crate::val::LABELLED {
            self.read_key(DepKey::Tree(at.tree));
        } else {
            self.read_key(DepKey::Tag(at.tree, k));
        }
        self.tree(at.tree).tag(at.node, k)
    }

    pub fn set_tag(&mut self, at: Loc, k: u32, v: Val) {
        let local = self.local_tree_mut(at.tree);
        if local.tag(at.node, k) != Some(v) {
            local.set_tag(at.node, k, v);
            *self.s.local_tag_vers.entry(k).or_default() += 1;
            self.s.local_rev = self.s.local_rev.wrapping_add(1);
            self.s.verified.clear();
        }
    }

    pub fn edges(&mut self, kind: u16, at: Loc, slot: usize) -> SmallVec<[(Loc, &[Val]); 4]> {
        let max_p = self.phase_idx;
        self.read_key(DepKey::Edge(max_p, at, kind, slot as u32));
        self.rel.edges(kind, at, slot, max_p)
    }

    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, attrs: &[Val]) {
        let attrs = self.crag.vals.push(attrs);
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
            self.s.holders.push(holder);
        }
    }

    pub fn eval(&mut self, e: &Expr, env: &Env) -> Vals {
        self.s.steps += 1;
        if self.s.steps & 4095 == 0 {
            if self.aborted() {
                (self.s.cut, self.s.cut_reason) = (true, "abort");
            } else if self.deadline.is_some_and(|d| Instant::now() >= d) {
                (self.s.cut, self.s.cut_reason) = (true, "timeout");
            } else if self.cfg.max_edges > 0 && self.s.wrote.len() > self.cfg.max_edges {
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
        if !self.crag.memos.is_live(Id(id)) {
            return false;
        }
        let m = *self.crag.memos.get(Id(id));
        let ok = self
            .crag
            .dep_keys
            .get(m.dep_keys)
            .iter()
            .all(|&(k, v)| self.dep_version(k) == v)
            && self
                .crag
                .dep_memos
                .get(m.dep_memos)
                .iter()
                .all(|&cid| stacker::maybe_grow(1 << 16, 1 << 22, || self.verify_memo(cid)));
        self.s.verified.insert(id, ok);
        ok
    }

    fn memo_lookup(&mut self, f: u32, key: &[Val], stat_f: u32) -> Option<Vals> {
        if !self.track_deps || self.cfg.reference {
            return None;
        }
        let found = self.crag.find(self.phase_idx, f, key);
        for id in found {
            if self.verify_memo(id.0) {
                if let Some(top) = self.deps_stack.last_mut() {
                    top.record_memo(id.0);
                }
                let m = *self.crag.memos.get(id);
                self.s.wrote.extend_from_slice(self.crag.edges.get(m.edges));
                self.s.out.extend_from_slice(self.crag.out.get(m.out));
                self.record_fn(stat_f, Outcome::Hit, 0);
                return Some(Vals::from_slice(self.crag.vals.get(m.val)));
            }
        }
        None
    }

    fn memo_store(
        &mut self,
        f: u32,
        key: &[Val],
        vals: &Vals,
        marks: (usize, usize, usize),
        deps: Deps,
        cost: u64,
    ) {
        let (wm, om, depth) = marks;
        let current = !self.track_deps || deps.keys.iter().all(|(&k, &v)| self.dep_version(k) == v);
        let local_tainted = self.s.local_rev > 0
            && deps
                .keys
                .keys()
                .any(|&k| self.dep_version(k) != self.rel.version(k));
        if self.track_deps
            && !self.cfg.reference
            && !self.s.cut
            && !local_tainted
            && self.s.low >= depth
            && current
            && (cost >= 8 || !self.s.wrote[wm..].is_empty() || !self.s.out[om..].is_empty())
        {
            self.s.low = usize::MAX;
            let id = self.crag.push(
                self.phase_idx,
                f,
                key,
                vals,
                &self.s.wrote[wm..],
                &self.s.out[om..],
                &deps,
            );
            self.s.verified.insert(id.0, true);
            if let Some(top) = self.deps_stack.last_mut() {
                top.record_memo(id.0);
            }
        } else if let Some(top) = self.deps_stack.last_mut() {
            top.merge_from(deps);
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
        if !d.memo || args.is_empty() || args[0].len() == 1 {
            if !d.memo && !args.is_empty() && args[0].len() > 1 {
                let (first, mut out) = (args[0].clone(), Vals::new());
                for v in first {
                    args[0] = v.one();
                    out.extend(self.eval_body(d, &args));
                }
                return dedup(out);
            }
            return if d.memo {
                self.invoke_define(d, f, &args)
            } else {
                self.eval_body(d, &args)
            };
        }
        let first = args[0].clone();
        let bkey = (first.len() > 4 && self.track_deps && !self.cfg.reference)
            .then(|| self.make_key(&args));
        if let Some(ref k) = bkey
            && let Some(hit) = self.memo_lookup(f | 0x8000_0000, k, f)
        {
            return hit;
        }
        let saved = bkey.as_ref().map(|_| {
            self.deps_stack.push(Deps::default());
            (
                self.s.wrote.len(),
                self.s.out.len(),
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
        if let (Some(k), Some((wm, om, saved_low, depth, st))) = (bkey, saved) {
            let deps = self.deps_stack.pop().unwrap_or_default();
            self.memo_store(
                f | 0x8000_0000,
                &k,
                &out,
                (wm, om, depth),
                deps,
                self.s.steps - st,
            );
            self.s.low = self.s.low.min(saved_low);
        }
        out
    }

    fn invoke_define(&mut self, d: &Define, f: u32, args: &[Vals]) -> Vals {
        let key = self.make_key(args);
        if let Some(&depth) = self.s.open.get(&(f, key.clone())) {
            self.s.busy[depth].1 = true;
            self.s.low = self.s.low.min(depth);
            self.record_fn(f, Outcome::Cycle, 0);
            return self.s.busy[depth].0.clone();
        }
        if let Some(hit) = self.memo_lookup(f, &key, f) {
            return hit;
        }
        let t0 = (self.cfg.observe && (self.s.misses & 15 == 0)).then(Instant::now);
        let (wm, om, saved_low, depth, st) = (
            self.s.wrote.len(),
            self.s.out.len(),
            std::mem::replace(&mut self.s.low, usize::MAX),
            self.s.busy.len(),
            self.s.steps,
        );
        self.s.open.insert((f, key.clone()), depth);
        self.s.busy.push((Vals::new(), false));
        let mut had_cycle = false;
        let (vals, deps) = stacker::maybe_grow(1 << 16, 1 << 22, || {
            loop {
                self.s.wrote.truncate(wm);
                self.s.out.truncate(om);
                self.deps_stack.push(Deps::default());
                let got = self.eval_body(d, args);
                let deps = self.deps_stack.pop().unwrap_or_default();
                if !self.s.busy[depth].1 || self.s.busy[depth].0 == got || self.s.cut {
                    break (got, deps);
                }
                had_cycle = true;
                self.s.busy[depth] = (got, false);
            }
        });
        self.s.busy.pop();
        self.s.open.remove(&(f, key.clone()));
        let cost = if had_cycle { 64 } else { self.s.steps - st };
        self.memo_store(f, &key, &vals, (wm, om, depth), deps, cost);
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

    fn into_result(mut self, f: u32, t0: Instant, plan: &Plan) -> ItemResult {
        let (mut deps, cut) = (self.deps_stack.pop().unwrap_or_default(), self.s.cut);
        self.crag.flatten_deps(&mut deps);
        let mut tree = if cut { None } else { self.local_tree };
        if let Some(ref mut tr) = tree {
            if self.s.mutated_tree && !self.rel.has_edge_refs(f) {
                tr.compact(f, &plan.program.scope_kinds);
            } else {
                tr.freeze(&plan.program.scope_kinds);
            }
        }
        ItemResult {
            f,
            tree,
            deps: deps.keys,
            wrote: if cut { Vec::new() } else { self.s.wrote },
            out: if cut { Vec::new() } else { self.s.out },
            touched_tags: if cut {
                Default::default()
            } else {
                self.s.local_tag_vers.into_keys().collect()
            },
            eval_stats: self.s.eval_stats,
            reach_stats: self.s.reach_stats,
            hits: self.s.hits,
            misses: self.s.misses,
            cycles: self.s.cycles,
            mutated_tree: self.s.mutated_tree,
            cut_reason: self.s.cut_reason,
            ms: t0.elapsed().as_millis() as u64,
        }
    }
}

struct ItemResult {
    f: u32,
    tree: Option<Tree>,
    deps: FxHashMap<DepKey, u32>,
    wrote: Vec<Edge>,
    out: Vec<u8>,
    touched_tags: FxHashSet<u32>,
    eval_stats: Vec<[u64; 6]>,
    reach_stats: [u64; 4],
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
                &state.crag,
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

#[allow(clippy::too_many_arguments)]
fn run_one(
    plan: &Plan,
    pi: usize,
    phase: &Phase,
    f: u32,
    items: &[Item],
    rel: &Rel,
    crag: &Crag,
    cfg: &Config,
    mount: &MountFn<'_>,
) -> ItemResult {
    let (t0, host) = (Instant::now(), items[f as usize].scope as usize);
    let mut cx = Cx::new(
        &plan.program,
        items,
        rel,
        crag,
        f,
        pi as u16,
        host,
        true,
        cfg,
    );
    cx.read_key(DepKey::Source(f));
    if cx.aborted() {
        (cx.s.cut, cx.s.cut_reason) = (true, "abort");
    } else {
        run_item_regions(&mut cx, plan, mount, f, host, pi, phase);
    }
    cx.into_result(f, t0, plan)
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
    let mut phase_evals = vec![[0u64; 6]; plan.program.functions.len()];
    let mut phase_reach = [0u64; 4];
    let memo_cap = if state.cfg.max_memos > 0 {
        state.cfg.max_memos
    } else if state.cfg.drop_memos {
        1_500_000
    } else {
        0
    };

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
                            .is_none_or(|d| d.iter().any(|&(k, v)| rel.version(k) != v)))
            })
            .collect();
        if stale.is_empty() {
            break;
        }
        total_items += stale.len();
        let mut deltas = Vec::new();
        let parallel = stale.len() >= 16 && !state.cfg.reference;
        let stream_out = state.cfg.drop_memos && laps == 1;

        for chunk in stale.chunks(2048) {
            if state.aborted() {
                break;
            }
            let results: Vec<ItemResult> = if parallel {
                let (items, rel, crag, cfg) = (&state.items, &state.rel, &state.crag, &state.cfg);
                chunk
                    .par_iter()
                    .map(|&f| run_one(plan, pi, phase, f, items, rel, crag, cfg, mount))
                    .collect()
            } else {
                chunk
                    .iter()
                    .take_while(|_| !state.aborted())
                    .map(|&f| {
                        run_one(
                            plan,
                            pi,
                            phase,
                            f,
                            &state.items,
                            &state.rel,
                            &state.crag,
                            &state.cfg,
                            mount,
                        )
                    })
                    .collect()
            };

            for mut res in results {
                let f = res.f;
                if let Some(tree) = res.tree {
                    if res.mutated_tree {
                        state.items[f as usize].version += 1;
                        let set = state.items[f as usize].set;
                        state.rel.bump(DepKey::Tree(f));
                        state.rel.bump(DepKey::Set(set));
                    }
                    state.items[f as usize].tree = tree;
                }
                if !res.cut_reason.is_empty() && res.cut_reason != "abort" {
                    events.on(Event::ItemCut {
                        phase: &phase.name,
                        file: &state.items[f as usize].tree.name,
                        reason: res.cut_reason,
                        ms: res.ms,
                    });
                }
                for &k in &res.touched_tags {
                    state.rel.bump(DepKey::Tag(f, k));
                }
                if phase.exclusive {
                    res.deps.retain(
                        |k, _| !matches!(*k, DepKey::Tree(t) | DepKey::Tag(t, _) if t == f),
                    );
                } else {
                    res.deps.retain(|k, _| {
                        !matches!(*k, DepKey::Tag(t, tag) if t == f && res.touched_tags.contains(&tag))
                    });
                }
                (hits, misses, cycles) =
                    (hits + res.hits, misses + res.misses, cycles + res.cycles);
                for (dst, src) in phase_evals.iter_mut().zip(res.eval_stats) {
                    for i in 0..6 {
                        dst[i] += src[i];
                    }
                }
                for i in 0..4 {
                    phase_reach[i] += res.reach_stats[i];
                }
                if stream_out {
                    if !res.out.is_empty() {
                        out_sink.write_bytes(&res.out);
                    }
                } else if !res.out.is_empty() || state.item_out.contains_key(&(pi, f)) {
                    state.item_out.insert((pi, f), res.out.into_boxed_slice());
                }
                deltas.extend(
                    state
                        .rel
                        .diff_item(pi as u16, f, &res.wrote, &state.crag.vals),
                );
                state
                    .item_deps
                    .insert((pi, f), res.deps.into_iter().collect());
            }
            if memo_cap > 0 && state.crag.len() >= memo_cap {
                state.crag.clear();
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
        let mut rows = Vec::new();
        for (fi, s) in phase_evals.iter().enumerate() {
            if let Function::Define(d) = &plan.program.functions[fi] {
                for (o, pair) in s.as_chunks::<2>().0.iter().enumerate() {
                    if pair[0] > 0 {
                        rows.push((d.name_sym, o as u8, pair[0], pair[1]));
                    }
                }
            }
        }
        let rsym = intern("reach");
        for (o, pair) in phase_reach.as_chunks::<2>().0.iter().enumerate() {
            if pair[0] > 0 {
                rows.push((rsym, o as u8, pair[0], pair[1]));
            }
        }
        if !rows.is_empty() {
            events.on(Event::EvalSummary {
                phase: &phase.name,
                rows: &rows,
            });
        }
    }
    let memos_now = state.crag.len();
    if state.cfg.drop_memos {
        state.crag.clear();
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
