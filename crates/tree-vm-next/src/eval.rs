use std::borrow::Cow;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::arena::{Id, hash};
use crate::ir::{
    Body, Call, Case, Define, Elem, Env, Expr, Head, Item, Outcome, Quant, Scope, Text, env_get,
    root_guard,
};
use crate::store::{DepKey, Edge, State, SubSlice};
use crate::tree::{NAMED_FLAG, NONE, Node, NodeSpec, SYNTH, Tree};
use crate::val::{
    LABELLED, Loc, NAMED, TRUE, Val, Vals, dedup, dedup_by, hash_vals_128, intern, kind_bit, live,
    resolve,
};

pub type Native = fn(&mut Cx<'_>, &Call, &mut Env) -> Vals;
pub type MountFn<'a> = dyn Fn(u32, &str, &str, &str) -> Option<(Tree, u32)> + Sync + 'a;

pub enum Function {
    Native(Native),
    Define(Define),
}

pub struct Program {
    pub functions: Vec<Function>,
    pub scopes: Vec<Scope>,
    pub edges: Vec<String>,
    pub attrs: Vec<String>,
    pub scope_kinds: Vec<u32>,
    pub root: u32,
}

#[derive(Default)]
pub(crate) struct Scratch {
    pub anchor: Loc,
    pub mutated_tree: bool,
    pub local_tag_vers: FxHashMap<u32, u32>,
    pub local_subtrees: FxHashMap<u64, Arc<SubSlice>>,
    pub wrote: Vec<Edge>,
    pub out: Vec<u8>,
    pub in_emit: bool,
    pub tmp_buf: Vec<u8>,
    pub tmp_spans: Vec<(u32, u32)>,
    pub mounts: Vec<(Loc, String, String)>,
    pub hits: u64,
    pub misses: u64,
    pub cycles: u64,
    pub cut: bool,
    pub cut_reason: &'static str,
    pub eval_stats: Vec<[u64; 6]>,
    local_tree_rev: u32,
    local_rev: u32,
    verified: FxHashMap<u32, bool>,
    busy_hash: Vec<u64>,
    busy: Vec<(u32, SmallVec<[Val; 4]>, Vals, bool)>,
    dep_keys: Vec<(DepKey, u32)>,
    dep_memos: Vec<u32>,
    dk_floor: usize,
    dm_floor: usize,
    low: usize,
    staged: Vec<(Loc, u32)>,
    staged_tags: Vec<(Loc, u32, Val)>,
    holders: Vec<u32>,
    steps: u64,
}

pub struct Cx<'a> {
    pub program: &'a Program,
    pub state: &'a State,
    pub(crate) local_tree: Option<Tree>,
    pub cur_item: u32,
    pub phase_idx: u16,
    pub scope: usize,
    pub track_deps: bool,
    deadline: Option<Instant>,
    pub(crate) s: Scratch,
}

fn is_flat(it: &Item) -> bool {
    matches!(it.elem, Elem::Tag(..) | Elem::Text(_))
}

fn push_u<T: PartialEq>(v: &mut Vec<T>, floor: usize, x: T) {
    if v.len() == floor || v.last() != Some(&x) {
        v.push(x);
    }
}

fn push_str(s: &mut Scratch, txt: &str) -> Option<Val> {
    if txt.is_empty() {
        return None;
    }
    if !s.in_emit {
        return Some(Val::Sym(intern(txt)));
    }
    let (off, id) = (s.tmp_buf.len() as u32, s.tmp_spans.len() as u32);
    s.tmp_buf.extend_from_slice(txt.as_bytes());
    s.tmp_spans.push((off, txt.len() as u32));
    Some(Val::Tmp(id))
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
        let eval_stats = if cfg.observe {
            vec![[0; 6]; program.functions.len() + 1]
        } else {
            Vec::new()
        };
        let deadline =
            (cfg.budget_ms > 0).then(|| Instant::now() + Duration::from_millis(cfg.budget_ms));
        Self {
            program,
            state,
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

    pub fn mark_mutated(&mut self) {
        self.s.mutated_tree = true;
        self.s.local_tree_rev = self.s.local_tree_rev.wrapping_add(1);
        self.s.local_rev = self.s.local_rev.wrapping_add(1);
        self.s.verified.clear();
    }

    pub(crate) fn record(&mut self, slot: u32, outcome: Outcome, ns: u64) {
        let (i, c) = match outcome {
            Outcome::Hit => (0, &mut self.s.hits),
            Outcome::Miss => (2, &mut self.s.misses),
            Outcome::Cycle => (4, &mut self.s.cycles),
        };
        *c += 1;
        if let Some(r) = self.s.eval_stats.get_mut(slot as usize) {
            (r[i], r[i + 1]) = (r[i] + 1, r[i + 1] + ns);
        }
    }

    pub(crate) fn roots(&self, set: &[Val]) -> Vec<Loc> {
        let sees = &self.program.scopes[self.scope].sees;
        let mut out = Vec::new();
        for &v in set {
            match v {
                Val::Node(l) | Val::Type(l) => out.push(l),
                Val::Sym(s) => out.extend(
                    self.state
                        .set_members(s, sees)
                        .map(|(t, r, _)| Loc::new(t, r)),
                ),
                _ => {}
            }
        }
        out
    }

    pub fn dep_version(&self, k: DepKey) -> u32 {
        let base = self.state.rel.version(k);
        if self.s.local_rev == 0 {
            return base;
        }
        let d = match k {
            DepKey::Tree(t) if t == self.cur_item => self.s.local_tree_rev,
            DepKey::Tag(t, k) if t == self.cur_item => self
                .s
                .local_tree_rev
                .wrapping_add(self.s.local_tag_vers.get(&k).copied().unwrap_or(0)),
            _ => 0,
        };
        if d > 0 {
            base.wrapping_add(0x8000_0000).wrapping_add(d)
        } else {
            base
        }
    }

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
        push_u(&mut self.s.dep_keys, self.s.dk_floor, (k, v));
    }

    pub(crate) fn push_dep_frame(&mut self) -> (usize, usize, usize, usize) {
        let (dk, dm) = (self.s.dep_keys.len(), self.s.dep_memos.len());
        (
            dk,
            dm,
            std::mem::replace(&mut self.s.dk_floor, dk),
            std::mem::replace(&mut self.s.dm_floor, dm),
        )
    }

    pub(crate) fn take_deps(
        &mut self,
        (dk, dm, pk, pm): (usize, usize, usize, usize),
    ) -> FxHashMap<DepKey, u32> {
        let map = self
            .state
            .crag
            .flatten_deps(&self.s.dep_keys[dk..], &self.s.dep_memos[dm..]);
        self.s.dep_keys.truncate(dk);
        self.s.dep_memos.truncate(dm);
        (self.s.dk_floor, self.s.dm_floor) = (pk, pm);
        map
    }

    pub fn tree(&self, ti: u32) -> &Tree {
        self.local_tree
            .as_ref()
            .filter(|_| ti == self.cur_item)
            .unwrap_or(&self.state.items[ti as usize].tree)
    }

    pub fn node(&mut self, at: Loc) -> Node<'_> {
        self.read_key(DepKey::Tree(at.tree));
        Node {
            tree: self.tree(at.tree),
            id: at.node,
            ti: at.tree,
        }
    }

    pub fn local_tree_mut(&mut self, ti: u32) -> &mut Tree {
        debug_assert_eq!(ti, self.cur_item);
        self.local_tree.get_or_insert_with(|| {
            let mut t = self.state.items[ti as usize].tree.clone();
            t.born = vec![0; t.nodes.len() / 64 + 1];
            t
        })
    }

    pub fn node_tag(&mut self, at: Loc, k: u32) -> Option<Val> {
        self.read_key(if k == NAMED || k == LABELLED {
            DepKey::Tree(at.tree)
        } else {
            DepKey::Tag(at.tree, k)
        });
        self.tree(at.tree).tag(at.node, k)
    }

    fn clean(&mut self, v: Val) -> Val {
        if matches!(v, Val::Tmp(_)) {
            Val::Sym(self.symbol(v))
        } else {
            v
        }
    }

    pub fn set_tag(&mut self, at: Loc, k: u32, v: Val) {
        let v = self.clean(v);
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
        let attrs = if self.s.in_emit && attrs.iter().any(|v| matches!(v, Val::Tmp(_))) {
            let c: SmallVec<[Val; 4]> = attrs.iter().map(|&v| self.clean(v)).collect();
            self.state.crag.vals.push(&c)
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
        let t = self.node(at).tree;
        let mut cur = at.node;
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
        let (t, kinds) = (self.tree(at.tree), &self.program.scope_kinds);
        if let Some(&o) = t.owner.get(at.node as usize) {
            return Loc::new(at.tree, o);
        }
        let mut n = at.node;
        while !kinds.contains(&t.nodes[n as usize].spec.kind) && t.nodes[n as usize].parent != NONE
        {
            n = t.nodes[n as usize].parent;
        }
        Loc::new(at.tree, n)
    }

    pub fn text(&mut self, v: Val) -> Cow<'_, str> {
        match v {
            Val::Sym(s) => resolve(s).into(),
            Val::Tmp(i) => {
                let (o, n) = self.s.tmp_spans[i as usize];
                std::str::from_utf8(&self.s.tmp_buf[o as usize..(o + n) as usize])
                    .unwrap_or("")
                    .into()
            }
            Val::Int(i) => i.to_string().into(),
            Val::Node(l) | Val::Type(l) => self.node(l).text().into(),
            Val::Stop => "".into(),
        }
    }

    pub fn write_out(&mut self, v: Val) {
        match v {
            Val::Int(i) => {
                let _ = write!(&mut self.s.out, "{i}");
            }
            Val::Stop => {}
            Val::Sym(s) => self.s.out.extend_from_slice(resolve(s).as_bytes()),
            Val::Tmp(i) => {
                let (o, n) = self.s.tmp_spans[i as usize];
                self.s
                    .out
                    .extend_from_slice(&self.s.tmp_buf[o as usize..(o + n) as usize]);
            }
            Val::Node(l) | Val::Type(l) => {
                self.read_key(DepKey::Tree(l.tree));
                let t = self
                    .local_tree
                    .as_ref()
                    .filter(|_| l.tree == self.cur_item)
                    .unwrap_or(&self.state.items[l.tree as usize].tree);
                self.s.out.extend_from_slice(t.text(l.node).as_bytes());
            }
        }
    }

    pub fn node_text_val(&mut self, l: Loc) -> Option<Val> {
        self.read_key(DepKey::Tree(l.tree));
        let t = self
            .local_tree
            .as_ref()
            .filter(|_| l.tree == self.cur_item)
            .unwrap_or(&self.state.items[l.tree as usize].tree);
        push_str(&mut self.s, t.text(l.node))
    }

    pub fn str_val(&mut self, txt: &str) -> Option<Val> {
        push_str(&mut self.s, txt)
    }

    pub fn symbol(&mut self, v: Val) -> u32 {
        if let Val::Sym(s) = v {
            s
        } else {
            intern(&self.text(v))
        }
    }

    pub fn arg(&mut self, c: &Call, i: usize, env: &mut Env) -> Vals {
        c.args.get(i).map_or_else(Vals::new, |e| self.eval(e, env))
    }
    pub fn sym(&mut self, c: &Call, i: usize, env: &mut Env) -> &'static str {
        let v = self.arg(c, i, env);
        resolve(v.first().map_or(0, |x| self.symbol(*x)))
    }
    pub fn apply(&mut self, e: Option<&Expr>, env: &mut Env, x: Vals) -> Vals {
        match e {
            Some(Expr::Lambda(p, body)) => {
                env.push((*p, x));
                let r = self.eval(body, env);
                env.pop();
                r
            }
            Some(other) => self.eval(other, env),
            None => Vals::new(),
        }
    }

    pub(crate) fn apply_staged(&mut self) {
        for (at, k, v) in std::mem::take(&mut self.s.staged_tags) {
            self.set_tag(at, k, v);
        }
        for (at, h) in std::mem::take(&mut self.s.staged) {
            if self.tree(at.tree).nodes[h as usize].first != NONE {
                self.mark_mutated();
                let t = self.local_tree_mut(at.tree);
                while t.nodes[h as usize].first != NONE {
                    t.splice(t.nodes[h as usize].first, at.node, NONE);
                }
            }
            for (k, v) in self.local_tree_mut(at.tree).drain_tags(h) {
                self.set_tag(at, k, v);
            }
            self.s.holders.push(h);
        }
    }

    pub fn eval(&mut self, e: &Expr, env: &mut Env) -> Vals {
        self.s.steps += 1;
        if self.s.steps & 4095 == 0 {
            let r = if self.state.aborted() {
                "abort"
            } else if self.deadline.is_some_and(|d| Instant::now() >= d) {
                "timeout"
            } else if self.state.cfg.max_edges > 0 && self.s.wrote.len() > self.state.cfg.max_edges
            {
                "edges"
            } else {
                ""
            };
            if !r.is_empty() {
                (self.s.cut, self.s.cut_reason) = (true, r);
            }
        }
        if self.s.cut {
            return Vals::new();
        }
        match e {
            Expr::Var(v) => env_get(env, *v).cloned().unwrap_or_default(),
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
                self.build(at, t, env, &mut out);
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

    fn verify_memo(&mut self, id: u32) -> bool {
        if let Some(&ok) = self.s.verified.get(&id) {
            return ok;
        }
        let crag = &self.state.crag;
        let m = *crag.memos.get(Id(id));
        let ok = crag
            .dep_keys
            .get(m.dep_keys)
            .iter()
            .all(|&(k, v)| self.dep_version(k) == v)
            && crag
                .dep_memos
                .get(m.dep_memos)
                .iter()
                .all(|&c| stacker::maybe_grow(1 << 16, 1 << 22, || self.verify_memo(c)));
        self.s.verified.insert(id, ok);
        ok
    }

    fn memo(
        &mut self,
        stat_f: u32,
        memo_f: u32,
        args: &[Vals],
        mut body: impl FnMut(&mut Self) -> Vals,
    ) -> Vals {
        let mut key: SmallVec<[Val; 4]> = SmallVec::from_elem(Val::Int(self.scope as i64), 1);
        for a in args {
            if a.len() <= 4 {
                key.extend_from_slice(a);
            } else {
                let h = hash_vals_128(a);
                key.extend_from_slice(&[
                    Val::Node(Loc::new(u32::MAX, a.len() as u32)),
                    Val::Int(h as i64),
                    Val::Int((h >> 64) as i64),
                ]);
            }
            key.push(Val::Stop);
        }
        let h = hash(&(self.phase_idx, memo_f, key.as_slice()));
        let active = self
            .s
            .busy_hash
            .iter()
            .enumerate()
            .rev()
            .find(|&(i, &bh)| bh == h && self.s.busy[i].0 == memo_f && self.s.busy[i].1 == key);
        if let Some((d, _)) = active {
            (self.s.busy[d].3, self.s.low) = (true, self.s.low.min(d));
            self.record(stat_f, Outcome::Cycle, 0);
            return self.s.busy[d].2.clone();
        }
        let cache = self.track_deps
            && !self.state.cfg.reference
            && !(self.s.in_emit && key.iter().any(|v| matches!(v, Val::Tmp(_))));
        if cache {
            for id in self.state.crag.find(h, self.phase_idx, memo_f, &key) {
                if self.verify_memo(id.0) {
                    push_u(&mut self.s.dep_memos, self.s.dm_floor, id.0);
                    let (crag, m) = (&self.state.crag, *self.state.crag.memos.get(id));
                    self.s.wrote.extend_from_slice(crag.edges.get(m.edges));
                    self.s.out.extend_from_slice(crag.out.get(m.out));
                    self.record(stat_f, Outcome::Hit, 0);
                    return Vals::from_slice(crag.vals.get(m.val));
                }
            }
        }
        let t0 = (memo_f == stat_f && self.state.cfg.observe && self.s.misses & 15 == 0)
            .then(Instant::now);
        let (dkm, dmm, pfk, pfm) = self.push_dep_frame();
        let (wm, om, saved_low, depth, st) = (
            self.s.wrote.len(),
            self.s.out.len(),
            std::mem::replace(&mut self.s.low, usize::MAX),
            self.s.busy.len(),
            self.s.steps,
        );
        self.s.busy_hash.push(h);
        self.s.busy.push((memo_f, key, Vals::new(), false));
        let mut cyc = false;
        let vals = stacker::maybe_grow(1 << 16, 1 << 22, || {
            loop {
                self.s.wrote.truncate(wm);
                self.s.out.truncate(om);
                self.s.dep_keys.truncate(dkm);
                self.s.dep_memos.truncate(dmm);
                let got = body(self);
                if !self.s.busy[depth].3 || self.s.busy[depth].2 == got || self.s.cut {
                    break got;
                }
                cyc = true;
                (self.s.busy[depth].2, self.s.busy[depth].3) = (got, false);
            }
        });
        self.s.busy_hash.pop();
        let key = self.s.busy.pop().expect("busy").1;
        (self.s.dk_floor, self.s.dm_floor) = (pfk, pfm);
        let raw_k = &self.s.dep_keys[dkm..];
        let cost = if cyc { 64 } else { self.s.steps - st };
        let store = cache
            && !self.s.cut
            && !(self.s.in_emit && vals.iter().any(|v| matches!(v, Val::Tmp(_))))
            && self.s.low >= depth
            && (cost >= 8 || !self.s.wrote[wm..].is_empty() || !self.s.out[om..].is_empty())
            && !(self.s.local_rev > 0
                && raw_k
                    .iter()
                    .any(|&(k, _)| self.dep_version(k) != self.state.rel.version(k)))
            && raw_k.iter().all(|&(k, v)| self.dep_version(k) == v);
        if store {
            let dk: SmallVec<[_; 8]> = dedup_by(raw_k, |&(k, _)| k);
            let dm: SmallVec<[_; 8]> = dedup_by(&self.s.dep_memos[dmm..], |&m| m);
            self.s.low = usize::MAX;
            let id = self.state.crag.push(
                h,
                self.phase_idx,
                memo_f,
                &key,
                &vals,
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
        self.s.low = self.s.low.min(saved_low);
        if memo_f == stat_f {
            self.record(
                stat_f,
                Outcome::Miss,
                t0.map_or(0, |t| (t.elapsed().as_nanos() as u64) * 16),
            );
        }
        vals
    }

    fn call_define(&mut self, d: &Define, f: u32, args: SmallVec<[Vals; 4]>) -> Vals {
        let one = |cx: &mut Self, a: &[Vals]| {
            cx.memo(f, f, a, |cx| {
                let mut env: Env = d.params.iter().copied().zip(a.iter().cloned()).collect();
                match &d.body {
                    Body::Expr(e) => cx.eval(e, &mut env),
                    Body::Cases(cs) => cx.cases(cs.iter(), &mut env),
                }
            })
        };
        if args.is_empty() || args[0].len() == 1 {
            return one(self, &args);
        }
        let batch = |cx: &mut Self, mut a: SmallVec<[Vals; 4]>| {
            let mut out = Vals::new();
            for v in std::mem::take(&mut a[0]) {
                a[0] = v.one();
                out.extend(one(cx, &a));
            }
            dedup(out)
        };
        if args[0].len() > 4 && self.track_deps && !self.state.cfg.reference {
            self.memo(f, f | 0x8000_0000, &args, |cx| batch(cx, args.clone()))
        } else {
            batch(self, args)
        }
    }

    pub fn cases<'c>(&mut self, cases: impl IntoIterator<Item = &'c Case>, env: &mut Env) -> Vals {
        let (at, mark) = (env.first().and_then(|v| v.1.first().copied()), env.len());
        for c in cases {
            env.truncate(mark);
            let ok = match at.and_then(Val::loc) {
                Some(l) => self
                    .up(l, c.depth)
                    .is_some_and(|a| self.matches(&c.term, a, env)),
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

    fn text_ok(&mut self, t: &Text, v: Val, env: &mut Env) -> bool {
        match t {
            Text::Lit(l) => resolve(*l) == self.text(v),
            Text::Re(r) => r.is_match(&self.text(v)),
            Text::Hole(e) => {
                let s = self.symbol(v);
                self.eval(e, env).iter().any(|x| self.symbol(*x) == s)
            }
        }
    }

    fn head_ok(&mut self, heads: &[Head], kind: u32, env: &mut Env) -> bool {
        heads.iter().any(|hd| match hd {
            Head::Any => true,
            Head::Kind(k) => kind == *k,
            Head::Hole(e) => self.eval(e, env).contains(&Val::Sym(kind)),
            Head::Data(n) => self.program.scopes[self.scope]
                .data
                .get(n)
                .is_some_and(|v| v.contains(&Val::Sym(kind))),
            Head::Not(hs) => !self.head_ok(hs, kind, env),
        })
    }

    pub fn matches(&mut self, e: &Elem, at: Loc, env: &mut Env) -> bool {
        match e {
            Elem::Any => true,
            Elem::Alt(alts) => alts.iter().any(|a| self.matches(a, at, env)),
            Elem::Capture(name, test, _) => {
                let bound = env_get(env, *name).map(|v| v.contains(&Val::Node(at)));
                if bound == Some(false) {
                    return false;
                }
                if let Some((neg, t)) = test {
                    let (mark, ok) = (env.len(), self.matches(t, at, env));
                    if *neg {
                        env.truncate(mark);
                    }
                    if ok == *neg {
                        return false;
                    }
                }
                if bound.is_none() {
                    env.push((*name, Val::Node(at).one()));
                }
                true
            }
            Elem::Node(heads, items) => {
                let kind = self.node(at).kind();
                if !self.head_ok(heads, kind, env) {
                    return false;
                }
                let mark = env.len();
                let ok = items
                    .iter()
                    .filter(|it| is_flat(it))
                    .all(|it| self.matches(&it.elem, at, env) != it.neg)
                    && self.sequence(items, at, env);
                if !ok {
                    env.truncate(mark);
                }
                ok
            }
            Elem::Text(t) => self.text_ok(t, Val::Node(at), env),
            Elem::Tag(k, v) => match (self.node_tag(at, *k), v) {
                (None, _) => false,
                (Some(_), None) => true,
                (Some(x), Some(t)) => self.text_ok(t, x, env),
            },
            Elem::Hole(x, _) => self.eval(x, env).contains(&Val::Node(at)),
            Elem::Extend(..) => false,
        }
    }

    fn scan_kid(
        &mut self,
        it: &Item,
        at: Loc,
        from: u32,
        end: u32,
        env: &mut Env,
        keep: bool,
    ) -> (u32, Vals) {
        let root = self.program.root;
        let (mut k, end) = match env_get(env, root).map(SmallVec::as_slice) {
            Some([Val::Node(l)])
                if it.quant != Quant::Star
                    && l.tree == at.tree
                    && root_guard(&it.elem, root).is_some() =>
            {
                let (t, mut cur) = (self.tree(at.tree), l.node);
                while cur != NONE && t.nodes[cur as usize].parent != at.node {
                    cur = t.nodes[cur as usize].parent;
                }
                if cur == NONE || !t.kids(at.node).skip_while(|&x| x != from).any(|x| x == cur) {
                    return (NONE, Vals::new());
                }
                (cur, t.nodes[cur as usize].next)
            }
            _ => (from, end),
        };
        let (mark, mut got) = (env.len(), Vals::new());
        while k != end {
            let l = Loc::new(at.tree, k);
            let ok = it
                .field
                .is_none_or(|f| f == self.tree(at.tree).nodes[k as usize].spec.field)
                && self.matches(&it.elem, l, env);
            if !keep || !ok || it.quant == Quant::Star {
                env.truncate(mark);
            }
            if ok {
                if it.quant != Quant::Star {
                    return (k, got);
                }
                got.push(Val::Node(l));
            }
            k = self.tree(at.tree).nodes[k as usize].next;
        }
        (NONE, got)
    }

    fn sequence(&mut self, items: &[Item], at: Loc, env: &mut Env) -> bool {
        let first = self.tree(at.tree).nodes[at.node as usize].first;
        let mut pos = first;
        for (i, it) in items.iter().enumerate() {
            if is_flat(it) {
                continue;
            }
            if it.neg {
                if self.scan_kid(it, at, first, NONE, env, false).0 != NONE {
                    return false;
                }
            } else if it.quant == Quant::Star {
                let end = items[i + 1..]
                    .iter()
                    .find(|x| !is_flat(x) && !x.neg && x.quant != Quant::Star)
                    .map_or(NONE, |n| self.scan_kid(n, at, pos, NONE, env, false).0);
                let got = self.scan_kid(it, at, pos, end, env, false).1;
                if let Elem::Capture(n, ..) = it.elem {
                    env.push((n, got));
                }
                pos = end;
            } else {
                match self.scan_kid(it, at, pos, NONE, env, true).0 {
                    NONE if it.quant == Quant::Opt => {
                        if let Elem::Capture(n, ..) = it.elem {
                            env.push((n, Vals::new()));
                        }
                    }
                    NONE => return false,
                    j => pos = self.tree(at.tree).nodes[j as usize].next,
                }
            }
        }
        true
    }

    pub fn build(&mut self, b: Loc, e: &Elem, env: &mut Env, out: &mut Vec<u32>) {
        match e {
            Elem::Node(heads, items) => {
                let kind = match heads.first() {
                    Some(Head::Kind(k)) => *k,
                    Some(Head::Hole(x)) => self
                        .eval(x, env)
                        .first()
                        .copied()
                        .map_or(0, |v| self.symbol(v)),
                    _ => 0,
                };
                let id = self.synth(b, kind, 0, NAMED_FLAG | SYNTH);
                self.fill(b, id, items, env);
                out.push(id);
            }
            Elem::Alt(a) => {
                if let Some(x) = a.first() {
                    self.build(b, x, env, out);
                }
            }
            Elem::Capture(n, _, rk) => {
                for &v in env_get(env, *n).map(SmallVec::as_slice).unwrap_or(&[]) {
                    self.place(b, v, *rk, out);
                }
            }
            Elem::Hole(x, rk) => {
                for v in self.eval(x, env) {
                    self.place(b, v, *rk, out);
                }
            }
            Elem::Extend(n, items) => {
                let tag_only = items.iter().all(|it| matches!(it.elem, Elem::Tag(..)));
                for v in env_get(env, *n).cloned().unwrap_or_default() {
                    let Some(l) = v.loc().filter(|l| l.tree == b.tree) else {
                        continue;
                    };
                    if tag_only {
                        for it in items {
                            if let Elem::Tag(k, tv) = &it.elem
                                && let Some(val) = self.eval_tag(tv.as_ref(), env)
                            {
                                self.s.staged_tags.push((l, *k, val));
                            }
                        }
                    } else {
                        let h = self.s.holders.pop().unwrap_or_else(|| {
                            self.local_tree_mut(b.tree).add(NONE, NodeSpec::default())
                        });
                        self.fill(b, h, items, env);
                        self.s.staged.push((l, h));
                    }
                    out.push(l.node);
                }
            }
            Elem::Text(Text::Lit(s)) => out.push(self.synth(b, *s, *s, SYNTH)),
            _ => {}
        }
    }

    fn synth(&mut self, b: Loc, kind: u32, sym: u32, flags: u32) -> u32 {
        let t = self.local_tree_mut(b.tree);
        let base = t.nodes[b.node as usize].spec;
        t.add(
            NONE,
            NodeSpec {
                kind,
                sym,
                flags,
                field: 0,
                ..base
            },
        )
    }

    fn place(&mut self, b: Loc, v: Val, rk: Option<u32>, out: &mut Vec<u32>) {
        let id = match v {
            Val::Node(l) if l.tree == b.tree => {
                let t = self.local_tree_mut(b.tree);
                let mut up = t.nodes[l.node as usize].parent;
                while up != b.node && up != NONE {
                    up = t.nodes[up as usize].parent;
                }
                if up == b.node || (t.nodes[l.node as usize].parent == NONE && l.node != t.root) {
                    l.node
                } else {
                    t.copy(None, l.node, NONE, 0)
                }
            }
            Val::Stop => return,
            other => {
                let s = self.symbol(other);
                let named = self.tree(b.tree).nodes[b.node as usize].spec.flags & NAMED_FLAG;
                self.synth(b, s, s, named | SYNTH)
            }
        };
        if let Some(k) = rk {
            let s = self.symbol(Val::Node(Loc::new(b.tree, id)));
            let t = self.local_tree_mut(b.tree);
            t.invalidate_index();
            t.kind_mask |= kind_bit(k);
            (
                t.nodes[id as usize].spec.kind,
                t.nodes[id as usize].spec.sym,
            ) = (k, s);
            self.mark_mutated();
        }
        out.push(id);
    }

    fn eval_tag(&mut self, v: Option<&Text>, env: &mut Env) -> Option<Val> {
        match v {
            None => Some(TRUE),
            Some(Text::Lit(s)) => Some(Val::Sym(*s)),
            Some(Text::Hole(x)) => self
                .eval(x, env)
                .first()
                .copied()
                .filter(|&v| v != Val::Stop),
            _ => None,
        }
    }

    fn fill(&mut self, b: Loc, id: u32, items: &[Item], env: &mut Env) {
        for it in items {
            match &it.elem {
                Elem::Text(t) => {
                    let sym = match t {
                        Text::Lit(s) => *s,
                        Text::Hole(x) => {
                            let mut s = String::new();
                            for v in live(&self.eval(x, env)) {
                                s.push_str(&self.text(v));
                            }
                            intern(&s)
                        }
                        _ => continue,
                    };
                    let spec = &mut self.local_tree_mut(b.tree).nodes[id as usize].spec;
                    (spec.sym, spec.flags) = (sym, spec.flags | SYNTH);
                }
                Elem::Tag(k, v) => {
                    if let Some(val) = self.eval_tag(v.as_ref(), env) {
                        self.local_tree_mut(b.tree).set_tag(id, *k, val);
                    }
                }
                elem => {
                    let mut kids = Vec::new();
                    self.build(b, elem, env, &mut kids);
                    let empty_opt = it.quant == Quant::Opt
                        && matches!(elem, Elem::Node(_, inner) if inner.iter().any(|i| !is_flat(i)))
                        && !kids.is_empty()
                        && kids
                            .iter()
                            .all(|k| self.tree(b.tree).nodes[*k as usize].first == NONE);
                    if empty_opt {
                        continue;
                    }
                    kids.retain(|k| *k != id);
                    let t = self.local_tree_mut(b.tree);
                    for &k in &kids {
                        if let Some(f) = it.field {
                            t.nodes[k as usize].spec.field = f;
                        }
                        t.splice(k, id, NONE);
                    }
                }
            }
        }
    }
}
