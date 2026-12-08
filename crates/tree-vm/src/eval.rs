use rustc_hash::FxHashMap;

use std::borrow::Cow;
use std::time::Instant;

use crate::base::{Loc, Val, Vals, dedup, intern, resolve};
use crate::run::{Event, Outcome};
use crate::store::{Block, Deps, Edge, Key, Store};
use crate::term::{self, Build, Call, Elem, Env, Expr};
use crate::tree::{NONE, Node};

pub type Native = fn(&mut Cx<'_>, &Call, &Env) -> Vals;

#[derive(Debug, Clone)]
pub enum Body {
    Expr(Expr),
    Cases(Vec<Case>),
}

#[derive(Debug, Clone)]
pub struct Case {
    pub name: String,
    pub kinds: Option<Vec<u32>>,
    pub term: Elem,
    pub depth: usize,
    pub body: Expr,
}

#[derive(Debug, Clone)]
pub struct Define {
    pub name: String,
    pub params: Vec<u32>,
    pub body: Body,
}

pub trait Module {
    fn functions() -> Vec<(&'static str, Native)>;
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

pub struct Cx<'a> {
    pub observer: Option<&'a dyn crate::Observer>,
    pub phase: &'a str,
    pub nested_ns: u64,
    pub program: &'a Program,
    pub store: &'a mut Store,
    pub anchor: Loc,
    pub scope: usize,
    pub reads: Vec<Deps>,
    pub spare: Vec<Deps>,
    pub busy: Vec<(Vals, bool)>,
    pub key: Vec<Val>,
    pub cyclic: usize,
    pub merged: usize,
    pub out: &'a mut Vec<u8>,
    pub mounts: Vec<(Loc, String, String)>,
    pub staged: Vec<(Loc, u32)>,
    pub wrote: Vec<(u16, Loc, Edge)>,
    pub steps: u64,
    pub deadline: Option<std::time::Instant>,
    pub cut: bool,
}

impl Cx<'_> {
    pub fn read(&mut self, b: Block) {
        let v = self.store.version(b);
        if let Some(top) = self.reads.last_mut() {
            top.reads.entry(b).or_insert(v);
        }
    }
    pub fn depend(&mut self, id: u32) {
        match self.reads.as_mut_slice() {
            [base] => self.store.collect(id, base),
            [.., top] => _ = top.rows.insert(id),
            [] => {}
        }
    }
    pub fn merge(&mut self, mut deps: Deps) {
        if let Some(top) = self.reads.last_mut() {
            for (b, v) in deps.reads.drain() {
                top.reads.entry(b).or_insert(v);
            }
        }
        deps.rows.drain().for_each(|id| self.depend(id));
        self.spare.push(deps);
    }
    pub fn frame(&mut self) {
        let d = self.spare.pop().unwrap_or_default();
        self.reads.push(d);
    }
    pub fn timer(&mut self) -> Option<(Instant, u64)> {
        self.observer?;
        Some((Instant::now(), std::mem::take(&mut self.nested_ns)))
    }
    pub fn observe(
        &mut self,
        timer: Option<(Instant, u64)>,
        name: &str,
        sizes: [usize; 5],
        (outcome, id): (Outcome, u32),
    ) {
        let Some(o) = self.observer else {
            return;
        };
        let ns = self.spent(timer);
        let (phase, file) = (
            self.phase,
            &self.store.files[self.anchor.tree as usize].tree.name,
        );
        let kids = self.store.rows.get(id as usize).and_then(|r| r.as_deref());
        let kids = kids.map_or(&[][..], |r| &r.rows);
        o.on(Event::Evaluated {
            phase,
            file,
            name,
            sizes,
            ns,
            outcome,
            id,
            kids,
        });
    }
    pub fn spent(&mut self, timer: Option<(Instant, u64)>) -> u64 {
        let Some((t, outer)) = timer else {
            return 0;
        };
        let total = t.elapsed().as_nanos() as u64;
        total.saturating_sub(std::mem::replace(&mut self.nested_ns, outer + total))
    }
    pub fn node(&mut self, at: Loc) -> Node<'_> {
        self.read(Block::Tree(at.tree));
        self.store.node(at)
    }
    pub fn edges(&mut self, kind: u16, at: Loc, slot: usize) -> Vec<Edge> {
        self.read(Block::Edge(at.tree, kind, slot));
        self.store.edges(kind, at, slot).to_vec()
    }
    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, attrs: Box<[Val]>) {
        self.wrote.push((kind, from, Edge { other: to, attrs }));
    }
    pub fn apply_staged(&mut self) {
        for (at, holder) in std::mem::take(&mut self.staged) {
            let t = self.store.tree_mut(at.tree);
            let kids = t.nodes[holder as usize].kids.clone();
            t.adopt(at.node, t.nodes[at.node as usize].kids.len(), &kids);
            for (k, v) in std::mem::take(&mut t.nodes[holder as usize].tags) {
                t.set_tag(at.node, k, v);
            }
        }
    }
    pub fn arg(&mut self, c: &Call, i: usize, env: &Env) -> Vals {
        match c.args.get(i) {
            Some(e) => self.eval(e, env),
            None => Vals::new(),
        }
    }
    pub fn named<'c>(&self, c: &'c Call, name: &str) -> Option<&'c Expr> {
        let n = intern(name);
        c.named.iter().find(|x| x.0 == n).map(|x| &x.1)
    }
    pub fn sym(&mut self, c: &Call, i: usize, env: &Env) -> &'static str {
        let v = self.arg(c, i, env);
        resolve(v.first().map_or(intern(""), |x| self.symbol(*x)))
    }
    pub fn apply(&mut self, c: &Call, i: usize, env: &Env, x: Vals) -> Vals {
        match c.args.get(i) {
            Some(e) => self.apply_expr(e, env, x),
            None => Vals::new(),
        }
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
    pub fn eval(&mut self, e: &Expr, env: &Env) -> Vals {
        self.steps += 1;
        if self.steps & 255 == 1
            && self
                .deadline
                .is_some_and(|d| d <= std::time::Instant::now())
        {
            self.cut = true;
        }
        if self.cut {
            return Vals::new();
        }
        match e {
            Expr::Var(v) => term::get(env, *v).cloned().unwrap_or_default(),
            Expr::Lit(v) => v.clone(),
            Expr::Or(alts) => {
                for a in alts {
                    let v = self.eval(a, env);
                    if !v.is_empty() {
                        return v;
                    }
                }
                Vals::new()
            }
            Expr::Lambda(..) => Vals::new(),
            Expr::Term(t) => self.build(t, env),
            Expr::Call(c) => {
                let program = self.program;
                let Some(&f) = program.scopes[self.scope].names.get(&c.f) else {
                    return Vals::new();
                };
                match &program.functions[f as usize] {
                    Function::Native(n) => n(self, c, env),
                    Function::Define(d) => {
                        let args = (0..c.args.len()).map(|i| self.arg(c, i, env)).collect();
                        self.define(d, f, args)
                    }
                }
            }
        }
    }
    pub fn build(&mut self, t: &Elem, env: &Env) -> Vals {
        let at = self.anchor;
        let mut out = Vec::new();
        term::build(
            self,
            Build {
                ti: at.tree,
                at: at.node,
            },
            t,
            env,
            &mut out,
        );
        out.into_iter()
            .map(|n| Val::Node(Loc::new(at.tree as usize, n)))
            .collect()
    }
    pub fn anchored(
        &mut self,
        l: Loc,
        (k, d, t): (&Option<Vec<u32>>, usize, &Elem),
        env: &mut Env,
    ) -> bool {
        k.as_ref().is_none_or(|k| k.contains(&self.node(l).kind()))
            && (self.up(l, d)).is_some_and(|a| term::matches(self, t, a, env))
    }
    pub fn up(&mut self, at: Loc, depth: usize) -> Option<Loc> {
        let mut cur = at;
        for _ in 0..depth {
            let p = self.node(cur).parent()?;
            cur = p.loc();
        }
        Some(cur)
    }
    pub fn define(&mut self, d: &Define, f: u32, mut args: smallvec::SmallVec<[Vals; 4]>) -> Vals {
        let Some(first) = args.first().cloned() else {
            return self.run_define(d, f, &args);
        };
        let mut out = Vals::new();
        for v in first {
            args[0] = v.one();
            out.extend(self.run_define(d, f, &args));
        }
        dedup(out)
    }
    fn run_define(&mut self, d: &Define, f: u32, args: &[Vals]) -> Vals {
        let mut key = std::mem::take(&mut self.key);
        key.clear();
        key.push(Val::Int(self.scope as i64));
        for a in args {
            key.extend(a.iter().copied());
            key.push(Val::Stop);
        }
        let size = key.len();
        let key = Key::Call(f, key);
        let timer = self.timer();
        let found = self.store.row(&key);
        let i = found.map_or(usize::MAX, |id| !id as usize);
        if i < self.busy.len() {
            self.busy[i].1 = true;
            self.cyclic = self.cyclic.min(i);
            let vals = self.busy[i].0.clone();
            let sizes = [size, 0, vals.len(), 0, 0];
            self.observe(timer, &d.name, sizes, (Outcome::Cycle, u32::MAX));
            return vals;
        }
        if let Some(id) = found {
            self.depend(id);
            let row = self.store.rows[id as usize].as_ref().expect("valid row");
            self.wrote.extend(row.wrote.iter().cloned());
            self.out.extend_from_slice(&row.out);
            let sizes = [size, row.reads.len(), row.vals.len(), 0, 0];
            let vals = row.vals.clone();
            self.observe(timer, &d.name, sizes, (Outcome::Hit, id));
            if let Key::Call(_, k) = key {
                self.key = k;
            }
            return vals;
        }
        let (wrote, out) = (self.wrote.len(), self.out.len());
        let saved = std::mem::replace(&mut self.cyclic, usize::MAX);
        let depth = self.busy.len();
        self.store.derived.insert(key.clone(), !(depth as u32));
        self.busy.push((Vals::new(), false));
        let mut env: Env = d.params.iter().copied().zip(args.iter().cloned()).collect();
        let (mut iterations, merged) = (0, self.merged);
        let (vals, mut deps) = stacker::maybe_grow(1 << 16, 1 << 22, || {
            loop {
                iterations += 1;
                self.frame();
                let vals = match &d.body {
                    Body::Expr(e) => self.eval(e, &env),
                    Body::Cases(cases) => self.cases(cases, &mut env, None),
                };
                let deps = self.reads.pop().unwrap_or_default();
                let b = &mut self.busy[depth];
                if !b.1 || b.0 == vals || self.cut {
                    break (vals, deps);
                }
                b.0 = vals;
                b.1 = false;
            }
        });
        self.busy.pop();
        self.store.derived.remove(&key);
        let mut sizes = [size, deps.reads.len(), vals.len(), iterations, 0];
        let mut id = u32::MAX;
        if self.cyclic >= depth && !self.cut {
            self.cyclic = usize::MAX;
            sizes[4] = self.merged - merged;
            let row;
            (id, row) = self.store.insert(key, vals.clone(), &mut deps);
            (row.wrote, row.out) = (self.wrote[wrote..].into(), self.out[out..].into());
            self.depend(id);
            self.spare.push(deps);
        } else {
            self.merged += 1;
            self.merge(deps);
        }
        self.cyclic = self.cyclic.min(saved);
        self.observe(timer, &d.name, sizes, (Outcome::Miss, id));
        vals
    }
    pub fn cases(&mut self, cases: &[Case], env: &mut Env, mut n: Option<&mut [[u64; 5]]>) -> Vals {
        let at = env.first().and_then(|v| v.1.first().copied());
        let mark = env.len();
        for (i, c) in cases.iter().enumerate() {
            env.truncate(mark);
            let timer = self.timer();
            let ok = match at.and_then(Val::loc) {
                Some(l) => self.anchored(l, (&c.kinds, c.depth, &c.term), env),
                _ => matches!(c.term, Elem::Any),
            };
            let matched = self.spent(timer);
            let timer = ok.then(|| self.timer()).flatten();
            let v = if ok {
                self.eval(&c.body, env)
            } else {
                Vals::new()
            };
            if let Some(s) = n.as_deref_mut() {
                let d = [
                    1,
                    ok as u64,
                    !v.is_empty() as u64,
                    matched,
                    self.spent(timer),
                ];
                s[i].iter_mut().zip(d).for_each(|(a, b)| *a += b);
            }
            if !v.is_empty() {
                env.truncate(mark);
                return v.into_iter().filter(|x| *x != Val::Stop).collect();
            }
        }
        env.truncate(mark);
        Vals::new()
    }
    pub fn text(&mut self, v: Val) -> Cow<'_, str> {
        match v {
            Val::Sym(s) => resolve(s).into(),
            Val::Int(i) => i.to_string().into(),
            Val::Node(l) | Val::Type(l) => self.node(l).text().into(),
            Val::Stop => "".into(),
        }
    }
    pub fn symbol(&mut self, v: Val) -> u32 {
        match v {
            Val::Sym(s) => s,
            v => intern(&self.text(v)),
        }
    }
    pub fn owner(&mut self, at: Loc) -> Loc {
        self.read(Block::Tree(at.tree));
        let file = &mut self.store.files[at.tree as usize];
        let (nodes, owners) = (&file.tree.nodes, &mut file.owners);
        let (mut cur, scopes) = (at.node, &self.program.scope_kinds);
        let node = loop {
            let n = &nodes[cur as usize];
            match owners.get(&cur) {
                Some(&o) => break o,
                None if scopes.contains(&n.spec.kind) || n.parent == NONE => break cur,
                None => cur = n.parent,
            }
        };
        cur = at.node;
        while cur != node && owners.insert(cur, node).is_none() {
            cur = nodes[cur as usize].parent;
        }
        Loc { node, ..at }
    }
}
