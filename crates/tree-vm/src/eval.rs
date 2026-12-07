use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::base::{Loc, Val, Vals, dedup, intern, resolve};
use crate::store::{Block, Edge, Key, Reads, Row, Store};
use crate::term::{self, Build, Elem, Env};
use crate::tree::{NONE, Node};

#[derive(Debug, Clone)]
pub enum Expr {
    Var(u32),
    Lit(Vals),
    Term(Arc<Elem>),
    Call(Arc<Call>),
    Lambda(u32, Arc<Expr>),
    Or(Vec<Expr>),
}

#[derive(Debug, Clone)]
pub struct Call {
    pub f: u32,
    pub args: Vec<Expr>,
    pub named: Vec<(u32, Expr)>,
}

pub type Native = fn(&mut Cx<'_>, &Call, &Env) -> Vals;

#[derive(Debug, Clone)]
pub enum Body {
    Expr(Expr),
    Cases(Vec<Case>),
}

#[derive(Debug, Clone)]
pub struct Case {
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
    const NAME: &'static str;
    fn functions() -> Vec<(&'static str, Native)>;
}

pub enum Function {
    Native(Native),
    Define(Define),
}

#[derive(Default, Clone)]
pub struct Scope {
    pub names: FxHashMap<u32, u32>,
    pub data: FxHashMap<u32, Vec<u32>>,
    pub sees: Vec<u32>,
}

pub struct Program {
    pub functions: Vec<Function>,
    pub scopes: Vec<Scope>,
    pub edges: Vec<String>,
    pub scope_kinds: Vec<u32>,
    pub root: u32,
}

pub struct Cx<'a> {
    pub program: &'a Program,
    pub store: &'a mut Store,
    pub anchor: Loc,
    pub scope: usize,
    pub reads: Vec<Reads>,
    pub busy: FxHashMap<Key, (usize, Vals, bool)>,
    pub cyclic: usize,
    pub out: &'a mut Vec<u8>,
    pub mounts: Vec<(Loc, String, String)>,
    pub staged: Vec<(Loc, u32)>,
    pub wrote: Vec<(u16, Loc, Edge)>,
    pub steps: u64,
}

impl Cx<'_> {
    pub fn read(&mut self, b: Block) {
        let v = self.store.version(b);
        if let Some(top) = self.reads.last_mut() {
            top.entry(b).or_insert(v);
        }
    }
    pub fn merge(&mut self, reads: &Reads) {
        if let Some(top) = self.reads.last_mut() {
            for (b, v) in reads {
                top.entry(*b).or_insert(*v);
            }
        }
    }
    pub fn node(&mut self, at: Loc) -> Node<'_> {
        self.read(Block::Tree(at.tree));
        self.store.node(at)
    }
    pub fn edges(&mut self, kind: u16, at: Loc, by_site: bool) -> Vec<Edge> {
        self.read(Block::Edge(at.tree, kind, by_site));
        self.store.edges(kind, at, by_site).to_vec()
    }
    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, site: Option<Loc>, resolution: u32) {
        let e = Edge {
            other: to,
            site,
            resolution,
        };
        self.store.link(kind, from, e);
        self.wrote.push((kind, from, e));
    }
    pub fn apply_staged(&mut self) {
        for (at, holder) in std::mem::take(&mut self.staged) {
            let t = self.store.tree_mut(at.tree);
            for k in std::mem::take(&mut t.nodes[holder as usize].kids) {
                t.nodes[k as usize].parent = at.node;
                t.nodes[at.node as usize].kids.push(k);
            }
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
    pub fn named(&self, c: &Call, name: &str) -> Option<Expr> {
        let n = intern(name);
        c.named.iter().find(|x| x.0 == n).map(|x| x.1.clone())
    }
    pub fn sym(&mut self, c: &Call, i: usize, env: &Env) -> String {
        match c.args.get(i) {
            Some(Expr::Lit(v)) => v.first().map(|x| self.text(*x)).unwrap_or_default(),
            Some(e) => {
                let v = self.eval(e, env);
                v.first().map(|x| self.text(*x)).unwrap_or_default()
            }
            None => String::new(),
        }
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
                        let args: Vec<Vals> =
                            (0..c.args.len()).map(|i| self.arg(c, i, env)).collect();
                        self.define(d, f, &args)
                    }
                }
            }
        }
    }
    pub fn build(&mut self, t: &Elem, env: &Env) -> Vals {
        let at = self.anchor;
        self.store.tree_mut(at.tree);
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
            .map(|n| {
                Val::Node(Loc {
                    tree: at.tree,
                    node: n,
                })
            })
            .collect()
    }
    pub fn matches(&mut self, t: &Elem, at: Loc, env: &mut Env) -> bool {
        term::matches(self, t, at, env)
    }
    pub fn data(&self, name: u32) -> Vec<u32> {
        self.program.scopes[self.scope]
            .data
            .get(&name)
            .cloned()
            .unwrap_or_default()
    }
    pub fn up(&mut self, at: Loc, depth: usize) -> Option<Loc> {
        let mut cur = at;
        for _ in 0..depth {
            let p = self.node(cur).parent()?;
            cur = p.loc();
        }
        Some(cur)
    }
    pub fn define(&mut self, d: &Define, f: u32, args: &[Vals]) -> Vals {
        let Some(first) = args.first() else {
            return self.run_define(d, f, Vec::new());
        };
        let mut out = Vals::new();
        for v in first.clone() {
            let mut a = vec![v.one()];
            a.extend(args[1..].iter().cloned());
            let r = self.run_define(d, f, a);
            out.extend(r);
        }
        dedup(out)
    }
    fn run_define(&mut self, d: &Define, f: u32, args: Vec<Vals>) -> Vals {
        let mut key = vec![Val::Int(self.scope as i64)];
        for a in &args {
            key.extend(a.iter().copied());
            key.push(Val::Stop);
        }
        let key = Key::Call(f, key);
        if let Some(row) = self.store.row(&key).cloned() {
            self.merge(&row.reads);
            for &(k, from, edge) in &row.wrote {
                self.store.link(k, from, edge);
            }
            self.wrote.extend(row.wrote);
            self.out.extend(row.out);
            return row.vals;
        }
        if let Some(b) = self.busy.get_mut(&key) {
            b.2 = true;
            self.cyclic = self.cyclic.min(b.0);
            return b.1.clone();
        }
        let (wrote, out) = (self.wrote.len(), self.out.len());
        let saved = std::mem::replace(&mut self.cyclic, usize::MAX);
        let depth = self.busy.len();
        self.busy.insert(key.clone(), (depth, Vals::new(), false));
        let env: Env = d.params.iter().copied().zip(args).collect();
        let (vals, reads) = stacker::maybe_grow(1 << 16, 1 << 22, || {
            loop {
                self.reads.push(Reads::default());
                let vals = match &d.body {
                    Body::Expr(e) => self.eval(e, &env),
                    Body::Cases(cases) => self.cases(cases, &env),
                };
                let reads = self.reads.pop().unwrap_or_default();
                let b = self.busy.get_mut(&key).expect("open call");
                if !b.2 || b.1 == vals {
                    break (vals, reads);
                }
                b.1 = vals;
                b.2 = false;
            }
        });
        self.busy.remove(&key);
        if self.cyclic >= depth {
            self.cyclic = usize::MAX;
            self.store.derived.insert(
                key,
                Row {
                    vals: vals.clone(),
                    reads: reads.clone(),
                    wrote: self.wrote[wrote..].to_vec(),
                    out: self.out[out..].to_vec(),
                    map: FxHashMap::default(),
                },
            );
        }
        self.cyclic = self.cyclic.min(saved);
        self.merge(&reads);
        vals
    }
    pub fn cases(&mut self, cases: &[Case], env: &Env) -> Vals {
        let root = self.program.root;
        let at = term::get(env, root).and_then(|v| v.first().copied());
        let mut env = env.clone();
        let mark = env.len();
        for c in cases {
            env.truncate(mark);
            if let (Some(ks), Some(Val::Node(l))) = (&c.kinds, at) {
                if !ks.contains(&self.node(l).kind()) {
                    continue;
                }
            }
            let ok = match at {
                Some(Val::Node(l)) => match self.up(l, c.depth) {
                    Some(anchor) => self.matches(&c.term, anchor, &mut env),
                    None => false,
                },
                _ => matches!(c.term, Elem::Any),
            };
            if !ok {
                continue;
            }
            let v = self.eval(&c.body, &env);
            if !v.is_empty() {
                return v.into_iter().filter(|x| *x != Val::Stop).collect();
            }
        }
        Vals::new()
    }
    pub fn text(&mut self, v: Val) -> String {
        match v {
            Val::Sym(s) => resolve(s).to_owned(),
            Val::Int(i) => i.to_string(),
            Val::Node(l) | Val::Type(l) => self.node(l).text().to_owned(),
            Val::Stop => String::new(),
        }
    }
    pub fn owner(&mut self, at: Loc) -> Loc {
        let block = Block::Tree(at.tree);
        self.read(block);
        let key = Key::Owner(at.tree);
        if self.store.row(&key).is_none() {
            let reads = Reads::from_iter([(block, self.store.version(block))]);
            let row = Row {
                reads,
                ..Row::default()
            };
            self.store.derived.insert(key.clone(), row);
        }
        let Store { files, derived, .. } = &mut *self.store;
        let tree = &files[at.tree as usize].tree;
        let known = &mut derived.get_mut(&key).expect("owner row").map;
        let mut path = Vec::new();
        let mut cur = at.node;
        let found = loop {
            if let Some(o) = known.get(&cur) {
                break o[0];
            }
            path.push(cur);
            let n = &tree.nodes[cur as usize];
            if self.program.scope_kinds.contains(&n.spec.kind) || n.parent == NONE {
                break Loc {
                    tree: at.tree,
                    node: cur,
                };
            }
            cur = n.parent;
        };
        for n in path {
            known.insert(n, vec![found]);
        }
        found
    }
    pub fn parent(&mut self, at: Loc) -> Option<Loc> {
        let n = self.node(at);
        let p = n.tree.nodes[at.node as usize].parent;
        (p != NONE).then_some(Loc {
            tree: at.tree,
            node: p,
        })
    }
}
