use rustc_hash::FxHashMap;

use std::borrow::Cow;
use std::time::Instant;

use crate::base::{Loc, Val, Vals, dedup, intern, live, resolve};
use crate::run::{Event, Outcome};
use crate::store::{Block, Deps, Edge, Extra, Key, Store};
use crate::term::{self, Call, Elem, Env, Expr};
use crate::tree::{Node, Tree};

pub fn sym(cx: &mut Cx<'_>, c: &Call, i: usize, env: &Env) -> &'static str {
    let v = cx.arg(c, i, env);
    resolve(v.first().map_or(intern(""), |x| intern(&cx.text(*x))))
}

pub type Native = fn(&mut Cx<'_>, &Call, &Env) -> Vals;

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
    pub params: Vec<u32>,
    pub body: Body,
}

pub trait Module {
    fn functions() -> Vec<(&'static str, Native)>;
    fn cached() -> Vec<&'static str> {
        Vec::new()
    }
}

pub enum Function {
    Native(Native, bool),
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

pub struct Frame {
    key: Option<Key>,
    pub name: u32,
    pub anchor: Loc,
    pub scope: usize,
    pub deps: Deps,
    guess: Vals,
    again: bool,
    cyclic: usize,
}

#[derive(Default)]
pub struct Stack {
    pub frames: Vec<Frame>,
    active: FxHashMap<Key, usize>,
}

impl Stack {
    pub fn top(&self) -> &Frame {
        self.frames.last().expect("frame")
    }
    pub fn top_mut(&mut self) -> &mut Frame {
        self.frames.last_mut().expect("frame")
    }
}

#[derive(Default)]
pub struct Effects {
    pub list: Vec<Effect>,
    pub holders: Vec<u32>,
}

#[derive(Clone, Copy)]
pub struct Run<'a> {
    pub program: &'a Program,
    pub observer: Option<&'a dyn crate::Observer>,
    pub phase: &'a str,
}

#[derive(Clone)]
pub enum Effect {
    Edge(u16, Loc, Edge),
    Out(Box<str>),
    Mount(Loc, String, String),
    Stage(Loc, u32),
}

#[derive(Default)]
pub struct Budget {
    pub steps: u64,
    pub deadline: Option<Instant>,
    pub cut: bool,
    checked: u64,
    nested_ns: u64,
}

impl Budget {
    pub fn timer(&mut self, on: bool) -> Option<(Instant, u64)> {
        on.then(|| (Instant::now(), std::mem::take(&mut self.nested_ns)))
    }
    pub fn spent(&mut self, timer: Option<(Instant, u64)>) -> u64 {
        let Some((t, outer)) = timer else {
            return 0;
        };
        let total = t.elapsed().as_nanos() as u64;
        let nested = std::mem::replace(&mut self.nested_ns, outer + total);
        total.saturating_sub(nested)
    }
}

pub struct Cx<'a> {
    pub run: Run<'a>,
    pub store: &'a mut Store,
    pub stack: Stack,
    pub effects: Effects,
    pub budget: Budget,
}

impl<'a> Cx<'a> {
    pub fn new(run: Run<'a>, store: &'a mut Store, scope: usize) -> Self {
        let frame = Frame {
            key: None,
            name: 0,
            anchor: Loc::default(),
            scope,
            deps: Deps::default(),
            guess: Vals::new(),
            again: false,
            cyclic: usize::MAX,
        };
        let stack = Stack {
            frames: vec![frame],
            active: FxHashMap::default(),
        };
        Cx {
            run,
            store,
            stack,
            effects: Effects::default(),
            budget: Budget::default(),
        }
    }
}

impl Cx<'_> {
    fn read(&mut self, b: Block) {
        let v = self.store.version(b);
        if let Some(top) = self.stack.frames.last_mut() {
            top.deps.reads.entry(b).or_insert(v);
        }
    }
    pub fn node(&mut self, at: Loc) -> Node<'_> {
        self.budget.steps += 1;
        self.read(Block::Tree(at.tree));
        self.store.node(at)
    }
    pub fn edges(&mut self, kind: u16, at: Loc, slot: usize) -> impl Iterator<Item = &Edge> {
        self.read(Block::Edge(at.tree, kind, slot as u32));
        self.store.edges(kind, at, slot)
    }
    pub fn set(&mut self, s: u32) -> Vec<Loc> {
        self.read(Block::Set(s));
        let sees = &self.run.program.scopes[self.stack.top().scope].sees;
        (self.store.files.iter().enumerate())
            .filter(|(_, f)| f.set == s && sees.contains(&f.scope))
            .map(|(i, f)| Loc::new(i, f.tree.root))
            .collect()
    }
    pub fn edit(&mut self, f: u32, attached: bool) -> &mut Tree {
        match attached {
            true => self.store.tree_mut(f),
            false => &mut self.store.files[f as usize].tree,
        }
    }
    pub fn state<T: Default + Send + Sync + 'static>(&mut self) -> &mut T {
        self.store.state()
    }
    pub fn write(&mut self, e: Effect) {
        self.effects.list.push(e);
    }
    fn memoized(&mut self, key: Key, name: &str, mut body: impl FnMut(&mut Self) -> Vals) -> Vals {
        let (timer, size) = (self.budget.timer(self.run.observer.is_some()), key.1.len());
        let (got, sizes, outcome, id) = if let Some(&i) = self.stack.active.get(&key) {
            self.stack.frames[i].again = true;
            let top = self.stack.top_mut();
            top.cyclic = top.cyclic.min(i);
            let guess = &self.stack.frames[i].guess;
            let sizes = [size, 0, guess.len(), 0, 0];
            (guess.clone(), sizes, Outcome::Cycle, u32::MAX)
        } else if let Some(id) = self.store.get(&key) {
            let row = self.store.cache.rows[id as usize].as_deref().expect("row");
            self.effects
                .list
                .extend(row.extra.iter().flat_map(|x| x.effects.iter().cloned()));
            let sizes = [size, row.reads.len(), row.vals.len(), 0, 0];
            (Vals::from_slice(&row.vals), sizes, Outcome::Hit, id)
        } else {
            let (mark, steps, depth) = (
                self.effects.list.len(),
                self.budget.steps,
                self.stack.frames.len(),
            );
            self.stack.active.insert(key.clone(), depth);
            let top = self.stack.top();
            let frame = Frame {
                key: Some(key),
                name: self.run.observer.map_or(0, |_| intern(name)),
                anchor: top.anchor,
                scope: top.scope,
                deps: Deps::default(),
                guess: Vals::new(),
                again: false,
                cyclic: usize::MAX,
            };
            self.stack.frames.push(frame);
            let mut iterations = 0;
            let vals = stacker::maybe_grow(1 << 16, 1 << 22, || {
                loop {
                    iterations += 1;
                    let got = body(self);
                    let f = &mut self.stack.frames[depth];
                    if !f.again || f.guess == got || self.budget.cut {
                        break got;
                    }
                    (f.guess, f.again, f.deps) = (got, false, Deps::default());
                }
            });
            let mut f = self.stack.frames.pop().expect("frame");
            let key = f.key.take().expect("key");
            self.stack.active.remove(&key);
            if let Some(top) = self.stack.frames.last_mut() {
                top.cyclic = top.cyclic.min(f.cyclic);
            }
            let sizes = [size, f.deps.reads.len(), vals.len(), iterations, 0];
            let current = (f.deps.reads.iter()).all(|(b, v)| self.store.version(*b) == *v);
            if f.cyclic < depth || self.budget.cut || !current {
                if let Some(top) = self.stack.frames.last_mut() {
                    for (b, v) in f.deps.reads {
                        top.deps.reads.entry(b).or_insert(v);
                    }
                    top.deps.rows.extend(f.deps.rows);
                }
                (vals, sizes, Outcome::Miss, u32::MAX)
            } else {
                let sets: Vec<u32> = (f.deps.reads.keys())
                    .filter_map(|b| {
                        if let Block::Set(s) = b {
                            Some(*s)
                        } else {
                            None
                        }
                    })
                    .collect();
                let files = &self.store.files;
                (f.deps.reads).retain(
                    |b, _| !matches!(b, Block::Tree(t) if sets.contains(&files[*t as usize].set)),
                );
                let done: Box<[Effect]> = (self.effects.list[mark..].iter())
                    .filter(|e| matches!(e, Effect::Edge(..) | Effect::Out(_)))
                    .cloned()
                    .collect();
                let extra = (!done.is_empty()).then(|| Box::new(Extra { effects: done }));
                let cost = self.budget.steps - steps + 1;
                let id = (self.store.cache).insert(key, vals.clone(), &mut f.deps, extra, cost);
                (vals, sizes, Outcome::Miss, id)
            }
        };
        if id != u32::MAX
            && let Some(top) = self.stack.frames.last_mut()
        {
            top.deps.rows.insert(id);
        }
        if let Some(o) = self.run.observer {
            let total = timer.map_or(0, |t| t.0.elapsed().as_nanos() as u64);
            let ns = [self.budget.spent(timer), total];
            let file = &self.store.files[self.stack.top().anchor.tree as usize]
                .tree
                .name;
            let row = self
                .store
                .cache
                .rows
                .get(id as usize)
                .and_then(|r| r.as_deref());
            o.on(Event::Evaluated {
                phase: self.run.phase,
                file,
                name,
                caller: resolve(self.stack.top().name),
                sizes,
                ns,
                outcome,
                id,
                kids: row.map_or(&[][..], |r| &r.rows),
            });
        }
        got
    }
    pub fn invoke(&mut self, f: u32, c: &Call, env: &Env, v: Val) -> Vals {
        let Function::Native(n, _) = self.run.program.functions[f as usize] else {
            return Vals::new();
        };
        let root = self.run.program.root;
        let mut key = vec![
            Val::Int(c as *const Call as i64),
            v,
            Val::Int(self.stack.top().scope as i64),
        ];
        for (name, vals) in env.iter().filter(|x| x.0 != root && c.free.contains(&x.0)) {
            key.push(Val::Sym(*name));
            key.extend(vals.iter().copied());
            key.push(Val::Stop);
        }
        let mut call = c.clone();
        call.args[0] = Expr::Lit(v.one());
        self.memoized(Key(f, key.into()), resolve(c.f), |cx| n(cx, &call, env))
    }
    pub fn arg(&mut self, c: &Call, i: usize, env: &Env) -> Vals {
        c.args.get(i).map_or_else(Vals::new, |e| self.eval(e, env))
    }
    pub fn apply(&mut self, e: Option<&Expr>, env: &Env, x: Vals) -> Vals {
        match e {
            Some(Expr::Lambda(p, body)) => {
                let mut env = env.clone();
                env.push((*p, x));
                self.eval(body, &env)
            }
            Some(other) => self.eval(other, env),
            None => Vals::new(),
        }
    }
    pub fn eval(&mut self, e: &Expr, env: &Env) -> Vals {
        let b = &mut self.budget;
        b.steps += 1;
        if b.steps >= b.checked {
            b.checked = b.steps + 256;
            b.cut |= b.deadline.is_some_and(|d| d <= Instant::now());
        }
        if b.cut {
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
            Expr::Term(t) => {
                let at = self.stack.top().anchor;
                let mut out = Vec::new();
                term::build(self, at, t, env, &mut out);
                out.into_iter()
                    .map(|n| Val::Node(Loc::new(at.tree as usize, n)))
                    .collect()
            }
            Expr::Call(c) => {
                let program = self.run.program;
                let Some(&f) = program.scopes[self.stack.top().scope].names.get(&c.f) else {
                    return Vals::new();
                };
                let d = match &program.functions[f as usize] {
                    Function::Native(n, false) => return n(self, c, env),
                    Function::Native(_, true) => {
                        let each = live(&self.arg(c, 0, env));
                        let out = each.into_iter().flat_map(|v| self.invoke(f, c, env, v));
                        return dedup(out.collect());
                    }
                    Function::Define(d) => d,
                };
                let mut args: smallvec::SmallVec<[Vals; 4]> =
                    (0..c.args.len()).map(|i| self.arg(c, i, env)).collect();
                let each: Vals = args.first().cloned().unwrap_or_else(|| Val::Stop.one());
                let mut out = Vals::new();
                for v in each {
                    if let Some(a) = args.first_mut() {
                        *a = v.one();
                    }
                    let mut key = vec![Val::Int(self.stack.top().scope as i64)];
                    for a in &args {
                        key.extend(a.iter().copied());
                        key.push(Val::Stop);
                    }
                    let mut env: Env = d.params.iter().copied().zip(args.iter().cloned()).collect();
                    let body = |cx: &mut Self| match &d.body {
                        Body::Expr(e) => cx.eval(e, &env),
                        Body::Cases(cases) => cx.cases(cases.iter().enumerate(), &mut env, None),
                    };
                    out.extend(self.memoized(Key(f, key.into()), &d.name, body));
                }
                if args.is_empty() { out } else { dedup(out) }
            }
        }
    }
    pub fn cases<'c>(
        &mut self,
        cases: impl IntoIterator<Item = (usize, &'c Case)>,
        env: &mut Env,
        mut n: Option<&mut [[u64; 5]]>,
    ) -> Vals {
        let at = env.first().and_then(|v| v.1.first().copied());
        let mark = env.len();
        for (i, c) in cases {
            env.truncate(mark);
            let timer = n
                .as_ref()
                .and_then(|_| self.budget.timer(self.run.observer.is_some()));
            let ok = match at.and_then(Val::loc) {
                Some(l) => (self.node(l).up(c.depth).map(|n| n.loc()))
                    .is_some_and(|a| term::matches(self, &c.term, a, env)),
                _ => matches!(c.term, Elem::Any),
            };
            let matched = self.budget.spent(timer);
            let timer = n
                .as_ref()
                .filter(|_| ok)
                .and_then(|_| self.budget.timer(self.run.observer.is_some()));
            let v = if ok {
                self.eval(&c.body, env)
            } else {
                Vals::new()
            };
            let built = self.budget.spent(timer);
            if let Some(s) = n.as_deref_mut() {
                let d = [1, ok as u64, !v.is_empty() as u64, matched, built];
                s[i].iter_mut().zip(d).for_each(|(a, b)| *a += b);
            }
            if !v.is_empty() {
                env.truncate(mark);
                return live(&v);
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
}
