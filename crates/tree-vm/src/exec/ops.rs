use std::cell::Cell;

use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::Engine;
use crate::exec::store::{Kept, Local, Piece, SetIndex, Shared, TREE, Tails};
use crate::observe::Event;
use crate::plan::{At, Body, Cases, Op, Phase, ROUNDS};
use crate::program::expr::Expr;
use crate::program::host::{Arg, Entry, Kind};
use crate::program::out::WHOLE;
use crate::program::{Cache, Key, Match, Scratch};
use crate::sentinel::Meter;
use crate::tree::graph::Graph;
use crate::tree::symbols::{Symbols, TreeSet};
use crate::tree::value::{Distinct, Loc, Val, Vals};
use crate::tree::{EdgeKind, GroupIds, Node, Tree, Trees};

type Args = SmallVec<[Vals; 3]>;

/// One tree's borrowed view over the trees and its resources, made fresh for each op.
pub(crate) struct View<'t> {
    pub(crate) engine: &'t Engine,
    pub(crate) trees: Trees<'t>,
    pub(crate) ti: Id<Tree>,
    pub(crate) rules: usize,
    pub(crate) phase: &'t Phase,
    pub(crate) meter: &'t Meter,
    pub(crate) graph: Option<&'t Graph>,
    pub(crate) shared: Option<&'t Shared>,
    pub(crate) own: Option<Id<TreeSet>>,
    pub(crate) local: &'t mut Local,
}

#[derive(Clone, Copy)]
enum Combine {
    First,
    Every,
    Union,
}

impl<'t> View<'t> {
    pub(crate) fn symbols(&self) -> &'t Symbols {
        &self.engine.image.symbols
    }

    pub(crate) fn cursor(&self, at: Loc) -> Node<'t> {
        Node::new(self.trees, at.ti, at.node).metered(self.meter)
    }

    pub(crate) fn text_of(&self, val: Val) -> Option<u32> {
        match val {
            Val::Sym(sym) => Some(sym),
            Val::Node(loc) | Val::Type(loc) => {
                Some(self.trees.get(loc.ti).sym_of(loc.node, self.symbols())).filter(|&s| s != 0)
            }
            _ => None,
        }
    }

    pub(crate) fn group_ids(&self) -> GroupIds {
        let root = Loc {
            ti: self.ti,
            node: Id::new(0),
        };
        (self.local.groups)
            .get_or_init(|| GroupIds::new(self.ti, self.cursor(root).host_root()))
            .clone()
    }

    /// A module starts on the first read of its state since it was last dirtied.
    pub(crate) fn state<S: 'static>(&mut self, slot: u8) -> &mut S {
        self.local.used |= 1 << slot;
        self.settled(slot)
    }

    /// A settled read leaves the reader's memo independent of later writes to the state.
    pub(crate) fn settled<S: 'static>(&mut self, slot: u8) -> &mut S {
        let at = usize::from(slot);
        if self.local.states[at].is_none() {
            let hooks = &self.engine.hooks[at];
            self.local.states[at] = Some((hooks.state)());
            (hooks.start)(self, slot);
        }
        (self.local.states[at].as_mut())
            .and_then(|s| s.downcast_mut())
            .expect("each slot holds its module's state")
    }

    pub(crate) fn wrote_state(&mut self, slot: u8) {
        self.local.written += 1;
        self.local.used |= 1 << slot;
        self.local.epochs[usize::from(slot)] += 1;
    }

    pub(crate) fn shadow(&self, id: Id<Entry>) -> Id<Entry> {
        self.phase.shadow(self.rules, id)
    }

    pub(crate) fn call(&mut self, id: Id<Entry>, args: &[Vals]) -> Vals {
        let id = self.shadow(id);
        cached(self, id, args.iter().cloned().collect())
    }

    fn count(&mut self, id: Id<Entry>, f: fn(&mut crate::program::counters::Counts)) {
        crate::program::counters::count(&mut self.local.counts, id, f);
    }

    pub(crate) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        let kinds = &self.engine.image.pipeline.enclosing;
        let mut path = Vec::new();
        let mut c = self.cursor(at);
        let found = loop {
            if let Some(&(shape, known)) = self.local.scopes.get(&Loc::from(c))
                && shape == self.local.shape
            {
                break known;
            }
            path.push(Loc::from(c));
            match c.parent() {
                None => break None,
                Some(p) if kinds.contains(&p.kind()) || p.parent().is_none() => {
                    break Some(Loc::from(p));
                }
                Some(p) => c = p,
            }
        };
        for node in path {
            self.local.scopes.insert(node, (self.local.shape, found));
        }
        found
    }

    pub(crate) fn edge_targets(
        &mut self,
        kind: EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t> {
        self.local.out.reads.push((kind, from.ti, from.node));
        let (all, keyed): (&[Loc], &[(Loc, Loc)]) = match (self.graph, key) {
            (None, _) => (&[], &[]),
            (Some(g), None) => (g.targets(kind, from), &[]),
            (Some(g), Some(slot)) => (&[], g.by_attribute(usize::from(slot), kind, from)),
        };
        all.iter().copied().chain(keyed.iter().map(|&(_, to)| to))
    }

    pub(crate) fn piece(&self, ti: Id<Tree>, ix: u32) -> Option<(Id<Tree>, &Piece)> {
        let shared = self.shared?;
        let trees = self.trees;
        let top = Id::new(ti.get() - trees.get(ti).mount.map_or(0, |m| m.pos));
        let set = trees.set_of(top);
        let build = || build_piece(self, top, ix);
        let piece = match self.own == Some(set) {
            true => self.local.piece[ix as usize].get_or_init(build),
            false => {
                let at = top.get() - trees.range(set).start;
                shared.piece(set, at, ix, build)
            }
        };
        Some((top, piece))
    }

    pub(crate) fn set_index(&self, set: Id<TreeSet>, ix: u32) -> Option<(u32, &SetIndex)> {
        let shared = self.shared?;
        let start = self.trees.range(set).start;
        let build = || self.build_set_index(set, ix);
        let found = match self.own == Some(set) {
            true => self.local.sets[ix as usize].get_or_init(build),
            false => shared.set_index(set, ix, build),
        };
        Some((start, found))
    }

    fn build_set_index(&self, set: Id<TreeSet>, ix: u32) -> SetIndex {
        let trees = self.trees;
        let range = trees.range(set);
        let mut map = SetIndex::default();
        for ti in range.clone().map(Id::new) {
            if trees.get(ti).mount.is_some() {
                continue;
            }
            let Some((_, piece)) = self.piece(ti, ix) else {
                continue;
            };
            for (&(anchor, key), nodes) in piece {
                if anchor == (WHOLE, Id::new(WHOLE)) {
                    let at = |&(pos, node)| Loc {
                        ti: Id::new(ti.get() - range.start + pos),
                        node,
                    };
                    map.entry(key).or_default().extend(nodes.iter().map(at));
                }
            }
        }
        map
    }

    pub(crate) fn tails(&self, set: Id<TreeSet>, ix: u32) -> Option<&Tails> {
        let shared = self.shared?;
        let build = || {
            let syms = &self.symbols().syms;
            let mut keys: Vec<u32> = (self.set_index(set, ix).into_iter())
                .flat_map(|(_, m)| m.keys().copied())
                .collect();
            keys.sort_unstable();
            let mut map = Tails::default();
            for key in keys {
                let text = syms.name(key).to_string();
                for (at, _) in text.match_indices('/') {
                    let lead = syms.intern(&text[..at]);
                    map.entry(syms.intern(&text[at + 1..]))
                        .or_default()
                        .push(lead);
                }
            }
            map
        };
        Some(match self.own == Some(set) {
            true => self.local.tails[ix as usize].get_or_init(build),
            false => shared.tails(set, ix, build),
        })
    }
}

/// Indexing runs its keys in a throwaway view whose selects find nothing.
fn build_piece(view: &View<'_>, top: Id<Tree>, ix: u32) -> Piece {
    let engine = view.engine;
    let rules = engine.rules_of(view.trees, top);
    let mut local = Local::new(engine.hooks.len(), 0);
    let mut inner = View {
        engine,
        trees: view.trees,
        ti: top,
        rules,
        phase: view.phase,
        meter: view.meter,
        graph: None,
        shared: None,
        own: None,
        local: &mut local,
    };
    let plan = &engine.image.plan;
    let mine = plan.index_rules(ix);
    let slots = mine.iter().map(|i| i.at.slots.len()).max().unwrap_or(1);
    let mut w = Scratch::new(slots);
    let mut out = Piece::default();
    let root = inner.cursor(Loc {
        ti: top,
        node: Id::new(0),
    });
    for c in root.subtree() {
        for rule in mine
            .iter()
            .filter(|i| i.at.kinds.iter().any(|&k| k == 0 || k == c.kind()))
        {
            if !matches(&mut w, &inner, &rule.at, c, &[]) {
                continue;
            }
            let at = (c.ti().get() - top.get(), c.index());
            let owner =
                (inner.scope_above(Loc::from(c))).map_or(at, |l| (l.ti.get() - top.get(), l.node));
            let keys = eval(&mut inner, &rule.key, &w.vals);
            for key in keys.iter().filter_map(|&k| inner.text_of(k)) {
                out.entry((owner, key)).or_default().push(at);
                (out.entry(((WHOLE, Id::new(WHOLE)), key)).or_default()).push(at);
            }
        }
    }
    out
}

fn matches(
    w: &mut Scratch,
    view: &View<'_>,
    at: &Match,
    c: Node<'_>,
    bound: &[(u16, u16)],
) -> bool {
    if at.owner.is_some_and(|l| usize::from(l) != view.rules)
        || !at.capture(view.symbols(), c, &mut w.caps, bound)
    {
        return false;
    }
    let n = at.slots.len();
    if w.vals.len() < n {
        w.vals.resize(n, Vals::new());
    }
    w.vals[0] = SmallVec::from_elem(Val::Node(c.into()), 1);
    for slot in 1..n {
        let filter = at.slots.filter(slot as u16);
        w.vals[slot] = (w.caps[slot].iter().copied())
            .filter(|l| filter.admits(c.jump(l.ti, l.node).kind()))
            .map(Val::Node)
            .collect();
    }
    true
}

pub(crate) fn eval<'t>(view: &mut View<'t>, expr: &'t Expr, caps: &[Vals]) -> Vals {
    let mut w = view.local.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.vals.clear();
    w.vals.extend_from_slice(caps);
    let found = value(view, expr, &mut w.vals);
    view.local.scratch.push(w);
    found
}

fn value<'t>(view: &mut View<'t>, expr: &'t Expr, env: &mut [Vals]) -> Vals {
    match expr {
        Expr::Var(slot) => env[usize::from(*slot)].clone(),
        Expr::Lit(val) => SmallVec::from_elem(*val, 1),
        Expr::Empty => Vals::new(),
        Expr::Data(at) => view.engine.image.pipeline.data[view.rules][usize::from(*at)].clone(),
        Expr::Edges(kind, lacking) => {
            let mut out = Vals::new();
            for at in env[0].iter().filter_map(|v| v.loc()) {
                out.extend(view.edge_targets(*kind, *lacking, at).map(Val::Node));
            }
            out
        }
        Expr::Union(parts) => {
            let mut out = Vals::new();
            for part in parts.iter() {
                out.extend(value(view, part, env));
            }
            out
        }
        Expr::Or(a, b) => match value(view, a, env) {
            found if found.is_empty() => value(view, b, env),
            found => found,
        },
        Expr::First(list, slot, body) | Expr::Every(list, slot, body) => {
            let how = match expr {
                Expr::Every(..) => Combine::Every,
                _ => Combine::First,
            };
            let list = value(view, list, env);
            let slot = usize::from(*slot);
            let saved = std::mem::take(&mut env[slot]);
            let found = each(view, &list, how, |view, v| {
                env[slot] = SmallVec::from_elem(v, 1);
                value(view, body, env)
            });
            env[slot] = saved;
            found
        }
        Expr::Call { f, direct, args } => {
            let f = match direct {
                true => *f,
                false => view.shadow(*f),
            };
            let args: Args = args.iter().map(|a| value(view, a, env)).collect();
            spread(view, f, args)
        }
    }
}

fn each<'t>(
    view: &mut View<'t>,
    list: &Vals,
    how: Combine,
    mut body: impl FnMut(&mut View<'t>, Val) -> Vals,
) -> Vals {
    let mut acc: Option<Vals> = None;
    let mut union = Distinct::default();
    for &v in list {
        if view.meter.killed() {
            return Vals::new();
        }
        let found = body(view, v);
        match how {
            Combine::First if !found.is_empty() => return found,
            Combine::First => {}
            Combine::Every => {
                acc = Some(match acc.take() {
                    None => found,
                    Some(c) => c.into_iter().filter(|x| found.contains(x)).collect(),
                })
            }
            Combine::Union => union.extend(found),
        }
    }
    match how {
        Combine::First => Vals::new(),
        Combine::Every => acc.unwrap_or_default(),
        Combine::Union => union.into_vals(),
    }
}

fn spread(view: &mut View<'_>, callee: Id<Entry>, mut args: Args) -> Vals {
    let registry = &view.engine.image.pipeline.registry;
    let at = match registry.def_of(callee) {
        Some(_) => (args.first().is_some_and(|a| a.len() != 1)).then_some(0),
        None => (registry.function(callee).sig.iter().zip(&args))
            .position(|(arg, vals)| *arg == Arg::One && vals.len() != 1),
    };
    let Some(at) = at else {
        return cached(view, callee, args);
    };
    let list = std::mem::take(&mut args[at]);
    each(view, &list, Combine::Union, |view, v| {
        args[at] = SmallVec::from_elem(v, 1);
        cached(view, callee, args.clone())
    })
}

fn key(view: &View<'_>, id: Id<Entry>, args: &[Vals]) -> Key {
    let registry = &view.engine.image.pipeline.registry;
    let mut key = SmallVec::new();
    let native = registry.def_of(id).is_none().then(|| registry.function(id));
    for (at, arg) in args.iter().enumerate() {
        let counted = native.is_none_or(|f| matches!(f.arg(at), Arg::Set | Arg::Rest));
        if counted {
            key.push(Val::Sym(arg.len() as u32));
        }
        key.extend_from_slice(arg);
    }
    (id, key)
}

/// Runs a callee's memo ops: enter, probe, body, settle the cycle, store.
fn cached(view: &mut View<'_>, callee: Id<Entry>, args: Args) -> Vals {
    if !view.meter.tick() {
        return Vals::new();
    }
    let plan = &view.engine.image.plan;
    let owner = plan.callee[&callee];
    let ops = plan.node(owner).ops.clone();
    if ops.is_empty() {
        return invoke_counted(view, callee, &args);
    }
    let key = key(view, callee, &args);
    let (mut found, mut pc, mut rounds) = (Vals::new(), ops.start, 0);
    let (mut outer, mut written, mut read, mut used) = (Default::default(), 0, Vec::new(), 0);
    let mut killed = false;
    loop {
        pc = match plan.op(pc) {
            Op::MemoEnter { cycle } => match view.local.memos.open.get(&key) {
                Some(_) if !is_def(view, callee) && view.local.reinvoking.insert(key.clone()) => {
                    found = invoke(view, callee, &args);
                    view.local.reinvoking.remove(&key);
                    *cycle
                }
                Some(partial) => {
                    found = partial.clone();
                    view.local.cycle_reads.insert(key.clone());
                    *cycle
                }
                None => pc + 1,
            },
            Op::MemoGet { hit } => match fresh(view, &key) {
                Some((vals, deps, within)) => {
                    found = vals;
                    view.local.used |= deps;
                    view.local.cycle_reads.extend(within);
                    view.count(callee, |c| c.hits += 1);
                    *hit
                }
                None => pc + 1,
            },
            Op::Open => {
                view.count(callee, |c| c.misses += 1);
                view.count(callee, |c| c.calls += 1);
                view.local.memos.open.insert(key.clone(), Vals::new());
                outer = std::mem::take(&mut view.local.cycle_reads);
                written = view.local.written;
                used = std::mem::take(&mut view.local.used);
                pc + 1
            }
            Op::Body => {
                found = stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, || {
                    body(view, callee, owner, &args)
                });
                killed = view.meter.killed();
                pc + 1
            }
            Op::Settled { head } => {
                let heads = view.local.cycle_reads.remove(&key);
                let grew = !killed
                    && heads
                    && view.local.cycle_reads.is_empty()
                    && (view.local.memos.open.get(&key)).is_some_and(|partial| {
                        !(found.len() == partial.len() && found.iter().all(|v| partial.contains(v)))
                    });
                match grew {
                    false => pc + 1,
                    true if rounds == ROUNDS => pc + 1,
                    true => {
                        rounds += 1;
                        view.count(callee, |c| c.cycles += 1);
                        view.local.memos.open.insert(key.clone(), found.clone());
                        view.local.round += 1;
                        *head
                    }
                }
            }
            Op::Close => {
                view.local.memos.open.remove(&key);
                read = view.local.cycle_reads.iter().cloned().collect();
                view.local.cycle_reads.extend(std::mem::take(&mut outer));
                pc + 1
            }
            Op::Put => {
                let cache = match &plan.node(owner).body {
                    Body::Def(def) => def.cache,
                    _ => Cache::On,
                };
                if killed {
                    found = Vals::new();
                } else if written != view.local.written || cache == Cache::Off {
                    view.local.memos.entries.remove(&key);
                } else {
                    store(view, key.clone(), &found, std::mem::take(&mut read), cache);
                }
                view.local.used |= used;
                pc + 1
            }
            Op::Ret => return found,
            op => unreachable!("{op:?} is not a memo op"),
        };
    }
}

fn is_def(view: &View<'_>, id: Id<Entry>) -> bool {
    view.engine.image.pipeline.registry.def_of(id).is_some()
}

fn fresh(view: &View<'_>, key: &Key) -> Option<(Vals, u64, Vec<Key>)> {
    let kept = view.local.memos.entries.get(key)?;
    if view.local.stamp(kept.deps) != kept.stamp
        || (kept.within.as_ref()).is_some_and(|(r, _)| *r != view.local.round)
    {
        return None;
    }
    kept.hit.set(true);
    let within = kept.within.as_ref().map(|(_, read)| read.clone());
    Some((kept.vals.clone(), kept.deps, within.unwrap_or_default()))
}

fn store(view: &mut View<'_>, key: Key, found: &Vals, read: Vec<Key>, cache: Cache) {
    let provisional = !read.is_empty();
    let kept = Kept {
        vals: found.clone(),
        deps: view.local.used | 1 << TREE,
        stamp: view.local.stamp(view.local.used | 1 << TREE),
        within: provisional.then_some((view.local.round, read)),
        hit: Cell::new(false),
    };
    let memos = &mut view.local.memos;
    memos.entries.insert(key.clone(), kept);
    if let Cache::Lru(bound) = cache
        && !provisional
    {
        memos.bound(key, bound);
    }
}

fn body(view: &mut View<'_>, callee: Id<Entry>, owner: At, args: &[Vals]) -> Vals {
    match view.engine.image.plan.node(owner).body {
        Body::Def(_) => run_cases(view, owner, args),
        _ => invoke(view, callee, args),
    }
}

fn invoke_counted(view: &mut View<'_>, callee: Id<Entry>, args: &[Vals]) -> Vals {
    view.count(callee, |c| c.calls += 1);
    invoke(view, callee, args)
}

fn invoke(view: &mut View<'_>, id: Id<Entry>, args: &[Vals]) -> Vals {
    let f = view.engine.image.pipeline.registry.function(id);
    debug_assert!(matches!(
        f.kind,
        Kind::Pure | Kind::Flow | Kind::Inline | Kind::Effect
    ));
    (view.engine.hooks[usize::from(f.slot)].invoke)(view, f.slot, f.index, args)
}

/// The first-match op chain of a scan or a def: SWITCH, then SKIP_IF_FIRED, MATCH, GUARD, FIRE per case.
pub(crate) fn run_cases<'t>(view: &mut View<'t>, owner: At, args: &[Vals]) -> Vals {
    let plan = &view.engine.image.plan;
    let cases: &Cases = match &plan.node(owner).body {
        Body::Scan(scan) => &scan.cases,
        Body::Def(def) => &def.cases,
        body => unreachable!("{body:?} runs no cases"),
    };
    let node = args.first().and_then(|a| a.first()).and_then(|v| v.loc());
    let kind = node.map(|h| view.cursor(h).kind());
    let mut w = view.local.scratch.pop().unwrap_or_else(|| Scratch::new(0));
    w.reset(cases.slots.max(args.len()));
    let bound = bound_kinds(view, cases, args);
    let mut fired: SmallVec<[u16; 4]> = SmallVec::new();
    let mut out = Vals::new();
    let mut pc = plan.program(owner);
    loop {
        pc = match plan.op(pc) {
            Op::Switch { table, any } => kind.and_then(|k| table.get(&k)).copied().unwrap_or(*any),
            Op::SkipIfFired { group, to } => {
                if !view.meter.tick() {
                    break;
                }
                match fired.contains(group) {
                    true => *to,
                    false => pc + 1,
                }
            }
            Op::Match { at, miss } => {
                let matched = match (at, node) {
                    (Some(m), Some(h)) => {
                        matches(&mut w, view, m, view.cursor(h), &bound)
                            && m.edge.is_none_or(|(kind, lacking)| {
                                let roots: Vec<Loc> =
                                    w.vals[0].iter().filter_map(|v| v.loc()).collect();
                                (roots.into_iter()).any(|root| {
                                    view.edge_targets(kind, lacking, root).next().is_some()
                                })
                            })
                    }
                    (Some(_), None) => false,
                    (None, _) => {
                        if let Some(first) = args.first() {
                            w.vals[0] = first.clone();
                        }
                        true
                    }
                };
                if matched && args.len() > 1 {
                    w.vals[1..args.len()].clone_from_slice(&args[1..]);
                }
                match matched {
                    true => pc + 1,
                    false => *miss,
                }
            }
            Op::Guard { guard, miss } => match Val::truthy(&value(view, guard, &mut w.vals)) {
                true => pc + 1,
                false => *miss,
            },
            Op::Fire {
                value: then,
                rule,
                group,
                stops,
                end,
            } => {
                let found = value(view, then, &mut w.vals);
                if *rule {
                    view.local.fires += 1;
                }
                if let Some(h) = node {
                    let tree = &view.trees.get(h.ti).label;
                    view.engine.on(Event::Fired {
                        at: pc,
                        tree,
                        node: h.node,
                    });
                }
                out = match out.is_empty() {
                    true => found,
                    false => {
                        let mut union = Distinct::of(out);
                        union.extend(found);
                        union.into_vals()
                    }
                };
                fired.push(*group);
                match *stops || fired.len() >= cases.width {
                    true => *end,
                    false => pc + 1,
                }
            }
            Op::End => break,
            op => unreachable!("{op:?} is not a case op"),
        };
    }
    view.local.scratch.push(w);
    out
}

fn bound_kinds(view: &View<'_>, cases: &Cases, args: &[Vals]) -> SmallVec<[(u16, u16); 2]> {
    let symbols = view.symbols();
    (args
        .iter()
        .filter(|_| cases.binds_kinds)
        .enumerate()
        .skip(1))
    .flat_map(|(slot, vals)| {
        vals.iter().filter_map(move |&v| match v {
            Val::Kind(kind) => Some((slot as u16, kind)),
            Val::Sym(sym) => match symbols.kinds.get(symbols.syms.name(sym)) {
                0 => None,
                kind => Some((slot as u16, kind)),
            },
            _ => None,
        })
    })
    .collect()
}
