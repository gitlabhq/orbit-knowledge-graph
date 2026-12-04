pub(crate) mod cx;
mod macros;
mod memo;

use std::any::Any;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, OnceLock};

use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::Engine;
use crate::exec::res::{Entries, Got, Index, Keyed, Of, WHOLE};
use crate::observe::Event;
use crate::plan::{Case, Cases, Program, Res};
use crate::program::counters::Counts;
use crate::program::expr::Expr;
use crate::program::host::{Arg, Entry};
use crate::program::out::Row;
use crate::program::{Match, Scratch, TreeSets};
use crate::sentinel::Meter;
use crate::tree::edit::Edit;
use crate::tree::graph::{End, Graph};
use crate::tree::symbols::{Symbols, TreeSet};
use crate::tree::value::{Distinct, Loc, Val, Vals};
use crate::tree::{Edge, EdgeKind, GroupIds, Node, NodeSpec, Trees, split, tree_id};
pub(crate) use memo::{Cycle, Memo};

type Args = SmallVec<[Vals; 3]>;
/// A memo entry's read of its tree; module states read as their slot.
pub(crate) const TREE: u8 = u8::MAX;

/// What a partition's call reads and does not own: the engine, the program, the meter, the store's
/// trees with the slot it holds, and the shared derived resources.
#[derive(Clone, Copy)]
pub(crate) struct View<'t> {
    pub(crate) engine: &'t Engine,
    pub(crate) program: &'t Program,
    pub(crate) meter: &'t Meter,
    pub(crate) trees: Trees<'t>,
    pub(crate) graph: Option<&'t Graph>,
    /// None while an index builds, so its keys select nothing.
    pub(crate) index: Option<(&'t Index, &'t dyn Fn(Of) -> u64)>,
    /// The slot this call writes, and its set.
    pub(crate) own: Option<(u32, Id<TreeSet>)>,
}

/// One partition call's scratch: memo cycles, the reads and writes of the open call, and the writes
/// staged until the call's resources set them.
#[derive(Default)]
pub(crate) struct Frame {
    pub(crate) cycle: Cycle,
    pub(crate) used: SmallVec<[(u8, u64); 4]>,
    pub(crate) written: u64,
    scratch: Vec<Scratch>,
    pub(crate) firing: Option<Arc<Case>>,
    pub(crate) out: Staged,
}

impl Frame {
    /// Records reads of the call that is open, at the versions it read.
    pub(crate) fn uses(&mut self, deps: &[(u8, u64)]) {
        for &dep in deps {
            if !self.used.iter().any(|u| u.0 == dep.0) {
                self.used.push(dep);
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Staged {
    pub(crate) edits: Vec<(Arc<Case>, Edit)>,
    pub(crate) edges: Vec<Edge>,
    pub(crate) rows: Vec<Row>,
    pub(crate) reads: FxHashSet<End>,
    pub(crate) counts: Vec<Counts>,
}

/// A partition's instances of the per-tree resources during one call; memo and module states are
/// the current tree's. Each is read at the epoch it was built at: every write to the held slot moves
/// `tag`, a structural one moves `shape` too.
#[derive(Default)]
pub(crate) struct Instances {
    pub(crate) tag: u64,
    pub(crate) shape: u64,
    clock: u64,
    pub(crate) memo: Memo,
    pub(crate) state: Keyed<u8, (u64, Box<dyn Any>)>,
    pub(crate) scopes: Scopes,
    pub(crate) groups: RefCell<Keyed<u32, GroupIds>>,
    pub(crate) order: Keyed<u32, Rc<[Id<NodeSpec>]>>,
    pub(crate) index: Keyed<u32, Got<Entries>>,
}

impl Instances {
    pub(crate) fn wrote(&mut self, shape: bool) {
        self.tag += 1;
        self.shape += u64::from(shape);
    }

    /// A fresh version for a module state, so memo entries that read the old one go stale.
    pub(crate) fn version(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn read(&self, dep: u8) -> Option<u64> {
        match dep {
            TREE => Some(self.tag),
            m => self.state.get(&m, self.shape).map(|(v, _)| *v),
        }
    }
}

/// Per node, the scope that encloses it.
#[derive(Default)]
pub(crate) struct Scopes(Keyed<Loc, Option<Loc>>);

impl Scopes {
    pub(crate) fn above(&mut self, mut c: Node<'_>, kinds: &[u16], shape: u64) -> Option<Loc> {
        let mut path = Vec::new();
        let found = loop {
            if let Some(&known) = self.0.get(&Loc::from(c), shape) {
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
            self.0.set(node, shape, found);
        }
        found
    }
}

/// The one VM context: a partition's view, the tree it runs on with the rules it runs, its
/// instances and its call scratch.
pub(crate) struct Vm<'t> {
    pub(crate) view: &'t View<'t>,
    pub(crate) ti: Id<crate::tree::Tree>,
    pub(crate) rules: usize,
    pub(crate) inst: &'t mut Instances,
    pub(crate) frame: &'t mut Frame,
}

impl<'t> Vm<'t> {
    pub(crate) fn symbols(&self) -> &'t Symbols {
        &self.view.engine.image.symbols
    }

    pub(crate) fn cursor(&self, at: Loc) -> Node<'t> {
        Node::new(self.view.trees, at.ti, at.node).metered(self.view.meter)
    }

    pub(crate) fn text(&self, val: Val) -> Option<u32> {
        match val {
            Val::Sym(sym) => Some(sym),
            Val::Node(loc) | Val::Type(loc) => {
                let tree = self.view.trees.get(loc.ti);
                Some(tree.sym_of(loc.node, self.symbols())).filter(|&s| s != 0)
            }
            _ => None,
        }
    }

    pub(crate) fn call(&mut self, id: Id<Entry>, args: &[Vals]) -> Vals {
        let id = self.view.program.shadow(self.rules, id);
        self.cached(id, args.iter().cloned().collect())
    }

    pub(crate) fn count(&mut self, id: Id<Entry>, f: fn(&mut Counts)) {
        crate::program::counters::count(&mut self.frame.out.counts, id, f);
    }

    pub(crate) fn follow(
        &mut self,
        kind: EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t> {
        self.frame.out.reads.insert((kind, from.ti, from.node));
        let (all, keyed): (&[Loc], &[(Loc, Loc)]) = match (self.view.graph, key) {
            (None, _) => (&[], &[]),
            (Some(g), None) => (g.targets(kind, from), &[]),
            (Some(g), Some(slot)) => (&[], g.by_attribute(usize::from(slot), kind, from)),
        };
        all.iter().copied().chain(keyed.iter().map(|&(_, to)| to))
    }

    /// Whether a lookup from the running tree reaches `at`: within its own input, anywhere its
    /// route sees, and elsewhere only an input's root.
    pub(crate) fn sees(&self, at: Loc) -> bool {
        let (trees, s) = (self.view.trees, split(at.ti).0);
        let grammar = |ti| trees.get(ti).grammar.as_str();
        s == split(self.ti).0
            || (at.ti == tree_id(s, 0) && at.node == Id::new(0))
            || self
                .view
                .engine
                .routing
                .sees(grammar(self.ti), grammar(at.ti))
    }

    pub(crate) fn by_value(
        &mut self,
        slot: usize,
        kind: EdgeKind,
        from: Loc,
        value: u32,
    ) -> &'t [Loc] {
        self.frame.out.reads.insert((kind, from.ti, from.node));
        self.view
            .graph
            .map_or(&[], |g| g.by_value(slot, kind, from, value))
    }

    pub(crate) fn edges_from(&mut self, kind: EdgeKind, from: Loc) -> Vec<Edge> {
        self.frame.out.reads.insert((kind, from.ti, from.node));
        self.view
            .graph
            .map_or_else(Vec::new, |g| g.edges_from(kind, from).copied().collect())
    }

    /// An index's entries over a slot or a set this view sees. The held slot's own entries, and its
    /// set's, which no other slot of the set is visible beside, live with the call.
    /// The whole set a declared set name resolves to under the running rules.
    pub(crate) fn bound(&self, set: u32) -> u32 {
        self.view.engine.bind(self.rules, Id::new(set)).get()
    }

    pub(crate) fn entries(&mut self, of: Of, ix: u32) -> Option<Got<Entries>> {
        let (index, epoch) = self.view.index?;
        if let Some((s, set)) = self.view.own
            && (of == Of::Slot(s) || of == Of::Set(set.get()))
        {
            let tag = self.inst.tag;
            if self.inst.index.get(&ix, tag).is_none() {
                let built = Got::from(OnceLock::from(self.build(Of::Slot(s), ix)));
                self.inst.index.set(ix, tag, built);
            }
            return self.inst.index.get(&ix, tag).cloned();
        }
        let (set, id) = match of {
            Of::Set(set) => (Id::new(set), set),
            Of::Slot(s) => (self.view.trees.slot(s).set, s),
        };
        let seen = of == Of::Slot(split(self.ti).0) || self.view.trees.reads(set);
        let engine = self.view.engine;
        let res = Res::Trees {
            sets: TreeSets::only(set),
            shape: false,
        };
        let on = |e: Event<'_>| engine.on(e);
        seen.then(|| index.get((of, ix), epoch(of), (res, id), &on, || self.build(of, ix)))
    }

    fn build(&self, of: Of, ix: u32) -> Entries {
        let engine = self.view.engine;
        let view = View {
            index: None,
            graph: None,
            own: None,
            ..*self.view
        };
        let (mut inst, mut frame) = (Instances::default(), Frame::default());
        let slots = match of {
            Of::Slot(s) => vec![s],
            Of::Set(set) => self.view.trees.members(Id::new(set)),
        };
        let rules = &engine.image.plan.indexes[ix as usize];
        let slots_of = |i: &crate::plan::IndexRule| i.pattern.slots.len();
        let mut w = Scratch::new(rules.iter().map(slots_of).max().unwrap_or(1));
        let enclosing = &engine.image.runtime.enclosing;
        let mut out = Entries::default();
        for s in slots {
            let top = tree_id(s, 0);
            let mut vm = Vm {
                view: &view,
                ti: top,
                rules: engine.rules_of(view.trees.get(top)),
                inst: &mut inst,
                frame: &mut frame,
            };
            for c in vm
                .cursor(Loc {
                    ti: top,
                    node: Id::new(0),
                })
                .subtree()
            {
                let fits = |m: &Match| m.kinds.iter().any(|&k| k == 0 || k == c.kind());
                for rule in rules.iter().filter(|i| fits(&i.pattern)) {
                    if !vm.matches(&mut w, &rule.pattern, c, &[]) {
                        continue;
                    }
                    let at = Loc::from(c);
                    let owner = match of {
                        Of::Slot(_) => Some(vm.inst.scopes.above(c, enclosing, 0).unwrap_or(at)),
                        Of::Set(_) => None,
                    };
                    let vals = w.vals.clone();
                    for key in (vm.eval(&rule.key, &vals).iter()).filter_map(|&k| vm.text(k)) {
                        if let Some(owner) = owner {
                            out.entry((owner, key)).or_default().push(at);
                        }
                        out.entry((WHOLE, key)).or_default().push(at);
                    }
                }
            }
        }
        out
    }

    /// Runs a case table at a node: per case in rule order, match, guard, fire; a group fires once,
    /// a stopping case ends the node. Results union.
    pub(crate) fn run_cases(&mut self, cases: &'t Cases, args: &[Vals]) -> Vals {
        let node = args.first().and_then(|a| a.first()).and_then(|v| v.loc());
        let table = match node {
            Some(h) => cases.at(self.cursor(h), self.symbols()),
            None => cases.of(None, false),
        };
        let slots = table.iter().map(|c| c.slots).max().unwrap_or(0);
        let mut w = self.frame.scratch.pop().unwrap_or_else(|| Scratch::new(0));
        w.reset(slots.max(args.len()));
        let bound = self.bound_kinds(args);
        let mut fired: SmallVec<[u16; 4]> = SmallVec::new();
        let mut out = Vals::new();
        for case in table {
            if !self.view.meter.tick() {
                break;
            }
            if fired.contains(&case.group)
                || (case.pattern.as_ref().and_then(|m| m.owner))
                    .is_some_and(|l| usize::from(l) != self.rules)
            {
                continue;
            }
            #[cfg(feature = "profile")]
            let src = case.pattern.as_deref().map_or("", |m| &m.src);
            #[cfg(feature = "profile")]
            self.view
                .engine
                .on(crate::observe::Event::Rule { src, fired: None });
            let fires = self.matched(&mut w, case.pattern.as_deref(), node, args, &bound)
                && (case.guard.as_ref()).is_none_or(|g| Val::truthy(&self.value(g, &mut w.vals)));
            if !fires {
                #[cfg(feature = "profile")]
                self.view.engine.on(crate::observe::Event::Rule {
                    src,
                    fired: Some(false),
                });
                continue;
            }
            let outer = self.frame.firing.replace(case.clone());
            let found = self.value(&case.body, &mut w.vals);
            self.frame.firing = outer;
            #[cfg(feature = "profile")]
            self.view.engine.on(crate::observe::Event::Rule {
                src,
                fired: Some(true),
            });
            out = match out.is_empty() {
                true => found,
                false => {
                    let mut union = Distinct::of(out);
                    union.extend(found);
                    union.into_vals()
                }
            };
            fired.push(case.group);
            if case.stop {
                break;
            }
        }
        self.frame.scratch.push(w);
        out
    }

    fn matched(
        &mut self,
        w: &mut Scratch,
        at: Option<&Match>,
        node: Option<Loc>,
        args: &[Vals],
        bound: &[(u16, u16)],
    ) -> bool {
        let hit = match (at, node) {
            (Some(m), Some(h)) => {
                self.matches(w, m, self.cursor(h), bound)
                    && m.edge.is_none_or(|(kind, lacking)| {
                        let roots: Vec<Loc> = w.vals[0].iter().filter_map(|v| v.loc()).collect();
                        (roots.into_iter())
                            .any(|root| self.follow(kind, lacking, root).next().is_some())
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
        if hit && args.len() > 1 {
            w.vals[1..args.len()].clone_from_slice(&args[1..]);
        }
        hit
    }

    pub(crate) fn matches(
        &self,
        w: &mut Scratch,
        at: &Match,
        c: Node<'_>,
        bound: &[(u16, u16)],
    ) -> bool {
        let data = &self.view.engine.image.runtime.sets[self.rules];
        if at.owner.is_some_and(|l| usize::from(l) != self.rules)
            || !at.capture(self.symbols(), data, c, &mut w.caps, bound)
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
                .filter(|l| filter.admits(c.jump(l.ti, l.node).kind(), data))
                .map(Val::Node)
                .collect();
        }
        true
    }

    /// Kinds passed as arguments bind the patterns that name those parameters.
    fn bound_kinds(&self, args: &[Vals]) -> SmallVec<[(u16, u16); 2]> {
        let symbols = self.symbols();
        let kind = |slot: usize, v: Val| match v {
            Val::Kind(kind) => Some((slot as u16, kind)),
            Val::Sym(sym) => Some((slot as u16, symbols.kinds.get(symbols.syms.name(sym))))
                .filter(|(_, k)| *k != 0),
            _ => None,
        };
        (args.iter().enumerate().skip(1))
            .flat_map(|(slot, vals)| vals.iter().filter_map(move |&v| kind(slot, v)))
            .collect()
    }

    pub(crate) fn eval(&mut self, expr: &Expr, caps: &[Vals]) -> Vals {
        let mut w = self.frame.scratch.pop().unwrap_or_else(|| Scratch::new(0));
        w.vals.clear();
        w.vals.extend_from_slice(caps);
        let found = self.value(expr, &mut w.vals);
        self.frame.scratch.push(w);
        found
    }

    fn value(&mut self, expr: &Expr, env: &mut [Vals]) -> Vals {
        match expr {
            Expr::Var(slot) => env[usize::from(*slot)].clone(),
            Expr::Lit(val) => SmallVec::from_elem(*val, 1),
            Expr::Empty => Vals::new(),
            Expr::Data(at) => {
                self.view.engine.image.runtime.data[self.rules][usize::from(*at)].clone()
            }
            Expr::Edges(kind, lacking) => {
                let from: Vec<Loc> = env[0].iter().filter_map(|v| v.loc()).collect();
                let mut out = Vals::new();
                for at in from {
                    out.extend(self.follow(*kind, *lacking, at).map(Val::Node));
                }
                out
            }
            Expr::Union(parts) => parts
                .iter()
                .flat_map(|part| self.value(part, env))
                .collect(),
            Expr::Or(a, b) => match self.value(a, env) {
                found if found.is_empty() => self.value(b, env),
                found => found,
            },
            Expr::First(list, slot, body) | Expr::Every(list, slot, body) => {
                let every = matches!(expr, Expr::Every(..));
                let list = self.value(list, env);
                let slot = usize::from(*slot);
                let saved = std::mem::take(&mut env[slot]);
                let mut kept: Option<Vals> = None;
                let mut found = Vals::new();
                for &v in &list {
                    if self.view.meter.killed() {
                        kept = None;
                        found = Vals::new();
                        break;
                    }
                    env[slot] = SmallVec::from_elem(v, 1);
                    let got = self.value(body, env);
                    match every {
                        false if !got.is_empty() => {
                            found = got;
                            break;
                        }
                        false => {}
                        true => {
                            kept = Some(match kept.take() {
                                None => got,
                                Some(k) => k.into_iter().filter(|x| got.contains(x)).collect(),
                            })
                        }
                    }
                }
                env[slot] = saved;
                match every {
                    true => kept.unwrap_or_default(),
                    false => found,
                }
            }
            Expr::Call { f, direct, args } => {
                let f = match direct {
                    true => *f,
                    false => self.view.program.shadow(self.rules, *f),
                };
                let args: Args = args.iter().map(|a| self.value(a, env)).collect();
                self.spread(f, args)
            }
        }
    }

    /// A call whose one-value argument holds many runs once per value and unions the results; a
    /// definition skips values whose kind none of its cases can fire on.
    fn spread(&mut self, callee: Id<Entry>, mut args: Args) -> Vals {
        let engine = self.view.engine;
        let registry = &engine.image.runtime.registry;
        let def = registry.def_of(callee).map(|d| &engine.image.plan.defs[d]);
        let at = match def {
            Some(_) => (args.first().is_some_and(|a| a.len() != 1)).then_some(0),
            None => (registry.function(callee).sig.iter().zip(&args))
                .position(|(arg, vals)| *arg == Arg::One && vals.len() != 1),
        };
        let Some(at) = at else {
            return self.cached(callee, args);
        };
        let list = std::mem::take(&mut args[at]);
        let needs = def.and_then(|d| d.cases.needs().map(|_| &d.cases.by_kind));
        let mut union = Distinct::default();
        for &v in &list {
            if self.view.meter.killed() {
                return Vals::new();
            }
            if let Some(kinds) = needs
                && v.loc()
                    .is_none_or(|at| !kinds.contains_key(&self.cursor(at).kind()))
            {
                continue;
            }
            args[at] = SmallVec::from_elem(v, 1);
            union.extend(self.cached(callee, args.clone()));
        }
        union.into_vals()
    }

    pub(crate) fn invoke(&mut self, id: Id<Entry>, args: &[Vals]) -> Vals {
        let f = self.view.engine.image.runtime.registry.function(id);
        (self.view.engine.hooks[usize::from(f.slot)].invoke)(self, f.slot, f.index, args)
    }
}
