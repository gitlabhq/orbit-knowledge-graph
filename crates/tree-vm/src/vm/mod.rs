pub(crate) mod cx;
mod macros;
mod memo;

use std::any::Any;
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::sync::{Arc, OnceLock};

use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::Engine;
use crate::exec::res::{Entries, Of, WHOLE};
use crate::exec::store::{
    ENDS, Effects, Key, Read, Reads, Record, SHAPE, Store, TAG, Value, add, merge,
};
use crate::plan::{Case, Cases, Program};
use crate::program::counters::Counts;
use crate::program::expr::Expr;
use crate::program::host::{Arg, Entry};
use crate::program::{Match, Scratch};
use crate::sentinel::Meter;
use crate::tree::edit::Edit;
use crate::tree::graph::Graph;
use crate::tree::symbols::{Symbols, TreeSet};
use crate::tree::value::{Distinct, Loc, Val, Vals};
use crate::tree::{Edge, EdgeKind, GroupIds, Node, Trees, split, tree_id};

type Args = SmallVec<[Vals; 3]>;

/// What a call reads and does not own: the engine, the program, the meter, the trees with the slot
/// it holds, and the run's store.
#[derive(Clone, Copy)]
pub(crate) struct View<'t> {
    pub(crate) engine: &'t Engine,
    pub(crate) program: &'t Program,
    pub(crate) meter: &'t Meter,
    pub(crate) trees: Trees<'t>,
    pub(crate) graph: Option<&'t Graph>,
    pub(crate) store: &'t Store<'t>,
    /// While an index builds, so its keys select no index.
    pub(crate) indexing: bool,
    /// The slot this call writes, and its set.
    pub(crate) own: Option<(u32, Id<TreeSet>)>,
    pub(crate) at: u32,
}

impl<'t> View<'t> {
    /// A view with no graph or held slot.
    pub(crate) fn new(
        engine: &'t Engine,
        program: &'t Program,
        meter: &'t Meter,
        trees: Trees<'t>,
        store: &'t Store<'t>,
        at: u32,
    ) -> Self {
        View {
            engine,
            program,
            meter,
            trees,
            graph: None,
            store,
            indexing: false,
            own: None,
            at,
        }
    }
}

/// One item's call scratch: the rounds open on its stack, the reads of the open call, and the writes staged until
/// the item's result applies.
#[derive(Default)]
pub(crate) struct Frame {
    pub(crate) rounds: Vec<u32>,
    pub(crate) round: u32,
    /// What the open call read: a slot's trees once each time a read moves to another slot.
    pub(crate) reads: RefCell<Reads>,
    pub(crate) last: Cell<u32>,
    /// Moves on every write a memo entry cannot replay.
    pub(crate) written: u64,
    scratch: Vec<Scratch>,
    pub(crate) firing: Option<Arc<Case>>,
    pub(crate) out: Staged,
    /// Per module, its state on the running slot since the slot's shape last moved.
    pub(crate) states: Vec<Option<Box<dyn Any + Send + Sync>>>,
}

#[derive(Default)]
pub(crate) struct Staged {
    pub(crate) edits: Vec<(Arc<Case>, Edit)>,
    pub(crate) effects: Effects,
    pub(crate) reads: Reads,
    pub(crate) counts: Vec<Counts>,
    pub(crate) name: Option<String>,
}

/// The one VM context: a view, the tree it runs on with the rules it runs, and its call scratch.
pub(crate) struct Vm<'t> {
    pub(crate) view: &'t View<'t>,
    pub(crate) ti: Id<crate::tree::Tree>,
    pub(crate) rules: usize,
    pub(crate) frame: &'t mut Frame,
}

impl<'t> Vm<'t> {
    pub(crate) fn symbols(&self) -> &'t Symbols {
        &self.view.engine.image.symbols
    }

    pub(crate) fn slot(&self) -> u32 {
        split(self.ti).0
    }

    pub(crate) fn shape(&self) -> Reads {
        Reads::from_slice(&[Read::part(SHAPE, self.slot())])
    }

    /// Records a read of a slot's trees when it is not the slot the call read last.
    pub(crate) fn touch(&self, slot: u32) {
        if self.frame.last.replace(slot) != slot {
            let read = match slot == self.slot() {
                true => Read::part(TAG, slot),
                false => Read::set(self.view.trees.slot(slot).set.get()),
            };
            add(&mut self.frame.reads.borrow_mut(), read);
        }
    }

    pub(crate) fn cursor(&self, at: Loc) -> Node<'t> {
        self.touch(split(at.ti).0);
        Node::new(self.view.trees, at.ti, at.node).metered(self.view.meter)
    }

    pub(crate) fn text(&self, val: Val) -> Option<u32> {
        match val {
            Val::Sym(sym) => Some(sym),
            Val::Node(loc) | Val::Type(loc) => {
                self.touch(split(loc.ti).0);
                Some(self.view.trees.get(loc.ti).sym_of(loc.node, self.symbols()))
                    .filter(|&s| s != 0)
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

    /// The published graph, recording the end the caller reads so a change at it requeues the item.
    fn ends(&mut self, kind: EdgeKind, from: Loc) -> Option<&'t Graph> {
        add(
            &mut self.frame.out.reads,
            Read::end((kind, from.ti, from.node)),
        );
        add(self.frame.reads.get_mut(), Read::whole(ENDS));
        self.view.graph
    }

    pub(crate) fn follow(
        &mut self,
        kind: EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t> {
        let graph = self.ends(kind, from);
        let all = graph
            .filter(|_| key.is_none())
            .map_or(&[][..], |g| g.targets(kind, from));
        let keyed = (graph.zip(key)).map_or(&[][..], |(g, slot)| {
            g.by_attribute(usize::from(slot), kind, from)
        });
        all.iter().copied().chain(keyed.iter().map(|&(_, to)| to))
    }

    pub(crate) fn by_value(
        &mut self,
        slot: usize,
        kind: EdgeKind,
        from: Loc,
        value: u32,
    ) -> &'t [Loc] {
        self.ends(kind, from)
            .map_or(&[], |g| g.by_value(slot, kind, from, value))
    }

    pub(crate) fn edges_from(&mut self, kind: EdgeKind, from: Loc) -> Vec<Edge> {
        self.ends(kind, from)
            .map_or_else(Vec::new, |g| g.edges_from(kind, from).copied().collect())
    }

    /// Whether a lookup from the running tree reaches `at`: within its own input, anywhere its
    /// route sees, and elsewhere only an input's root.
    pub(crate) fn sees(&self, at: Loc) -> bool {
        self.touch(self.slot());
        let (trees, s) = (self.view.trees, split(at.ti).0);
        let grammar = |ti| trees.get(ti).grammar.as_str();
        s == self.slot()
            || (at.ti == tree_id(s, 0) && at.node == Id::new(0))
            || self
                .view
                .engine
                .routing
                .sees(grammar(self.ti), grammar(at.ti))
    }

    /// The whole set a declared set name resolves to under the running rules.
    pub(crate) fn bound(&self, set: u32) -> u32 {
        self.view.engine.bind(self.rules, Id::new(set)).get()
    }

    /// The scope that encloses a node, kept per node until the tree's shape moves.
    pub(crate) fn scope(&mut self, at: Loc) -> Option<Loc> {
        let kinds = &self.view.engine.image.runtime.enclosing;
        let (mut c, mut path) = (self.cursor(at), Vec::new());
        let found = loop {
            let key = Key::Scope(Loc::from(c));
            let known = self.view.store.open(|t| match t.get(&key) {
                Some(Record {
                    value: Value::Scope(known),
                    ..
                }) => Some(*known),
                _ => None,
            });
            if let Some(known) = known {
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
        for n in path {
            let row = Record::new(Value::Scope(found), self.shape(), Effects::default());
            self.view.store.put(Key::Scope(n), row);
        }
        found
    }

    /// The running tree's group ids, built on first use into the cell its visit put in the table.
    pub(crate) fn groups(&self) -> GroupIds {
        let build = || {
            let root = Loc {
                ti: self.ti,
                node: Id::new(0),
            };
            GroupIds::new(self.ti, self.cursor(root).host_root())
        };
        self.view
            .store
            .open(|t| match t.get(&Key::Groups(self.ti.get())) {
                Some(Record {
                    value: Value::Groups(cell),
                    ..
                }) => cell.get_or_init(build).clone(),
                _ => build(),
            })
    }

    /// Puts an empty group-ids cell for the running tree when its shape dropped the last one.
    pub(crate) fn visit(&mut self) {
        let key = Key::Groups(self.ti.get());
        if self.view.store.open(|t| t.get(&key).is_none()) {
            let row = Record::new(
                Value::Groups(OnceLock::new()),
                self.shape(),
                Effects::default(),
            );
            self.view.store.put(key, row);
        }
    }

    /// An index's entries over a slot or a set. The held slot's own, and its set's, which no other
    /// slot of the set is visible beside, build over the slot; another slot's builds when no slot is
    /// held; a set's are built before its readers open.
    pub(crate) fn entries(&mut self, of: Of, ix: u32) -> Option<Arc<Entries>> {
        if self.view.indexing {
            return None;
        }
        let of = match self.view.own {
            Some((s, set)) if of == Of::Slot(s) || of == Of::Set(set.get()) => Of::Slot(s),
            _ => of,
        };
        let key = Key::Index(of, ix);
        if let Some(found) = self.get(&key, |v| match v {
            Value::Index(found) => found.clone(),
            _ => unreachable!("an index row"),
        }) {
            return Some(found);
        }
        let s = match of {
            Of::Slot(s) if self.view.own.is_none_or(|(own, _)| own == s) => s,
            _ => return None,
        };
        let view = View {
            graph: None,
            own: None,
            ..*self.view
        };
        let built = Arc::new(index_entries(&view, of, ix));
        let reads = Reads::from_slice(&[Read::part(TAG, s)]);
        merge(self.frame.reads.get_mut(), &reads);
        if !self.view.meter.killed() {
            let row = Record::new(Value::Index(built.clone()), reads, Effects::default());
            self.put(key, row);
        }
        Some(built)
    }

    /// Runs a case table at a node: per case in rule order, match, guard, fire; a group fires once,
    /// a stopping case ends the node. Results union.
    pub(crate) fn run_cases(&mut self, cases: &'t Cases, args: &[Vals]) -> Vals {
        let node = args.first().and_then(|a| a.first()).and_then(|v| v.loc());
        let picks: Cow<'t, [u32]> =
            cases.at(self.rules, node.map(|h| self.cursor(h)), self.symbols());
        if picks.is_empty() {
            return Vals::new();
        }
        let slots = picks
            .iter()
            .map(|&i| cases.list[i as usize].slots)
            .max()
            .unwrap_or(0);
        let mut w = self.frame.scratch.pop().unwrap_or_else(|| Scratch::new(0));
        w.reset(slots.max(args.len()));
        let bound = self.bound_kinds(args);
        let mut fired: SmallVec<[u16; 4]> = SmallVec::new();
        let mut out = Vals::new();
        for &i in picks.iter() {
            let case = &cases.list[i as usize];
            if !self.view.meter.tick() {
                break;
            }
            if fired.contains(&case.group) {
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
            #[cfg(feature = "profile")]
            self.view.engine.on(crate::observe::Event::Rule {
                src,
                fired: Some(fires),
            });
            if !fires {
                continue;
            }
            let outer = self.frame.firing.replace(case.clone());
            let found = self.value(&case.body, &mut w.vals);
            self.frame.firing = outer;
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
                        roots
                            .into_iter()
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
        if !at.capture(self.symbols(), data, c, &mut w.caps, bound) {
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
                let (mut kept, mut found): (Option<Vals>, Vals) = (None, Vals::new());
                for &v in &list {
                    if self.view.meter.killed() {
                        (kept, found) = (None, Vals::new());
                        break;
                    }
                    env[slot] = SmallVec::from_elem(v, 1);
                    let got = self.value(body, env);
                    if !every && !got.is_empty() {
                        found = got;
                        break;
                    }
                    if every {
                        kept = Some(match kept.take() {
                            None => got,
                            Some(k) => k.into_iter().filter(|x| got.contains(x)).collect(),
                        });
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
        let needs = def.and_then(|d| d.cases.needs());
        let mut union = Distinct::default();
        for &v in &list {
            if self.view.meter.killed() {
                return Vals::new();
            }
            if let Some(kinds) = needs
                && v.loc()
                    .is_none_or(|at| kinds.binary_search(&self.cursor(at).kind()).is_err())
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

/// An index's entries over one slot, keyed by each match's enclosing scope and `WHOLE`, or over a
/// set's slots, keyed by `WHOLE`. Rules anchored at a root visit only the slot's tree roots.
pub(crate) fn index_entries(view: &View<'_>, of: Of, ix: u32) -> Entries {
    let engine = view.engine;
    let slots = match of {
        Of::Slot(s) => vec![s],
        Of::Set(set) => view.trees.members(Id::new(set)),
    };
    let rules = &engine.image.plan.indexes[ix as usize];
    let rooted = rules
        .iter()
        .all(|r| r.pattern.depth == 0 && r.pattern.pat.rooted());
    let mut w = Scratch::new(
        rules
            .iter()
            .map(|r| r.pattern.slots.len())
            .max()
            .unwrap_or(1),
    );
    let store = Store::new(&engine.pool);
    let view = &View {
        store: &store,
        indexing: true,
        ..*view
    };
    let mut frame = Frame::default();
    let mut out = Entries::default();
    for s in slots {
        let top = tree_id(s, 0);
        let rules_of = engine.rules_of(view.trees.get(top));
        let mut vm = Vm {
            view,
            ti: top,
            rules: rules_of,
            frame: &mut frame,
        };
        let nodes: Vec<Loc> = match rooted {
            true => (0..view.trees.slot(s).trees.len())
                .map(|k| Loc {
                    ti: tree_id(s, k),
                    node: view.trees.slot(s).trees[k].root,
                })
                .collect(),
            false => vm
                .cursor(Loc {
                    ti: top,
                    node: Id::new(0),
                })
                .subtree()
                .map(Loc::from)
                .collect(),
        };
        for at in nodes {
            let c = vm.cursor(at);
            let fits = |m: &Match| m.kinds.iter().any(|&k| k == 0 || k == c.kind());
            for rule in rules.iter().filter(|r| fits(&r.pattern)) {
                if !vm.matches(&mut w, &rule.pattern, c, &[]) {
                    continue;
                }
                let owner = match of {
                    Of::Slot(_) => Some(vm.scope(at).unwrap_or(at)),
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
        store.drop_slot(s, engine.hooks.len());
    }
    for stop in &frame.out.effects.cuts {
        engine.on(crate::observe::Event::Killed(stop));
    }
    out
}
