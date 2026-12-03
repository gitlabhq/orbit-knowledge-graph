pub(crate) mod cx;
mod macros;
mod memo;

use std::any::Any;
use std::cell::OnceCell;
use std::rc::Rc;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::Engine;
use crate::exec::res::{Index, Piece, Pieces, SetCells, SetIndex, Tails, cells};
use crate::plan::{Case, Cases, Program};
use crate::program::counters::Counts;
use crate::program::host::{Arg, Entry};
use crate::program::out::{Row, WHOLE};
use crate::program::{Match, Scratch};
use crate::sentinel::Meter;
use crate::tree::edit::Edit;
use crate::tree::graph::{End, Graph};
use crate::tree::symbols::{Symbols, TreeSet};
use crate::tree::value::{Distinct, Loc, Val, Vals};
use crate::tree::{Edge, EdgeKind, GroupIds, Node, NodeSpec, Tree, Trees, split, tree_id};
pub(crate) use memo::Memo;

type Args = SmallVec<[Vals; 3]>;
/// Every result reads its tree, so the tree takes the last epoch slot.
pub(crate) const TREE: usize = 63;

/// What a walk reads beyond its own tree: the engine, the program, the edges and the set indexes.
pub(crate) struct View<'t> {
    pub(crate) engine: &'t Engine,
    pub(crate) program: &'t Program,
    pub(crate) meter: &'t Meter,
    pub(crate) graph: Option<&'t Graph>,
    /// None while an index builds, so its keys select nothing.
    pub(crate) index: Option<&'t Index>,
    pub(crate) own: Option<Id<TreeSet>>,
}

/// One tree's state while a walk node runs over it: memo, module states, call scratch, staged writes.
#[derive(Default)]
pub(crate) struct TreeState {
    pub(crate) memo: Memo,
    pub(crate) states: Vec<Option<Box<dyn Any>>>,
    pub(crate) epochs: Vec<u64>,
    pub(crate) used: u64,
    pub(crate) written: u64,
    pub(crate) scratch: Vec<Scratch>,
    pub(crate) firing: Option<Arc<Case>>,
    pub(crate) out: Staged,
    scopes: FxHashMap<Loc, (u64, Option<Loc>)>,
    pub(crate) shape: u64,
    groups: OnceCell<GroupIds>,
    own_index: OnceCell<SetCells>,
    pub(crate) order: Option<Rc<[Id<NodeSpec>]>>,
}

/// Writes staged until the batch applies them.
#[derive(Default)]
pub(crate) struct Staged {
    pub(crate) edits: Vec<(Arc<Case>, Edit)>,
    pub(crate) edges: Vec<Edge>,
    pub(crate) rows: Vec<Row>,
    pub(crate) reads: FxHashSet<End>,
    pub(crate) counts: Vec<Counts>,
    pub(crate) fires: u64,
}

impl TreeState {
    pub(crate) fn new(modules: usize) -> Self {
        TreeState {
            states: (0..modules).map(|_| None).collect(),
            epochs: vec![0; 64],
            ..TreeState::default()
        }
    }

    /// A tag write moves the tree's epoch and its indexes; a structural one also resets module state and order.
    pub(crate) fn dirty(&mut self, shape: bool) {
        self.epochs[TREE] += 1;
        self.own_index.take();
        if shape {
            self.shape += 1;
            self.groups.take();
            self.order = None;
            for (m, state) in self.states.iter_mut().enumerate() {
                *state = None;
                self.epochs[m] += 1;
            }
        }
    }
}

/// The one VM context: a tree of the view, its rule set, and its state.
pub(crate) struct Vm<'t> {
    pub(crate) view: &'t View<'t>,
    pub(crate) trees: Trees<'t>,
    pub(crate) own_pieces: Option<(u32, &'t Pieces)>,
    pub(crate) ti: Id<Tree>,
    pub(crate) rules: usize,
    pub(crate) st: &'t mut TreeState,
}

impl<'t> Vm<'t> {
    pub(crate) fn symbols(&self) -> &'t Symbols {
        &self.view.engine.image.symbols
    }

    pub(crate) fn meter(&self) -> &'t Meter {
        self.view.meter
    }

    pub(crate) fn cursor(&self, at: Loc) -> Node<'t> {
        Node::new(self.trees, at.ti, at.node).metered(self.view.meter)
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
        (self
            .st
            .groups
            .get_or_init(|| GroupIds::new(self.ti, self.cursor(root).host_root())))
        .clone()
    }

    /// A module starts on the first read of its state since a structural write reset it.
    pub(crate) fn state<S: 'static>(&mut self, slot: u8) -> &mut S {
        self.st.used |= 1 << slot;
        self.settled(slot)
    }

    pub(crate) fn settled<S: 'static>(&mut self, slot: u8) -> &mut S {
        let at = usize::from(slot);
        if self.st.states[at].is_none() {
            let hooks = &self.view.engine.hooks[at];
            self.st.states[at] = Some((hooks.state)());
            (hooks.start)(self, slot);
        }
        (self.st.states[at].as_mut())
            .and_then(|s| s.downcast_mut())
            .expect("each slot holds its module's state")
    }

    pub(crate) fn wrote_state(&mut self, slot: u8) {
        self.st.written += 1;
        self.st.used |= 1 << slot;
        self.st.epochs[usize::from(slot)] += 1;
    }

    pub(crate) fn shadow(&self, id: Id<Entry>) -> Id<Entry> {
        self.view.program.shadow(self.rules, id)
    }

    pub(crate) fn call(&mut self, id: Id<Entry>, args: &[Vals]) -> Vals {
        let id = self.shadow(id);
        self.cached(id, args.iter().cloned().collect())
    }

    pub(crate) fn count(&mut self, id: Id<Entry>, f: fn(&mut Counts)) {
        crate::program::counters::count(&mut self.st.out.counts, id, f);
    }

    pub(crate) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        let kinds = &self.view.engine.image.runtime.enclosing;
        let shape = self.st.shape;
        let mut path = Vec::new();
        let mut c = self.cursor(at);
        let found = loop {
            if let Some(&(seen, known)) = self.st.scopes.get(&Loc::from(c))
                && seen == shape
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
            self.st.scopes.insert(node, (shape, found));
        }
        found
    }

    pub(crate) fn edge_targets(
        &mut self,
        kind: EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t> {
        self.st.out.reads.insert((kind, from.ti, from.node));
        let (all, keyed): (&[Loc], &[(Loc, Loc)]) = match (self.view.graph, key) {
            (None, _) => (&[], &[]),
            (Some(g), None) => (g.targets(kind, from), &[]),
            (Some(g), Some(slot)) => (&[], g.by_attribute(usize::from(slot), kind, from)),
        };
        all.iter().copied().chain(keyed.iter().map(|&(_, to)| to))
    }

    pub(crate) fn piece(&self, ti: Id<Tree>, ix: u32) -> Option<(Id<Tree>, &Piece)> {
        let index = self.view.index?;
        let top = Id::new(ti.get() - self.trees.get(ti).mount.map_or(0, |m| m.pos));
        let s = split(top).0;
        let pieces = match self.own_pieces {
            Some((own, pieces)) if own == s => pieces,
            _ => index.pieces(s)?,
        };
        Some((
            top,
            pieces[ix as usize].get_or_init(|| self.build_piece(top, ix)),
        ))
    }

    /// The writer's own set lives with its tree, as no other slot of the set is visible to it.
    fn set_cells(&self, set: Id<TreeSet>) -> Option<&SetCells> {
        let index = self.view.index?;
        match self.view.own == Some(set) {
            true => Some(
                self.st
                    .own_index
                    .get_or_init(|| (cells(index.count), cells(index.count))),
            ),
            false => index.set(set.get()),
        }
    }

    pub(crate) fn set_index(&self, set: Id<TreeSet>, ix: u32) -> Option<&SetIndex> {
        Some(self.set_cells(set)?.0[ix as usize].get_or_init(|| self.build_set_index(set, ix)))
    }

    pub(crate) fn tails(&self, set: Id<TreeSet>, ix: u32) -> Option<&Tails> {
        Some(self.set_cells(set)?.1[ix as usize].get_or_init(|| self.build_tails(set, ix)))
    }

    /// Indexing evaluates its keys with no index in view, so their selects find nothing.
    fn build_piece(&self, top: Id<Tree>, ix: u32) -> Piece {
        let engine = self.view.engine;
        let view = View {
            index: None,
            graph: None,
            own: None,
            ..*self.view
        };
        let mut st = TreeState::new(engine.hooks.len());
        let mut vm = Vm {
            view: &view,
            trees: self.trees,
            own_pieces: None,
            ti: top,
            rules: engine.rules_of(self.trees.get(top)),
            st: &mut st,
        };
        let rules = &engine.image.plan.indexes[ix as usize];
        let mut w = Scratch::new(
            rules
                .iter()
                .map(|i| i.pattern.slots.len())
                .max()
                .unwrap_or(1),
        );
        let mut out = Piece::default();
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
                let at = (c.ti().get() - top.get(), c.index());
                let owner =
                    (vm.scope_above(Loc::from(c))).map_or(at, |l| (l.ti.get() - top.get(), l.node));
                let vals = w.vals.clone();
                for key in vm
                    .eval(&rule.key, &vals)
                    .iter()
                    .filter_map(|&k| vm.text_of(k))
                {
                    out.entry((owner, key)).or_default().push(at);
                    out.entry(((WHOLE, Id::new(WHOLE)), key))
                        .or_default()
                        .push(at);
                }
            }
        }
        out
    }

    fn build_set_index(&self, set: Id<TreeSet>, ix: u32) -> SetIndex {
        let mut map = SetIndex::default();
        for s in self.trees.members(set) {
            let Some((top, piece)) = self.piece(tree_id(s, 0), ix) else {
                continue;
            };
            for (&(anchor, key), nodes) in piece {
                if anchor != (WHOLE, Id::new(WHOLE)) {
                    continue;
                }
                let at = |&(pos, node): &(u32, Id<NodeSpec>)| Loc {
                    ti: Id::new(top.get() + pos),
                    node,
                };
                map.entry(key).or_default().extend(nodes.iter().map(at));
            }
        }
        map
    }

    fn build_tails(&self, set: Id<TreeSet>, ix: u32) -> Tails {
        let syms = &self.symbols().syms;
        let mut keys: Vec<u32> = (self.set_index(set, ix).into_iter())
            .flat_map(|m| m.keys().copied())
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
    }

    /// Runs a case table at a node: per case in rule order, match, guard, fire; a group fires once,
    /// a stopping case ends the node. Results union.
    pub(crate) fn run_cases(&mut self, cases: &'t Cases, args: &[Vals], walk: bool) -> Vals {
        let node = args.first().and_then(|a| a.first()).and_then(|v| v.loc());
        let kind = node.map(|h| self.cursor(h).kind());
        let table = cases.of(kind);
        let slots = table.iter().map(|c| c.slots).max().unwrap_or(0);
        let mut w = self.st.scratch.pop().unwrap_or_else(|| Scratch::new(0));
        w.reset(slots.max(args.len()));
        let bound = self.bound_kinds(args);
        let mut fired: SmallVec<[u16; 4]> = SmallVec::new();
        let mut out = Vals::new();
        for case in table {
            if !self.view.meter.tick() {
                break;
            }
            if fired.contains(&case.group)
                || !self.matched(&mut w, case.pattern.as_deref(), node, args, &bound)
            {
                continue;
            }
            if let Some(guard) = &case.guard
                && !Val::truthy(&self.value(guard, &mut w.vals))
            {
                continue;
            }
            let outer = self.st.firing.replace(case.clone());
            let found = self.value(&case.body, &mut w.vals);
            self.st.firing = outer;
            if walk {
                self.st.out.fires += 1;
            }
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
        self.st.scratch.push(w);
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
                            .any(|root| self.edge_targets(kind, lacking, root).next().is_some())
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
        if at.owner.is_some_and(|l| usize::from(l) != self.rules)
            || !at.capture(self.symbols(), c, &mut w.caps, bound)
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
        let mut w = self.st.scratch.pop().unwrap_or_else(|| Scratch::new(0));
        w.vals.clear();
        w.vals.extend_from_slice(caps);
        let found = self.value(expr, &mut w.vals);
        self.st.scratch.push(w);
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
                    out.extend(self.edge_targets(*kind, *lacking, at).map(Val::Node));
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
                let f = if *direct { *f } else { self.shadow(*f) };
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

use crate::program::expr::Expr;
