//! The module host API: modules, their functions, the registry that links them, and the context a function runs in.

use std::any::Any;
use std::marker::PhantomData;

use rustc_hash::FxHashMap;

use super::observe::observe;
use super::*;
use crate::sentinel::Killed;
use crate::tree::{Edge, EdgeKind};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Pure,
    /// Pure and cheap: called each time, never cached.
    Inline,
    Flow,
    Effect,
}

/// Where region values for tree sets start.
pub const SETS: u32 = 2;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Arg {
    One,
    Set,
    /// An edge kind's name, a number once the rules load.
    Edge,
    /// `from`, or a node edge attribute's name: 0, or the attribute's slot
    /// plus one, once the rules load.
    EdgeKey,
    /// `owned(x)`, `under(x)`, or a tree set's name: x, then 0, 1, or
    /// `SETS` plus the set, once the rules load.
    Region,
    /// `'pattern' [by key]`: a declared index, its id once the rules load.
    Pattern,
    /// A row shape's name, a number once the rules load; the call's named
    /// arguments then give the shape's values, in its order.
    Shape,
    /// Any further sets, last in a signature.
    Rest,
}

pub trait Module: Sized + 'static {
    const NAME: &'static str;
    type State: Default + 'static;
    fn functions() -> &'static [Function<Self>];
    fn start<'t>(_cx: &mut Cx<'_, 't, Self>, _root: Cursor<'t>) {}
    fn finish(_cx: &mut Cx<'_, '_, Self>) {}
    /// The node kinds the module recognizes, by role; pipeline.yaml binds each
    /// role to a kind of the vocabulary.
    const KINDS: &'static [&'static str] = &[];
    /// The tags the module reads, by role, bound the same way.
    const TAGS: &'static [&'static str] = &[];
}

pub type Call<M> = for<'r, 't> fn(&mut Cx<'r, 't, M>, &[Vals]) -> Vals;

pub struct Function<M: Module> {
    pub name: &'static str,
    pub sig: &'static [Arg],
    pub kind: Kind,
    /// Required, not implemented: each phase binds a provider to it.
    pub required: bool,
    pub call: Call<M>,
}

pub struct Registration {
    pub(super) name: &'static str,
    pub(super) state: fn() -> Box<dyn Any>,
    pub(super) describe: fn(u8) -> Vec<Entry>,
    pub(super) invoke: fn(&mut Run<'_>, u8, u16, &[Vals]) -> Vals,
    pub(super) start: fn(&mut Run<'_>, u8, u32),
    pub(super) finish: fn(&mut Run<'_>, u8),
    pub(crate) kinds: &'static [&'static str],
    pub(crate) tags: &'static [&'static str],
}

pub const fn register<M: Module>() -> Registration {
    Registration {
        name: M::NAME,
        state: new_state::<M>,
        describe: describe::<M>,
        invoke: invoke::<M>,
        start: start::<M>,
        finish: finish::<M>,
        kinds: M::KINDS,
        tags: M::TAGS,
    }
}

pub(super) fn new_state<M: Module>() -> Box<dyn Any> {
    Box::new(M::State::default())
}

pub(super) fn describe<M: Module>(slot: u8) -> Vec<Entry> {
    M::functions()
        .iter()
        .enumerate()
        .map(|(index, f)| Entry {
            slot,
            index: index as u16,
            name: f.name,
            sig: f.sig,
            kind: f.kind,
            required: f.required,
        })
        .collect()
}

pub(super) fn invoke<M: Module>(run: &mut Run<'_>, slot: u8, index: u16, args: &[Vals]) -> Vals {
    (M::functions()[usize::from(index)].call)(&mut Cx::new(run, slot), args)
}

pub(super) fn start<M: Module>(run: &mut Run<'_>, slot: u8, root: u32) {
    let mut cx = Cx::new(run, slot);
    let root = cx.at(root);
    M::start(&mut cx, root);
}

pub(super) fn finish<M: Module>(run: &mut Run<'_>, slot: u8) {
    M::finish(&mut Cx::new(run, slot));
}

pub struct Entry {
    pub(super) slot: u8,
    pub(super) index: u16,
    pub name: &'static str,
    pub sig: &'static [Arg],
    pub kind: Kind,
    pub required: bool,
}

impl Entry {
    /// The kind of argument `at`; past the signature, its last.
    pub fn arg(&self, at: usize) -> Arg {
        self.sig[at.min(self.sig.len().saturating_sub(1))]
    }
}

/// A callable function: a module function, or a definition after them.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct FnId(pub(super) u16);

/// A mounted module list and its functions, numbered in module order.
pub struct Registry {
    pub(super) modules: &'static [Registration],
    pub(super) table: Vec<Entry>,
    /// Each module's first function id.
    pub(super) starts: Vec<u16>,
}

impl Registry {
    pub fn new(modules: &'static [Registration]) -> Self {
        assert!(modules.len() <= SLOTS);
        let mut table = Vec::new();
        let mut starts = Vec::with_capacity(modules.len());
        for (slot, m) in modules.iter().enumerate() {
            starts.push(table.len() as u16);
            table.extend((m.describe)(slot as u8));
        }
        Self {
            modules,
            table,
            starts,
        }
    }

    pub fn lookup(&self, module: &str, name: &str) -> Option<FnId> {
        let at = self
            .table
            .iter()
            .position(|e| self.modules[usize::from(e.slot)].name == module && e.name == name)?;
        Some(FnId(at as u16))
    }

    pub fn function(&self, id: FnId) -> &Entry {
        &self.table[usize::from(id.0)]
    }

    pub fn module_of(&self, id: FnId) -> &'static str {
        self.modules[usize::from(self.function(id).slot)].name
    }

    pub fn slot_of(&self, module: &str) -> Option<u8> {
        let at = self.modules.iter().position(|m| m.name == module)?;
        Some(at as u8)
    }

    pub fn module(&self, slot: u8) -> &'static Registration {
        &self.modules[usize::from(slot)]
    }

    /// How many functions the mounted modules declare.
    pub(crate) fn len(&self) -> usize {
        self.table.len()
    }

    /// The id of definition `def`; definitions follow the module functions.
    pub(super) fn def_id(&self, def: u16) -> FnId {
        FnId(self.len() as u16 + def)
    }

    /// The definition `id` names, if it names one.
    pub(super) fn def_of(&self, id: FnId) -> Option<usize> {
        usize::from(id.0).checked_sub(self.len())
    }

    pub fn required<'a>(&'a self, module: &'a str) -> impl Iterator<Item = FnId> + 'a {
        (0..self.len() as u16)
            .map(FnId)
            .filter(move |&id| self.function(id).required && self.module_of(id) == module)
    }
}

/// the engine, edges, and the budget.
pub struct Cx<'r, 't, M: Module> {
    pub(super) run: &'r mut Run<'t>,
    pub(super) slot: u8,
    pub(super) module: PhantomData<fn() -> M>,
}

impl<'r, 't, M: Module> Cx<'r, 't, M> {
    pub(super) fn new(run: &'r mut Run<'t>, slot: u8) -> Self {
        Self {
            run,
            slot,
            module: PhantomData,
        }
    }

    pub fn fi(&self) -> u32 {
        self.run.input.fi
    }

    pub fn tree(&self) -> &'t Tree {
        self.run.input.trees.get(self.run.input.fi)
    }

    pub fn at(&self, node: u32) -> Cursor<'t> {
        self.run.cursor(self.loc(node))
    }

    pub fn jump(&self, loc: Loc) -> Cursor<'t> {
        self.run.cursor(loc)
    }

    /// `items`, ending early once the run's budget is spent; the run then
    /// unwinds and discards what the call returns.
    pub fn each<I: IntoIterator>(&self, items: I) -> impl Iterator<Item = I::Item> + use<'t, M, I> {
        self.run.input.meter.each(items)
    }

    /// The nodes among `vals`, ending early like `each`.
    pub fn nodes<'v>(&self, vals: &'v Vals) -> impl Iterator<Item = Loc> + use<'v, 't, M> {
        self.each(vals).filter_map(|v| v.loc())
    }

    /// Counts one step of a native work list; whether the run goes on.
    pub fn tick(&self) -> bool {
        self.run.tick()
    }

    pub fn loc(&self, node: u32) -> Loc {
        Loc {
            fi: self.run.input.fi,
            node,
        }
    }

    pub fn lang(&self) -> &'t crate::intern::Lang {
        self.run.lang()
    }

    /// The kind ids bound to the module's `KINDS` roles, in their order.
    pub fn kinds(&self) -> &'t [u16] {
        self.run
            .phase
            .roles
            .get(usize::from(self.slot))
            .map_or(&[], |r| &r.kinds)
    }

    /// The tag ids bound to the module's `TAGS` roles, in their order.
    pub fn tags(&self) -> &'t [u32] {
        self.run
            .phase
            .roles
            .get(usize::from(self.slot))
            .map_or(&[], |r| &r.tags)
    }

    /// A value's text: a symbol as is, or a node's own text.
    pub fn text(&self, val: Val) -> Option<u32> {
        self.run.text_of(val)
    }

    /// The targets of `from`'s edges of `kind` in the graph so far.
    pub fn targets(&self, kind: EdgeKind, from: Loc) -> &'t [Loc] {
        self.run
            .graph_reads
            .borrow_mut()
            .push((kind, from.fi, from.node));
        self.run.input.graph.map_or(&[], |g| g.targets(kind, from))
    }

    pub fn by_attribute(&self, slot: usize, kind: EdgeKind, at: Loc) -> &'t [(Loc, Loc)] {
        self.run
            .graph_reads
            .borrow_mut()
            .push((kind, at.fi, at.node));
        self.run
            .input
            .graph
            .map_or(&[], |g| g.by_attribute(slot, kind, at))
    }

    pub fn state(&mut self) -> &mut M::State {
        self.run.used |= 1u64 << self.slot;
        self.slot_state()
    }

    /// The state, read only for facts that never change once set; such a
    /// read leaves the caller's result valid across later writes.
    pub fn settled(&mut self) -> &M::State {
        self.slot_state()
    }

    pub fn write(&mut self) -> &mut M::State {
        self.run.used |= 1u64 << self.slot;
        self.run.epochs[usize::from(self.slot)] += 1;
        self.run.written += 1;
        self.slot_state()
    }

    pub(super) fn slot_state(&mut self) -> &mut M::State {
        self.run.states[usize::from(self.slot)]
            .downcast_mut()
            .expect("each slot holds its module's state")
    }

    /// Calls the module's own function `name`.
    pub fn call_own(&mut self, name: &str, args: &[Vals]) -> Vals {
        let index = M::functions()
            .iter()
            .position(|f| f.name == name)
            .unwrap_or_else(|| panic!("{} declares no function {name}", M::NAME));
        let first = self.run.registry().starts[usize::from(self.slot)];
        self.run.call(FnId(first + index as u16), args)
    }

    pub fn emit(&mut self, edge: Edge) {
        observe!(self.run.obs, emit(&edge));
        self.run.out.edges.push(edge);
        let (count, cap) = (
            self.run.out.edges.len(),
            self.run.engine.limits.max_file_edges,
        );
        if cap != 0 && count > cap {
            let path = &self.tree().label;
            self.run
                .input
                .meter
                .kill(Killed::limit("edges", path, count, cap));
        }
    }

    /// Emits a row; like a state write, it keeps the calls around it from being cached.
    pub fn emit_row(&mut self, row: Row) {
        self.run.written += 1;
        self.run.out.rows.push(row);
    }

    /// Writes the run's tree once the node being fired is done.
    pub fn write_tree(&mut self, write: Write) {
        self.run.out.writes.push(write);
    }

    /// The innermost scope above `at`, or none at the root.
    pub fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        self.run.scope_above(at)
    }

    /// One tree's piece of a declared rule index, in a run that has them.
    pub fn piece(&self, fi: u32, id: u32) -> Option<&'t crate::tree::Piece> {
        Some(self.run.input.indexed?.piece(fi, id))
    }

    /// Reports a lookup of `key` in index `index` to the run's observer.
    pub fn observe_lookup(&mut self, index: u32, key: u32, found: bool) {
        observe!(self.run.obs, lookup(index, key, found));
    }

    /// A declared rule index's whole-tree matches across the family, by key.
    pub fn family(&self, set: usize, id: u32) -> Option<&'t FxHashMap<u32, Vec<Loc>>> {
        Some(self.run.input.indexed?.family(set, id))
    }
}
