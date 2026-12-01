//! The module host API: modules, their functions, the registry that links them, and the context a function runs in.

use std::any::Any;
use std::marker::PhantomData;

use rustc_hash::FxHashMap;

use super::observe::Event;
use super::*;
use crate::sentinel::{Kill, Killed};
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
    /// The rule definitions the module calls by name.
    const DEFS: &'static [&'static str] = &[];
}

pub type Call<M> = for<'r, 't> fn(&mut Cx<'r, 't, M>, &[Vals]) -> Vals;

pub struct Function<M: Module> {
    pub name: &'static str,
    pub sig: &'static [Arg],
    pub kind: Kind,
    pub call: Call<M>,
}

pub(crate) struct Registration {
    pub(super) name: &'static str,
    pub(super) state: fn() -> Box<dyn Any>,
    pub(super) describe: fn(u8) -> Vec<Entry>,
    pub(super) invoke: fn(&mut Run<'_>, u8, u16, &[Vals]) -> Vals,
    pub(super) start: fn(&mut Run<'_>, u8, Id<crate::tree::Node>),
    pub(super) finish: fn(&mut Run<'_>, u8),
    pub(crate) kinds: &'static [&'static str],
    pub(crate) tags: &'static [&'static str],
    pub(crate) defs: &'static [&'static str],
}

pub(crate) const fn register<M: Module>() -> Registration {
    Registration {
        name: M::NAME,
        state: new_state::<M>,
        describe: describe::<M>,
        invoke: invoke::<M>,
        start: start::<M>,
        finish: finish::<M>,
        kinds: M::KINDS,
        tags: M::TAGS,
        defs: M::DEFS,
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
        })
        .collect()
}

pub(super) fn invoke<M: Module>(run: &mut Run<'_>, slot: u8, index: u16, args: &[Vals]) -> Vals {
    (M::functions()[usize::from(index)].call)(&mut Cx::new(run, slot), args)
}

pub(super) fn start<M: Module>(run: &mut Run<'_>, slot: u8, root: Id<crate::tree::Node>) {
    let mut cx = Cx::new(run, slot);
    let root = cx.at(root).host_root();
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
}

impl Entry {
    /// The kind of argument `at`; past the signature, its last.
    pub fn arg(&self, at: usize) -> Arg {
        self.sig[at.min(self.sig.len().saturating_sub(1))]
    }
}

/// A mounted module list and its functions, numbered in module order.
pub(crate) struct Registry {
    pub(super) modules: Vec<Registration>,
    pub(super) table: Vec<Entry>,
}

impl Registry {
    pub fn new(modules: Vec<Registration>) -> Self {
        assert!(modules.len() <= SLOTS);
        let mut table = Vec::new();
        for (slot, m) in modules.iter().enumerate() {
            table.extend((m.describe)(slot as u8));
        }
        Self { modules, table }
    }

    pub fn lookup(&self, module: &str, name: &str) -> Option<Id<Entry>> {
        let at = self
            .table
            .iter()
            .position(|e| self.modules[usize::from(e.slot)].name == module && e.name == name)?;
        Some(Id::new(at as u32))
    }

    pub fn function(&self, id: Id<Entry>) -> &Entry {
        &self.table[id.index()]
    }

    pub fn module_of(&self, id: Id<Entry>) -> &'static str {
        self.modules[usize::from(self.function(id).slot)].name
    }

    pub fn module(&self, slot: u8) -> &Registration {
        &self.modules[usize::from(slot)]
    }

    /// How many functions the mounted modules declare.
    pub(crate) fn len(&self) -> usize {
        self.table.len()
    }

    /// The id of definition `def`; definitions follow the module functions.
    pub(super) fn def_id(&self, def: u16) -> Id<Entry> {
        Id::new(self.len() as u32 + u32::from(def))
    }

    /// The definition `id` names, if it names one.
    pub(super) fn def_of(&self, id: Id<Entry>) -> Option<usize> {
        id.index().checked_sub(self.len())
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

    pub fn tree(&self) -> &'t crate::tree::TreeData {
        self.run.input.trees.get(self.run.input.ti)
    }

    pub fn at(&self, node: Id<crate::tree::Node>) -> Cursor<'t> {
        self.run.cursor(self.loc(node))
    }

    pub fn jump(&self, loc: Loc) -> Cursor<'t> {
        self.run.cursor(loc)
    }

    /// The root of the run's group, whose subtree reaches the trees mounted in it.
    pub fn host_root(&self) -> Cursor<'t> {
        self.at(Id::new(0)).host_root()
    }

    /// The numbering of the run's group's nodes across its mounted trees.
    pub fn group_ids(&self) -> super::GroupIds {
        self.run.group_ids()
    }

    /// Node `c`'s number in the run's group, as [`Cx::group_ids`] numbers it.
    pub fn group_id(&self, c: Cursor<'_>) -> u32 {
        self.run.group_ids().id(c)
    }

    pub fn group_loc(&self, id: u32) -> Loc {
        self.run.group_ids().loc(id)
    }

    pub fn group_at(&self, id: u32) -> Cursor<'t> {
        self.run.cursor(self.group_loc(id))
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

    pub fn loc(&self, node: Id<crate::tree::Node>) -> Loc {
        Loc {
            ti: self.run.input.ti,
            node,
        }
    }

    pub fn symbols(&self) -> &'t crate::intern::Symbols {
        self.run.symbols()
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

    /// The targets of `from`'s edges of `kind`, or of those lacking attribute
    /// `key`, in the graph so far.
    pub fn edge_targets(
        &self,
        kind: EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t, M> {
        self.run.edge_targets(kind, key, from)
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

    /// Calls the rule definition `name`, one of the module's `DEFS`.
    pub fn def(&mut self, name: &str, args: &[Vals]) -> Vals {
        let at = M::DEFS
            .iter()
            .position(|d| *d == name)
            .unwrap_or_else(|| panic!("{} declares no definition {name}", M::NAME));
        let id = self.run.engine.pipeline.hooks[usize::from(self.slot)][at];
        self.run.call(id, args)
    }

    pub fn emit(&mut self, edge: Edge) {
        self.run.on(Event::Emit(&edge));
        self.run.out.edges.push(edge);
        let (count, cap) = (
            self.run.out.edges.len(),
            self.run.engine.config.max_tree_edges,
        );
        if cap != 0 && count > cap {
            let path = &self.tree().label;
            self.run.input.meter.kill(Killed::new(
                "edges",
                path,
                Kill::Reached {
                    observed: count,
                    cap,
                },
            ));
        }
    }

    /// Emits a row; like a state write, it keeps the calls around it from being cached.
    pub fn emit_row(&mut self, row: Row) {
        self.run.written += 1;
        self.run.out.rows.push(row);
    }

    /// Edits the run's tree once the node being fired is done.
    pub fn edit(&mut self, edit: Edit) {
        self.run.out.writes.push(edit);
    }

    /// The innermost scope above `at`, or none at the root.
    pub fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        self.run.scope_above(at)
    }

    /// The piece of a declared rule index of the group tree `ti` is in, and
    /// where the group's own tree is, in a run that has them.
    pub fn piece(
        &self,
        ti: Id<crate::tree::Tree>,
        id: Id<crate::expr::IndexSpec>,
    ) -> Option<(Id<crate::tree::Tree>, &'t crate::tree::Piece)> {
        Some(self.run.input.indexed?.piece(ti, id))
    }

    /// Reports a `select` of index `index` to the run's observer.
    pub fn observe_select(
        &mut self,
        index: Id<crate::expr::IndexSpec>,
        scanned: u32,
        matched: u32,
    ) {
        self.run.on(Event::Select {
            index,
            scanned,
            matched,
        });
    }

    /// A declared rule index's whole-tree matches across a tree set, by key.
    pub fn set_index(
        &self,
        set: Id<crate::intern::TreeSet>,
        id: Id<crate::expr::IndexSpec>,
    ) -> Option<&'t FxHashMap<u32, Vec<Loc>>> {
        Some(self.run.input.indexed?.set_index(set, id))
    }

    /// A declared rule index's keys across a tree set, by their tails after
    /// a `/`, to the parts before.
    pub fn tails(
        &self,
        set: Id<crate::intern::TreeSet>,
        id: Id<crate::expr::IndexSpec>,
    ) -> Option<&'t FxHashMap<u32, Vec<u32>>> {
        Some(self.run.input.indexed?.tails(set, id))
    }
}
