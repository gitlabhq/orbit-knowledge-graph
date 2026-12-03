use std::any::Any;
use std::marker::PhantomData;

use crate::base::id::Id;
use crate::exec::res::{Piece, SetIndex, Tails};
use crate::program::host::{Access, Arg, Entry, Registration};
use crate::program::out::Row;
use crate::sentinel::{Axis, Stop};
use crate::tree::edit::Edit;
use crate::tree::symbols::Symbols;
use crate::tree::value::{Loc, Val, Vals};
use crate::tree::{Edge, EdgeKind, GroupIds, Node, Tree, Vocab};
use crate::vm::Vm;

pub trait Module: Sized + 'static {
    const NAME: &'static str;
    type State: Default + 'static;
    fn functions() -> &'static [Function<Self>];
    fn start<'t>(_cx: &mut Cx<'_, 't, Self>, _root: Node<'t>) {}
    fn finish(_cx: &mut Cx<'_, '_, Self>) {}
    const KINDS: &'static [&'static str] = &[];
    const TAGS: &'static [&'static str] = &[];
    const DEFS: &'static [&'static str] = &[];
}

pub type Call<M> = for<'r, 't> fn(&mut Cx<'r, 't, M>, &[Vals]) -> Vals;

pub struct Function<M: Module> {
    pub name: &'static str,
    pub sig: &'static [Arg],
    pub reads: &'static [Access],
    pub writes: &'static [Access],
    pub cache: bool,
    pub call: Call<M>,
}

/// A module's entry points, monomorphized once at registration.
pub(crate) struct Hooks {
    pub(crate) state: fn() -> Box<dyn Any>,
    pub(crate) invoke: fn(&mut Vm<'_>, u8, u16, &[Vals]) -> Vals,
    pub(crate) start: fn(&mut Vm<'_>, u8),
    pub(crate) finish: fn(&mut Vm<'_>, u8),
}

pub(crate) fn register<M: Module>() -> (Registration, Hooks) {
    let functions = (M::functions().iter().enumerate())
        .map(|(index, f)| Entry {
            slot: 0,
            index: index as u16,
            name: f.name,
            sig: f.sig,
            reads: f.reads,
            writes: f.writes,
            cache: f.cache,
        })
        .collect();
    let registration = Registration {
        name: M::NAME,
        functions,
        kinds: M::KINDS,
        tags: M::TAGS,
        defs: M::DEFS,
    };
    let hooks = Hooks {
        state: || Box::new(M::State::default()),
        invoke: |vm, slot, index, args| {
            (M::functions()[usize::from(index)].call)(&mut Cx::new(vm, slot), args)
        },
        start: |vm, slot| {
            let mut cx = Cx::<M>::new(vm, slot);
            let root = cx.root().host_root();
            M::start(&mut cx, root);
        },
        finish: |vm, slot| M::finish(&mut Cx::new(vm, slot)),
    };
    (registration, hooks)
}

/// A native's only door to the tree and its state.
pub struct Cx<'r, 't, M: Module> {
    vm: &'r mut Vm<'t>,
    slot: u8,
    module: PhantomData<fn() -> M>,
}

impl<'r, 't, M: Module> Cx<'r, 't, M> {
    fn new(vm: &'r mut Vm<'t>, slot: u8) -> Self {
        Self {
            vm,
            slot,
            module: PhantomData,
        }
    }

    fn tree(&self) -> &'t Tree {
        self.vm.trees.get(self.vm.ti)
    }

    pub fn jump(&self, loc: Loc) -> Node<'t> {
        self.vm.cursor(loc)
    }

    pub fn root(&self) -> Node<'t> {
        self.jump(Loc {
            ti: self.vm.ti,
            node: Id::new(0),
        })
    }

    pub fn groups(&self) -> GroupIds {
        self.vm.group_ids()
    }

    pub(crate) fn each<I: IntoIterator>(
        &self,
        items: I,
    ) -> impl Iterator<Item = I::Item> + use<'t, M, I> {
        self.vm.meter().each(items)
    }

    pub(crate) fn nodes<'v>(&self, vals: &'v Vals) -> impl Iterator<Item = Loc> + use<'v, 't, M> {
        self.each(vals).filter_map(|v| v.loc())
    }

    pub fn span<T>(&mut self, _what: &str, f: impl FnOnce(&mut Self) -> T) -> T {
        f(self)
    }

    pub fn tick(&self) -> bool {
        self.vm.meter().tick()
    }

    pub(crate) fn symbols(&self) -> &'t Symbols {
        self.vm.symbols()
    }

    pub fn vocab(&self) -> Vocab<'t> {
        self.vm.view.engine.vocab()
    }

    pub fn declared(&self) -> (&'t [u16], &'t [u32]) {
        let roles = self
            .vm
            .view
            .engine
            .image
            .runtime
            .roles
            .get(usize::from(self.slot));
        roles.map_or((&[], &[]), |r| (&r.kinds, &r.tags))
    }

    pub(crate) fn text(&self, val: Val) -> Option<u32> {
        self.vm.text_of(val)
    }

    pub fn state(&mut self) -> &mut M::State {
        self.vm.state(self.slot)
    }

    pub fn settled(&mut self) -> &M::State {
        self.vm.settled(self.slot)
    }

    pub fn write(&mut self) -> &mut M::State {
        self.vm.wrote_state(self.slot);
        self.vm.state(self.slot)
    }

    pub fn call(&mut self, name: &str, args: &[Vals]) -> Vals {
        let at = (M::DEFS.iter().position(|d| *d == name))
            .unwrap_or_else(|| panic!("{} declares no definition {name}", M::NAME));
        let id = self.vm.view.engine.image.runtime.hooks[usize::from(self.slot)][at];
        self.vm.call(id, args)
    }

    pub(crate) fn emit_edge(&mut self, edge: Edge) {
        let edges = &mut self.vm.st.out.edges;
        edges.push(edge);
        let (count, cap) = (edges.len(), self.vm.view.engine.image.config.max_tree_edges);
        if cap != 0 && count > cap {
            let stop = Stop::new(
                "edges",
                &self.tree().name,
                Axis::Count,
                count as u64,
                cap as u64,
            );
            self.vm.meter().kill(stop);
        }
    }

    pub fn emit(&mut self, row: Row) {
        self.vm.st.written += 1;
        self.vm.st.out.rows.push(row);
    }

    pub(crate) fn edit(&mut self, edit: Edit) {
        if let Some(case) = self.vm.st.firing.clone() {
            self.vm.st.out.edits.push((case, edit));
        }
    }

    pub(crate) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        self.vm.scope_above(at)
    }

    pub(crate) fn edge_targets(
        &mut self,
        kind: EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t, M> {
        self.vm.edge_targets(kind, key, from)
    }

    pub(crate) fn piece(&self, ti: Id<Tree>, ix: u32) -> Option<(Id<Tree>, &Piece)> {
        self.vm.piece(ti, ix)
    }

    pub(crate) fn set_index(&self, set: u32, ix: u32) -> Option<&SetIndex> {
        self.vm.set_index(Id::new(set), ix)
    }

    pub(crate) fn tails(&self, set: u32, ix: u32) -> Option<&Tails> {
        self.vm.tails(Id::new(set), ix)
    }
}
