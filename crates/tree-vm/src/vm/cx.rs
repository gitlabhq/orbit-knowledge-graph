use std::any::Any;
use std::marker::PhantomData;

use crate::base::id::Id;
use crate::exec::ops::View;
use crate::program::host::{Arg, Entry, Kind, Registration};
use crate::program::out::Row;
use crate::sentinel::{Axis, Stop};
use crate::tree::edit::Edit;
use crate::tree::symbols::Symbols;
use crate::tree::value::{Loc, Val, Vals};
use crate::tree::{Edge, GroupIds, Node, TreeData, Vocab};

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
    pub kind: Kind,
    pub call: Call<M>,
}

pub(crate) struct Hooks {
    pub(crate) state: fn() -> Box<dyn Any>,
    pub(crate) invoke: fn(&mut View<'_>, u8, u16, &[Vals]) -> Vals,
    pub(crate) start: fn(&mut View<'_>, u8),
    pub(crate) finish: fn(&mut View<'_>, u8),
}

pub(crate) fn register<M: Module>() -> (Registration, Hooks) {
    let functions = (M::functions().iter().enumerate())
        .map(|(index, f)| Entry {
            slot: 0,
            index: index as u16,
            name: f.name,
            sig: f.sig,
            kind: f.kind,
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
        invoke: |view, slot, index, args| {
            (M::functions()[usize::from(index)].call)(&mut Cx::new(view, slot), args)
        },
        start: |view, slot| {
            let mut cx = Cx::<M>::new(view, slot);
            let root = cx.root().host_root();
            M::start(&mut cx, root);
        },
        finish: |view, slot| M::finish(&mut Cx::new(view, slot)),
    };
    (registration, hooks)
}

/// A native's only door to the tree and its state; every state access marks the resource.
pub struct Cx<'r, 't, M: Module> {
    pub(crate) view: &'r mut View<'t>,
    pub(crate) slot: u8,
    module: PhantomData<fn() -> M>,
}

impl<'r, 't, M: Module> Cx<'r, 't, M> {
    pub(crate) fn new(view: &'r mut View<'t>, slot: u8) -> Self {
        Self {
            view,
            slot,
            module: PhantomData,
        }
    }

    pub(crate) fn tree(&self) -> &'t TreeData {
        self.view.trees.get(self.view.ti)
    }

    pub fn jump(&self, loc: Loc) -> Node<'t> {
        self.view.cursor(loc)
    }

    pub fn root(&self) -> Node<'t> {
        self.jump(Loc {
            ti: self.view.ti,
            node: Id::new(0),
        })
    }

    pub fn groups(&self) -> GroupIds {
        self.view.group_ids()
    }

    pub(crate) fn each<I: IntoIterator>(
        &self,
        items: I,
    ) -> impl Iterator<Item = I::Item> + use<'t, M, I> {
        self.view.meter.each(items)
    }

    pub(crate) fn nodes<'v>(&self, vals: &'v Vals) -> impl Iterator<Item = Loc> + use<'v, 't, M> {
        self.each(vals).filter_map(|v| v.loc())
    }

    pub fn span<T>(&mut self, _what: &str, f: impl FnOnce(&mut Self) -> T) -> T {
        f(self)
    }

    pub fn tick(&self) -> bool {
        self.view.meter.tick()
    }

    pub(crate) fn symbols(&self) -> &'t Symbols {
        &self.view.engine.image.symbols
    }

    pub fn vocab(&self) -> Vocab<'t> {
        self.view.engine.vocab()
    }

    pub fn declared(&self) -> (&'t [u16], &'t [u32]) {
        let roles = self
            .view
            .engine
            .image
            .pipeline
            .roles
            .get(usize::from(self.slot));
        roles.map_or((&[], &[]), |r| (&r.kinds, &r.tags))
    }

    pub(crate) fn text(&self, val: Val) -> Option<u32> {
        self.view.text_of(val)
    }

    pub fn state(&mut self) -> &mut M::State {
        self.view.state(self.slot)
    }

    pub fn settled(&mut self) -> &M::State {
        self.view.settled(self.slot)
    }

    pub fn write(&mut self) -> &mut M::State {
        self.view.wrote_state(self.slot);
        self.view.state(self.slot)
    }

    pub fn call(&mut self, name: &str, args: &[Vals]) -> Vals {
        let at = (M::DEFS.iter().position(|d| *d == name))
            .unwrap_or_else(|| panic!("{} declares no definition {name}", M::NAME));
        let id = self.view.engine.image.pipeline.hooks[usize::from(self.slot)][at];
        self.view.call(id, args)
    }

    pub(crate) fn emit_edge(&mut self, edge: Edge) {
        let edges = &mut self.view.local.out.edges;
        edges.push(edge);
        let (count, cap) = (edges.len(), self.view.engine.image.config.max_tree_edges);
        if cap != 0 && count > cap {
            let path = &self.tree().label;
            let stop = Stop::new("edges", path, Axis::Count, count as u64, cap as u64);
            self.view.meter.kill(stop);
        }
    }

    pub fn emit(&mut self, row: Row) {
        self.view.local.written += 1;
        self.view.local.out.rows.push(row);
    }

    pub(crate) fn edit(&mut self, edit: Edit) {
        self.view.local.out.edits.push(edit);
    }

    pub(crate) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        self.view.scope_above(at)
    }

    pub(crate) fn edge_targets(
        &mut self,
        kind: crate::tree::EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t, M> {
        self.view.edge_targets(kind, key, from)
    }

    pub(crate) fn piece(
        &self,
        ti: Id<crate::tree::Tree>,
        ix: u32,
    ) -> Option<(Id<crate::tree::Tree>, &crate::exec::store::Piece)> {
        self.view.piece(ti, ix)
    }

    pub(crate) fn set_index(
        &self,
        set: u32,
        ix: u32,
    ) -> Option<(u32, &crate::exec::store::SetIndex)> {
        self.view.set_index(Id::new(set), ix)
    }

    pub(crate) fn tails(&self, set: u32, ix: u32) -> Option<&crate::exec::store::Tails> {
        self.view.tails(Id::new(set), ix)
    }
}
