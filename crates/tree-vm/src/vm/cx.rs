use std::any::Any;
use std::marker::PhantomData;

use rustc_hash::FxHashMap;

use crate::base::id::Id;
#[cfg(feature = "profile")]
use crate::observe::Event;
use crate::program::host::{Arg, Entry, Kind, Registration};
use crate::program::out::Row;
use crate::sentinel::{Axis, Stop};
use crate::tree::Node;
use crate::tree::edit::Edit;
use crate::tree::value::Loc;
use crate::tree::value::Val;
use crate::tree::value::Vals;
use crate::tree::{Edge, EdgeKind};
use crate::vm::run::Run;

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
    pub(crate) invoke: fn(&mut Run<'_>, u8, u16, &[Vals]) -> Vals,
    pub(crate) start: fn(&mut Run<'_>, u8, Id<crate::tree::NodeSpec>),
    pub(crate) finish: fn(&mut Run<'_>, u8),
}

pub(crate) const fn register<M: Module>() -> (Registration, Hooks) {
    (
        Registration {
            name: M::NAME,
            describe: describe::<M>,
            kinds: M::KINDS,
            tags: M::TAGS,
            defs: M::DEFS,
        },
        Hooks {
            state: new_state::<M>,
            invoke: invoke::<M>,
            start: start::<M>,
            finish: finish::<M>,
        },
    )
}

pub(crate) fn new_state<M: Module>() -> Box<dyn Any> {
    Box::new(M::State::default())
}

pub(crate) fn describe<M: Module>(slot: u8) -> Vec<Entry> {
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

pub(crate) fn invoke<M: Module>(run: &mut Run<'_>, slot: u8, index: u16, args: &[Vals]) -> Vals {
    (M::functions()[usize::from(index)].call)(&mut Cx::new(run, slot), args)
}

pub(crate) fn start<M: Module>(run: &mut Run<'_>, slot: u8, root: Id<crate::tree::NodeSpec>) {
    let mut cx = Cx::new(run, slot);
    let root = cx.at(root).host_root();
    M::start(&mut cx, root);
}

pub(crate) fn finish<M: Module>(run: &mut Run<'_>, slot: u8) {
    M::finish(&mut Cx::new(run, slot));
}

pub struct Cx<'r, 't, M: Module> {
    pub(crate) run: &'r mut Run<'t>,
    pub(crate) slot: u8,
    pub(crate) module: PhantomData<fn() -> M>,
}

impl<'r, 't, M: Module> Cx<'r, 't, M> {
    pub(crate) fn new(run: &'r mut Run<'t>, slot: u8) -> Self {
        Self {
            run,
            slot,
            module: PhantomData,
        }
    }

    pub(crate) fn tree(&self) -> &'t crate::tree::TreeData {
        self.run.input.trees.get(self.run.input.ti)
    }

    pub(crate) fn at(&self, node: Id<crate::tree::NodeSpec>) -> Node<'t> {
        self.run.cursor(self.loc(node))
    }

    pub fn jump(&self, loc: Loc) -> Node<'t> {
        self.run.cursor(loc)
    }

    pub fn root(&self) -> Node<'t> {
        self.at(Id::new(0))
    }

    pub fn groups(&self) -> crate::tree::GroupIds {
        self.run.group_ids()
    }

    pub(crate) fn each<I: IntoIterator>(
        &self,
        items: I,
    ) -> impl Iterator<Item = I::Item> + use<'t, M, I> {
        self.run.input.meter.each(items)
    }

    pub(crate) fn nodes<'v>(&self, vals: &'v Vals) -> impl Iterator<Item = Loc> + use<'v, 't, M> {
        self.each(vals).filter_map(|v| v.loc())
    }

    pub fn tick(&self) -> bool {
        self.run.input.meter.tick()
    }

    pub(crate) fn loc(&self, node: Id<crate::tree::NodeSpec>) -> Loc {
        Loc {
            ti: self.run.input.ti,
            node,
        }
    }

    pub(crate) fn symbols(&self) -> &'t crate::tree::symbols::Symbols {
        self.run.symbols()
    }

    pub fn vocab(&self) -> crate::tree::Vocab<'t> {
        crate::tree::Vocab {
            symbols: &self.run.image.symbols,
            declared: &self.run.image.declared,
        }
    }

    pub fn declared(&self) -> (&'t [u16], &'t [u32]) {
        (self.kinds(), self.tags())
    }

    pub(crate) fn kinds(&self) -> &'t [u16] {
        self.run
            .image
            .pipeline
            .roles
            .get(usize::from(self.slot))
            .map_or(&[], |r| &r.kinds)
    }

    pub(crate) fn tags(&self) -> &'t [u32] {
        self.run
            .image
            .pipeline
            .roles
            .get(usize::from(self.slot))
            .map_or(&[], |r| &r.tags)
    }

    pub(crate) fn text(&self, val: Val) -> Option<u32> {
        self.run.text_of(val)
    }

    pub(crate) fn edge_targets(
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

    pub fn settled(&mut self) -> &M::State {
        self.slot_state()
    }

    pub fn write(&mut self) -> &mut M::State {
        self.run.used |= 1u64 << self.slot;
        self.run.epochs[usize::from(self.slot)] += 1;
        self.run.written += 1;
        self.slot_state()
    }

    pub(crate) fn slot_state(&mut self) -> &mut M::State {
        self.run.states[usize::from(self.slot)]
            .downcast_mut()
            .expect("each slot holds its module's state")
    }

    pub fn call(&mut self, name: &str, args: &[Vals]) -> Vals {
        let at = M::DEFS
            .iter()
            .position(|d| *d == name)
            .unwrap_or_else(|| panic!("{} declares no definition {name}", M::NAME));
        let id = self.run.image.pipeline.hooks[usize::from(self.slot)][at];
        self.run.call(id, args)
    }

    pub(crate) fn emit_edge(&mut self, edge: Edge) {
        #[cfg(feature = "profile")]
        self.run.on(Event::Emit(&edge));
        self.run.out.edges.push(edge);
        let (count, cap) = (
            self.run.out.edges.len(),
            self.run.image.config.max_tree_edges,
        );
        if cap != 0 && count > cap {
            let path = &self.tree().label;
            self.run.input.meter.kill(Stop::new(
                "edges",
                path,
                Axis::Count,
                count as u64,
                cap as u64,
            ));
        }
    }

    pub fn emit(&mut self, row: Row) {
        self.run.written += 1;
        self.run.out.rows.push(row);
    }

    pub(crate) fn edit(&mut self, edit: Edit) {
        self.run.out.writes.push(edit);
    }

    pub(crate) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        self.run.scope_above(at)
    }

    pub(crate) fn piece(
        &self,
        ti: Id<crate::tree::Tree>,
        id: Id<crate::program::expr::IndexSpec>,
    ) -> Option<(Id<crate::tree::Tree>, &'t crate::tree::Piece)> {
        Some(self.run.input.indexed?.piece(ti, id))
    }

    #[cfg_attr(
        not(feature = "profile"),
        expect(unused_variables, reason = "only the profile feature reads selects")
    )]
    pub(crate) fn observe_select(
        &mut self,
        index: Id<crate::program::expr::IndexSpec>,
        scanned: u32,
        matched: u32,
    ) {
        #[cfg(feature = "profile")]
        self.run.on(Event::Select {
            index,
            scanned,
            matched,
        });
    }

    pub(crate) fn set_index(
        &self,
        set: Id<crate::tree::symbols::TreeSet>,
        id: Id<crate::program::expr::IndexSpec>,
    ) -> Option<&'t FxHashMap<u32, Vec<Loc>>> {
        Some(self.run.input.indexed?.set_index(set, id))
    }

    pub(crate) fn tails(
        &self,
        set: Id<crate::tree::symbols::TreeSet>,
        id: Id<crate::program::expr::IndexSpec>,
    ) -> Option<&'t FxHashMap<u32, Vec<u32>>> {
        Some(self.run.input.indexed?.tails(set, id))
    }
}
