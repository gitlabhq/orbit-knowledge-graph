use std::marker::PhantomData;

use crate::base::id::Id;
use crate::exec::store::{Read, add};
use crate::program::host::{Access, Arg, Entry, Registration};
use crate::sentinel::{Axis, Stop};
use crate::tree::edit::Edit;
use crate::tree::value::{Loc, Vals};
use crate::tree::{Edge, GroupIds, Node, Vocab};
use crate::vm::Vm;

pub trait Module: Sized + 'static {
    const NAME: &'static str;
    type State: Default + Send + Sync + 'static;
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
    pub(crate) invoke: fn(&mut Vm<'_>, u8, u16, &[Vals]) -> Vals,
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
        invoke: |vm, slot, index, args| {
            (M::functions()[usize::from(index)].call)(&mut Cx::new(vm, slot), args)
        },
        finish: |vm, slot| M::finish(&mut Cx::new(vm, slot)),
    };
    (registration, hooks)
}

/// A native's only door to the tree and its state: the VM context and the module's slot.
pub struct Cx<'r, 't, M: Module> {
    pub(crate) vm: &'r mut Vm<'t>,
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
        self.vm.groups()
    }

    pub(crate) fn each<I: IntoIterator>(
        &self,
        items: I,
    ) -> impl Iterator<Item = I::Item> + use<'t, M, I> {
        self.vm.view.meter.each(items)
    }

    pub(crate) fn nodes<'v>(&self, vals: &'v Vals) -> impl Iterator<Item = Loc> + use<'v, 't, M> {
        self.each(vals).filter_map(|v| v.loc())
    }

    pub fn span<T>(&mut self, _what: &str, f: impl FnOnce(&mut Self) -> T) -> T {
        f(self)
    }

    pub fn tick(&self) -> bool {
        self.vm.view.meter.tick()
    }

    pub fn cut(&mut self, label: &'static str, spent: u64, limit: u64) {
        let tree = &self.vm.view.trees.get(self.vm.ti).name;
        let stop = Stop::cut(label, tree, spent, limit);
        self.vm.frame.out.effects.cuts.push(stop);
    }

    pub fn vocab(&self) -> Vocab<'t> {
        self.vm.view.engine.vocab()
    }

    pub fn declared(&self) -> (&'t [u16], &'t [u32]) {
        let roles = (self.vm.view.engine.image.runtime.roles).get(usize::from(self.slot));
        roles.map_or((&[], &[]), |r| (&r.kinds, &r.tags))
    }

    /// The module's state on this slot, started on the first use since its shape moved. A use is a
    /// read of the open call, and a write drops the rows that read the state.
    fn module(&mut self, read: bool, write: bool) -> &mut M::State {
        let m = usize::from(self.slot);
        let states = &mut self.vm.frame.states;
        if states.len() <= m {
            states.resize_with(m + 1, || None);
        }
        if states[m].is_none() {
            states[m] = Some(Box::<M::State>::default());
            let root = self.root().host_root();
            M::start(self, root);
        }
        let vm = &mut *self.vm;
        let used = Read::state(self.slot, vm.slot());
        if read || write {
            add(vm.frame.reads.get_mut(), used);
        }
        if write {
            vm.frame.written += 1;
            vm.view.store.open(|t| t.drop(&[used]));
        }
        (vm.frame.states[m].as_mut())
            .and_then(|state| state.downcast_mut())
            .expect("each module holds its started state")
    }

    pub fn state(&mut self) -> &mut M::State {
        self.module(true, false)
    }

    pub fn settled(&mut self) -> &M::State {
        self.module(false, false)
    }

    pub fn write(&mut self) -> &mut M::State {
        self.module(true, true)
    }

    pub fn call(&mut self, name: &str, args: &[Vals]) -> Vals {
        let at = (M::DEFS.iter().position(|d| *d == name))
            .unwrap_or_else(|| panic!("{} declares no definition {name}", M::NAME));
        let id: Id<Entry> = self.vm.view.engine.image.runtime.hooks[usize::from(self.slot)][at];
        self.vm.call(id, args)
    }

    pub(crate) fn emit_edge(&mut self, edge: Edge) {
        let edges = &mut self.vm.frame.out.effects.edges;
        edges.push(edge);
        let (count, cap) = (edges.len(), self.vm.view.engine.image.config.max_tree_edges);
        if cap != 0 && count > cap {
            let tree = &self.vm.view.trees.get(self.vm.ti).name;
            let stop = Stop::new("edges", tree, Axis::Count, count as u64, cap as u64);
            self.vm.view.meter.kill(stop);
        }
    }

    pub(crate) fn emit(&mut self, args: &[Vals]) {
        let vocab = self.vocab();
        let bytes = &mut self.vm.frame.out.effects.bytes;
        let total: usize = args.iter().map(|v| v.len().max(1)).product();
        for mut n in 0..total {
            for (k, vals) in args.iter().enumerate() {
                if k > 0 {
                    bytes.push(b'\t');
                }
                let len = vals.len().max(1);
                crate::exec::output::write_value(bytes, vals.get(n % len).copied(), vocab);
                n /= len;
            }
            bytes.push(b'\n');
        }
    }

    pub(crate) fn edit(&mut self, edit: Edit) {
        if let Some(case) = self.vm.frame.firing.clone() {
            self.vm.frame.out.edits.push((case, edit));
        }
    }
}
