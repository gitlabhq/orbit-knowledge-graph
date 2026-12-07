use std::marker::PhantomData;

use crate::base::id::Id;
use crate::exec::res::{Of, WHOLE};
use crate::exec::store::{Read, add};
use crate::plan::IndexRule;
use crate::program::Cache;
use crate::program::Scratch;
use crate::program::expr::{Expr, Lambda};
use crate::program::host::{Access, Arg, Entry, Registration, Static};
use crate::program::host::{SETS, UNDER};
use crate::sentinel::{Axis, Stop};
use crate::tree::edit::Edit;
use crate::tree::value::{Distinct, Loc, Val, Vals};
use crate::tree::{Edge, GroupIds, Node, Vocab};
use crate::tree::{split, tree_id};
use crate::vm::{Site, Vm};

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
    pub call: Call<M>,
}

type Invoke = for<'t> fn(&mut Vm<'t>, u8, u16, &[Vals], Site<'t>, &mut [Vals]) -> Vals;

/// A module's entry points, monomorphized once at registration.
pub(crate) struct Hooks {
    pub(crate) invoke: Invoke,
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
            cache: Cache::On,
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
        invoke: |vm, slot, index, args, site, env| {
            (M::functions()[usize::from(index)].call)(&mut Cx::new(vm, slot, site, env), args)
        },
        finish: |vm, slot| M::finish(&mut Cx::new(vm, slot, Site::NONE, &mut [])),
    };
    (registration, hooks)
}

/// A native's only door to the tree and its state: the VM context and the module's slot.
pub struct Cx<'r, 't, M: Module> {
    pub(crate) vm: &'r mut Vm<'t>,
    slot: u8,
    site: Site<'t>,
    env: &'r mut [Vals],
    module: PhantomData<fn() -> M>,
}

impl<'r, 't, M: Module> Cx<'r, 't, M> {
    fn new(vm: &'r mut Vm<'t>, slot: u8, site: Site<'t>, env: &'r mut [Vals]) -> Self {
        Self {
            vm,
            slot,
            site,
            env,
            module: PhantomData,
        }
    }

    pub fn statics(&self) -> &'t [Static] {
        &self.vm.view.engine.image.runtime.sites[self.site.id as usize]
    }

    fn lambda(&self, at: usize) -> Option<&'t Lambda> {
        match self.site.args.get(at) {
            Some(Expr::Lambda(id)) => {
                Some(&self.vm.view.engine.image.runtime.lambdas[*id as usize])
            }
            _ => None,
        }
    }

    pub fn given(&self, at: usize) -> bool {
        self.lambda(at).is_some()
    }

    pub fn takes(&self, at: usize) -> bool {
        self.lambda(at).is_some_and(|l| l.param.is_some())
    }

    pub fn apply(&mut self, at: usize, arg: Vals) -> Vals {
        let Some(lambda) = self.lambda(at) else {
            return Vals::new();
        };
        let Some(param) = lambda.param.map(usize::from) else {
            return self.vm.value(&lambda.body, self.env);
        };
        let saved = std::mem::replace(&mut self.env[param], arg);
        let found = self.vm.value(&lambda.body, self.env);
        self.env[param] = saved;
        found
    }

    pub(crate) fn regexes(&self) -> &'t [regex::Regex] {
        &self.vm.view.engine.image.runtime.regexes
    }

    pub(crate) fn matches(&mut self, set: &Vals, ix: u32, keep: bool) -> Vals {
        let vm = &mut *self.vm;
        let rules = &vm.view.engine.image.plan.indexes[ix as usize];
        let mut w = Scratch::new(
            rules
                .iter()
                .map(|r| r.pattern.slots.len())
                .max()
                .unwrap_or(1),
        );
        let mut out = Distinct::default();
        for &v in set {
            let Some(at) = v.loc() else { continue };
            if !vm.view.meter.tick() {
                return Vals::new();
            }
            let c = vm.cursor(at);
            let fits = |r: &&IndexRule| r.pattern.kinds.iter().any(|&k| k == 0 || k == c.kind());
            if rules
                .iter()
                .filter(fits)
                .any(|r| vm.matches(&mut w, &r.pattern, c, &[]))
                == keep
            {
                out.push(v);
            }
        }
        out.into_vals()
    }

    pub(crate) fn lookup(
        &mut self,
        region: u32,
        ix: u32,
        from: &[Loc],
        keys: &[u32],
        stop: Option<u32>,
    ) -> Vals {
        let mut out = Distinct::default();
        if let Some(set) = region.checked_sub(SETS) {
            let set = self.vm.bound(set);
            let Some(entries) = self.vm.entries(Of::Set(set), ix) else {
                return Vals::new();
            };
            for &key in keys {
                for &found in self.each(entries.get(&(WHOLE, key)).into_iter().flatten()) {
                    if self.vm.sees(found) {
                        out.push(Val::Node(found));
                    }
                }
            }
            return out.into_vals();
        }
        let whole = region == UNDER;
        for &at in from {
            let s = split(at.ti).0;
            let Some(entries) = self.vm.entries(Of::Slot(s), ix) else {
                break;
            };
            let anchor = if whole { WHOLE } else { at };
            let root = at.ti == tree_id(s, 0) && at.node == Id::new(0);
            for &key in keys {
                for &loc in self.each(entries.get(&(anchor, key)).into_iter().flatten()) {
                    let between: Vals = (self.jump(loc).ancestors())
                        .map(Loc::from)
                        .take_while(|&a| a != at)
                        .map(Val::Node)
                        .collect();
                    let under =
                        !whole || root || between.len() < self.jump(loc).ancestors().count();
                    let open = stop.is_none_or(|ix| self.matches(&between, ix, true).is_empty());
                    if under && open {
                        out.push(Val::Node(loc));
                    }
                }
            }
        }
        out.into_vals()
    }

    pub fn killed(&self) -> bool {
        self.vm.view.meter.killed()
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
            vm.view.store.drop_now(&[used]);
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

    pub(crate) fn emit(&mut self, text: &Vals) {
        for &v in text {
            if let Some(sym) = self.vm.text(v) {
                let text = self.vocab().text(sym);
                self.vm
                    .frame
                    .out
                    .effects
                    .bytes
                    .extend_from_slice(text.as_bytes());
            }
        }
    }

    pub(crate) fn edit(&mut self, edit: Edit) {
        if let Some(case) = self.vm.frame.firing.clone() {
            self.vm.frame.out.edits.push((case, edit));
        }
    }
}
