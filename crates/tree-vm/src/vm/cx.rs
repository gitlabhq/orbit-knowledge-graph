use std::marker::PhantomData;

use crate::base::id::Id;
use std::sync::Arc;

use crate::exec::res::{Entries, Of};
use crate::plan::IndexRule;
use crate::program::Cache;
use crate::program::Scratch;
use crate::program::expr::{Expr, Lambda};
use crate::program::host::{Access, Arg, Entry, Registration, Static};
use crate::sentinel::{Axis, Stop};
use crate::tree::EdgeKind;
use crate::tree::edit::Edit;
use crate::tree::value::{Loc, Vals};
use crate::tree::{Edge, GroupIds, Node, Vocab};
use crate::vm::{Site, Vm};

pub trait Module: Sized + 'static {
    const NAME: &'static str;
    fn functions() -> &'static [Function<Self>];
    const KINDS: &'static [&'static str] = &[];
    const TAGS: &'static [&'static str] = &[];
}

pub type Call<M> = for<'r, 't> fn(&mut Cx<'r, 't, M>, &[Vals]) -> Vals;

pub struct Function<M: Module> {
    pub name: &'static str,
    pub sig: &'static [Arg],
    pub reads: &'static [Access],
    pub writes: &'static [Access],
    pub call: Call<M>,
}

pub(crate) type Invoke = for<'t> fn(&mut Vm<'t>, u8, u16, &[Vals], Site<'t>, &mut [Vals]) -> Vals;

pub(crate) fn register<M: Module>() -> (Registration, Invoke) {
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
    };
    let invoke: Invoke = |vm, slot, index, args, site, env| {
        (M::functions()[usize::from(index)].call)(&mut Cx::new(vm, slot, site, env), args)
    };
    (registration, invoke)
}

/// A native's only door to the tree: the VM context and the module's slot.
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

    pub(crate) fn fits(&mut self, ix: u32, at: Loc) -> bool {
        let vm = &mut *self.vm;
        let rules = &vm.view.engine.image.plan.indexes[ix as usize];
        let mut w = Scratch::new(
            rules
                .iter()
                .map(|r| r.pattern.slots.len())
                .max()
                .unwrap_or(1),
        );
        let c = vm.cursor(at);
        let kind = |r: &&IndexRule| r.pattern.kinds.iter().any(|&k| k == 0 || k == c.kind());
        rules
            .iter()
            .filter(kind)
            .any(|r| vm.matches(&mut w, &r.pattern, c, &[]))
    }

    pub(crate) fn indexed(&mut self, of: Of, ix: u32) -> Option<Arc<Entries>> {
        let of = match of {
            Of::Set(set) => Of::Set(self.vm.bound(set)),
            of => of,
        };
        self.vm.entries(of, ix)
    }

    pub(crate) fn follow(&mut self, kind: EdgeKind, key: Option<u8>, at: Loc) -> Vec<Loc> {
        self.vm.follow(kind, key, at).collect()
    }

    pub(crate) fn by_value(
        &mut self,
        slot: usize,
        kind: EdgeKind,
        at: Loc,
        value: u32,
    ) -> &'t [Loc] {
        self.vm.by_value(slot, kind, at, value)
    }

    pub(crate) fn scope(&mut self, at: Loc) -> Option<Loc> {
        self.vm.scope(at)
    }

    pub(crate) fn sees(&self, at: Loc) -> bool {
        self.vm.sees(at)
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

    /// Emits an edge from `from` to `to`, read back by later phases.
    pub fn link(&mut self, kind: EdgeKind, from: Loc, to: Loc) {
        self.emit_edge(Edge::new(from.ti, from.node, to.ti, to.node, kind));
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
