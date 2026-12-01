use std::rc::Rc;

use super::{BlockId, Flow, Frame, Key, Kinds, Ssa, Value, Values};
use rule_engine::{Cursor, Cx, Vals};

pub(super) trait Names<'t> {
    fn key(&mut self, key: Key) -> u32;
    fn binding(&mut self, name: u32) -> u32;
    fn bind_name(&mut self, name: u32, binding: u32);
    fn declare(&mut self, node: Cursor<'_>, name: u32) -> u32;
    fn define(&mut self, node: Cursor<'_>, name: u32, value: Value);
    fn lookup_static(&mut self, name: u32) -> Option<Value>;
    fn bound_at(&mut self, name: u32, at: usize) -> Option<u32>;
    fn scope(
        &mut self,
        scope: Cursor<'t>,
        label: Option<u32>,
        hoisted: bool,
        resume: Option<BlockId>,
    );
    fn predeclare(&mut self, scope: Cursor<'t>);
    fn declare_def(&mut self, def: Cursor<'t>);
    fn enter_def(&mut self, def: Cursor<'t>, scoped: Option<Option<u32>>);
    fn bind_import(&mut self, import: Cursor<'t>, shadows: bool, type_only: u32);
    fn inline_module(&mut self, import: Cursor<'t>) -> Option<Cursor<'t>>;
    fn bind_from_def(&mut self, module: Cursor<'t>, name: Cursor<'t>, local: u32) -> bool;
    fn name_block(&mut self, name: u32) -> BlockId;
    fn read_value(&mut self, binding: u32) -> Value;
    fn read_phi(&mut self, name: u32) -> Option<Value>;
    fn lookup(&mut self, name: u32) -> Vec<Value>;
    fn read(&mut self, c: Cursor<'t>) -> Vals;
}

impl<'t> Names<'t> for Cx<'_, 't, Ssa> {
    fn key(&mut self, key: Key) -> u32 {
        if key == Key::Name(0) {
            return 0;
        }
        let keys = &mut self.state().keys;
        let next = keys.len() as u32 + 1;
        *keys.entry(key).or_insert(next)
    }

    fn binding(&mut self, name: u32) -> u32 {
        match self.state().visible.get(&name) {
            Some(&(binding, _)) => binding,
            None => self.key(Key::Name(name)),
        }
    }

    fn bind_name(&mut self, name: u32, binding: u32) {
        let s = self.write();
        let depth = s.scopes.len() - 1;
        let previous = s.visible.insert(name, (binding, depth));
        if previous.is_none_or(|(key, at)| at != depth || s.statics.contains_key(&key)) {
            s.scopes[depth].1.push((name, previous));
        }
    }

    fn declare(&mut self, node: Cursor<'_>, name: u32) -> u32 {
        let k = self.state().k;
        let binding = match node.child_sym(k.declaration) {
            Some(_) => self.binding(name),
            None => self.key(Key::Declaration(self.group_id(node), name)),
        };
        self.bind_name(name, binding);
        binding
    }

    fn define(&mut self, node: Cursor<'_>, name: u32, value: Value) {
        let binding = self.declare(node, name);
        let s = self.write();
        s.graph.write_variable(binding, s.cur, value.clone());
        s.statics.insert(binding, value);
    }

    fn lookup_static(&mut self, name: u32) -> Option<Value> {
        let s = self.state();
        let (binding, depth) = *s.visible.get(&name)?;
        if let Some(value) = s.statics.get(&binding) {
            return Some(value.clone());
        }
        s.scopes[..=depth]
            .iter()
            .rev()
            .flat_map(|(_, undo)| undo.iter().rev())
            .filter(|(n, _)| *n == name)
            .map(|(_, previous)| *previous)
            .take_while(Option::is_some)
            .find_map(|previous| s.statics.get(&previous?.0).cloned())
    }

    fn bound_at(&mut self, name: u32, at: usize) -> Option<u32> {
        let s = self.state();
        let hit = s.scopes[at + 1..]
            .iter()
            .flat_map(|(_, undo)| undo)
            .find_map(|&(n, previous)| (n == name).then_some(previous));
        hit.unwrap_or_else(|| s.visible.get(&name).copied())
            .filter(|&(_, depth)| depth == at)
            .map(|(binding, _)| binding)
    }

    fn scope(
        &mut self,
        scope: Cursor<'t>,
        label: Option<u32>,
        hoisted: bool,
        resume: Option<BlockId>,
    ) {
        let k = self.state().k;
        let label = label.unwrap_or(scope.sym());
        let s = self.write();
        let wildcards = s.wildcards.len();
        s.frames.push(Frame::Scope { wildcards, resume });
        s.scopes.push((label, Vec::new()));
        if hoisted {
            self.predeclare(scope);
        }
        if label == 0 {
            return;
        }
        let boundary = move |n: Cursor<'_>| {
            n.is(k.def) || n.is(k.lambda) || (n.is(k.scope) && n.sym() == label)
        };
        let mut declarations: Vec<_> = scope
            .descendants_pruned(boundary)
            .filter(|n| n.child_sym(k.declaration) == Some(label))
            .collect();
        declarations.sort_by_key(|n| !n.has(k.alias));
        for declaration in declarations {
            let name = declaration
                .child_sym(k.defname)
                .unwrap_or(declaration.sym());
            let key = self.key(Key::Declaration(self.group_id(declaration), name));
            let unbound = self.key(Key::Name(name));
            let s = self.state();
            let depth = s.scopes.len() - 1;
            if s.visible.get(&name).is_some_and(|&(_, at)| at == depth) {
                continue;
            }
            if let Some(owner) = declaration.child_sym(k.alias) {
                let at = s.scopes[..depth]
                    .iter()
                    .rposition(|(l, _)| *l == owner)
                    .unwrap_or(0);
                let bound = self.bound_at(name, at).unwrap_or(unbound);
                self.bind_name(name, bound);
                continue;
            }
            self.bind_name(name, key);
            let s = self.write();
            s.graph.write_variable(key, s.cur, Value::Opaque);
        }
    }

    fn predeclare(&mut self, scope: Cursor<'t>) {
        let k = self.state().k;
        for def in scope
            .children()
            .filter(|d| d.is(k.def) && !d.has(k.declaration))
        {
            self.declare_def(def);
        }
    }

    fn declare_def(&mut self, def: Cursor<'t>) {
        let k = self.state().k;
        let Some(name) = def.child_sym(k.defname) else {
            return;
        };
        let aliases = def.children_of(k.alias).map(|a| a.sym());
        for sym in std::iter::once(name).chain(aliases) {
            let merged = sym == name && def.has(k.impl_block) && !self.lookup(name).is_empty();
            if !merged {
                self.define(def, sym, Value::LocalDef(self.group_id(def)));
            }
        }
    }

    fn enter_def(&mut self, def: Cursor<'t>, scoped: Option<Option<u32>>) {
        let (k, t) = (self.state().k, self.state().t);
        if def.child_sym(k.defname).is_none() {
            return;
        }
        self.declare_def(def);
        let s = self.write();
        let parent = s.cur;
        s.cur = s.graph.add_sealed_successor(parent);
        if let Some(label) = scoped {
            self.scope(def, label, def.has_tag(t.hoisted), Some(parent));
        }
    }

    fn bind_import(&mut self, import: Cursor<'t>, shadows: bool, type_only: u32) {
        let k = self.state().k;
        let id = self.group_id(import);
        if !self.write().bound.insert(id) {
            return;
        }
        let module = self.inline_module(import);
        for name in import.children_of(k.name) {
            let local = name
                .child_sym(k.alias)
                .or(name.child_sym(k.ssa_hint))
                .unwrap_or(name.sym());
            if import.is(k.import_type) || name.has_tag(type_only) {
                let binding = self.declare(name, local);
                let s = self.write();
                s.graph.write_variable(binding, s.cur, Value::Opaque);
                continue;
            }
            if module.is_some_and(|m| self.bind_from_def(m, name, local)) {
                continue;
            }
            if !shadows
                && self
                    .lookup(local)
                    .iter()
                    .any(|v| matches!(v, Value::LocalDef(_)))
            {
                continue;
            }
            if local == self.state().wildcard {
                let id = self.group_id(name);
                Rc::make_mut(&mut self.write().wildcards).push(id);
            }
            self.define(name, local, Value::ImportRef(self.group_id(name)));
            let binding = self.binding(local);
            for alias in [k.alias, k.ssa_hint]
                .into_iter()
                .filter_map(|kind| name.child_sym(kind))
            {
                self.bind_name(alias, binding);
            }
        }
    }

    fn inline_module(&mut self, import: Cursor<'t>) -> Option<Cursor<'t>> {
        let k = self.state().k;
        let syms = &self.symbols().syms;
        let path = import
            .child_sym(k.source_path)
            .map_or("", |p| syms.resolve(p));
        let mut segments = path.split('/').filter(|s| !s.is_empty());
        let Some(first) = segments.next() else {
            return Some(self.host_root());
        };
        let mut module = self
            .lookup(syms.lookup(first))
            .into_iter()
            .find_map(|v| match v {
                Value::LocalDef(d) => Some(self.group_at(d)),
                _ => None,
            })?;
        for segment in segments {
            module = child_def(k, module, syms.lookup(segment))?;
        }
        Some(module)
    }

    fn bind_from_def(&mut self, module: Cursor<'t>, name: Cursor<'t>, local: u32) -> bool {
        let k = self.state().k;
        let targets: Vec<(u32, u32)> = match name.sym() == self.state().wildcard {
            true => module
                .children()
                .filter(|d| d.is(k.def))
                .filter_map(|d| Some((d.child_sym(k.defname)?, self.group_id(d))))
                .collect(),
            false => child_def(k, module, name.sym())
                .map(|d| (local, self.group_id(d)))
                .into_iter()
                .collect(),
        };
        let id = self.group_id(name);
        for &(bind_as, def) in &targets {
            self.define(name, bind_as, Value::LocalDef(def));
            let s = self.state();
            if !s.loops.is_empty() {
                let positions = s.assigned.entry(bind_as).or_default();
                if let Err(at) = positions.binary_search(&id) {
                    positions.insert(at, id);
                }
            }
        }
        !targets.is_empty()
    }

    // The preheader of the innermost loop that never assigns the name keeps reads off unfinished phis.
    fn name_block(&mut self, name: u32) -> BlockId {
        let s = self.state();
        let assigned = s.assigned.get(&name).map_or(&[][..], Vec::as_slice);
        let inner = s.loops.partition_point(|&(_, start, end)| {
            let first = assigned.partition_point(|&at| at < start);
            assigned.get(first).is_some_and(|&at| at < end)
        });
        s.loops
            .get(inner)
            .map_or(s.cur, |&(preheader, ..)| preheader)
    }

    fn read_value(&mut self, binding: u32) -> Value {
        let s = self.state();
        match s.graph.read_variable_internal(binding, s.cur) {
            Value::Undefined => Value::Opaque,
            value => value,
        }
    }

    fn read_phi(&mut self, name: u32) -> Option<Value> {
        let binding = self.binding(name);
        let block = self.name_block(name);
        let value = self.state().graph.read_variable_internal(binding, block);
        matches!(value, Value::Phi(_)).then_some(value)
    }

    fn lookup(&mut self, name: u32) -> Vec<Value> {
        let binding = self.binding(name);
        for block in [self.name_block(name), BlockId(0)] {
            let found = self.state().graph.read_variable(binding, block);
            if !found.is_empty() {
                return found;
            }
        }
        Vec::new()
    }

    fn read(&mut self, c: Cursor<'t>) -> Vals {
        let k = self.state().k;
        if c.has(k.qualifier) {
            let found = self.lookup_static(c.sym());
            return self.vals(found.as_slice());
        }
        if let Some(slot) = self.field_slot(c) {
            let value = self.read_value(slot);
            let found = self.state().graph.resolve_value(&value);
            return self.vals(&found);
        }
        if c.is(k.member) {
            return Vals::new();
        }
        let found = self.lookup(c.sym());
        self.vals(&found)
    }
}

fn child_def(k: Kinds, module: Cursor<'_>, name: u32) -> Option<Cursor<'_>> {
    module
        .children()
        .find(|d| d.is(k.def) && d.child_sym(k.defname) == Some(name))
}
