use super::{BlockId, Build, Frame, Key, Kinds, Read, Value};
use tree_vm_next::tree::Node;
use tree_vm_next::val::{intern, resolve};

impl<'t> Build<'t> {
    pub(super) fn key(&mut self, key: Key) -> u32 {
        if key == Key::Name(0) {
            return 0;
        }
        let next = self.keys.len() as u32 + 1;
        *self.keys.entry(key).or_insert(next)
    }

    pub(super) fn binding(&mut self, name: u32) -> u32 {
        match self.visible.get(&name) {
            Some(&(binding, _)) => binding,
            None => self.key(Key::Name(name)),
        }
    }

    pub(super) fn bind_name(&mut self, name: u32, binding: u32) {
        let depth = self.scopes.len() - 1;
        let previous = self.visible.insert(name, (binding, depth));
        if previous.is_none_or(|(key, at)| at != depth || self.statics.contains_key(&key)) {
            self.scopes[depth].1.push((name, previous));
        }
    }

    fn declare(&mut self, node: Node<'_>, name: u32) -> u32 {
        let k = self.k;
        let binding = match node.child_sym(k.declaration) {
            Some(_) => self.binding(name),
            None => self.key(Key::Declaration(self.id(node), name)),
        };
        self.bind_name(name, binding);
        binding
    }

    fn define(&mut self, node: Node<'_>, name: u32, value: Value) {
        let binding = self.declare(node, name);
        self.graph.write(binding, self.cur, value);
        self.statics.insert(binding, value);
    }

    fn lookup_static(&self, name: u32) -> Option<Value> {
        let &(binding, depth) = self.visible.get(&name)?;
        if let Some(&value) = self.statics.get(&binding) {
            return Some(value);
        }
        self.scopes[..=depth]
            .iter()
            .rev()
            .flat_map(|(_, undo)| undo.iter().rev())
            .filter(|(n, _)| *n == name)
            .map(|(_, previous)| *previous)
            .take_while(Option::is_some)
            .find_map(|previous| self.statics.get(&previous?.0).copied())
    }

    fn bound_at(&self, name: u32, at: usize) -> Option<u32> {
        let hit = self.scopes[at + 1..]
            .iter()
            .flat_map(|(_, undo)| undo)
            .find_map(|&(n, previous)| (n == name).then_some(previous));
        hit.unwrap_or_else(|| self.visible.get(&name).copied())
            .filter(|&(_, depth)| depth == at)
            .map(|(binding, _)| binding)
    }

    pub(super) fn scope(
        &mut self,
        scope: Node<'t>,
        label: Option<u32>,
        hoisted: bool,
        resume: Option<BlockId>,
    ) {
        let k = self.k;
        let label = label.unwrap_or(scope.sym());
        let wildcards = self.wildcards.len();
        self.frames.push(Frame::Scope { wildcards, resume });
        self.scopes.push((label, Vec::new()));
        if hoisted {
            self.predeclare(scope);
        }
        if label == 0 {
            return;
        }
        let boundary =
            move |n: Node<'_>| n.is(k.def) || n.is(k.lambda) || (n.is(k.scope) && n.sym() == label);
        let mut declarations: Vec<_> = scope
            .preorder(|n| !boundary(n))
            .into_iter()
            .skip(1)
            .filter(|n| n.child_sym(k.declaration) == Some(label))
            .collect();
        declarations.sort_by_key(|n| !n.has(k.alias));
        for declaration in declarations {
            let name = declaration
                .child_sym(k.defname)
                .unwrap_or(declaration.sym());
            let id = self.id(declaration);
            let key = self.key(Key::Declaration(id, name));
            let unbound = self.key(Key::Name(name));
            let depth = self.scopes.len() - 1;
            if self.visible.get(&name).is_some_and(|&(_, at)| at == depth) {
                continue;
            }
            if let Some(owner) = declaration.child_sym(k.alias) {
                let at = self.scopes[..depth]
                    .iter()
                    .rposition(|(l, _)| *l == owner)
                    .unwrap_or(0);
                let bound = self.bound_at(name, at).unwrap_or(unbound);
                self.bind_name(name, bound);
                continue;
            }
            self.bind_name(name, key);
            self.graph.write(key, self.cur, Value::Opaque(id));
        }
    }

    pub(super) fn predeclare(&mut self, scope: Node<'t>) {
        let k = self.k;
        for def in scope
            .children()
            .filter(|d| d.is(k.def) && !d.has(k.declaration))
        {
            self.declare_def(def);
        }
    }

    fn declare_def(&mut self, def: Node<'t>) {
        let k = self.k;
        let Some(name) = def.child_sym(k.defname) else {
            return;
        };
        let aliases = def.children_of(k.alias).map(|a| a.sym());
        for sym in std::iter::once(name).chain(aliases) {
            let merged = sym == name && def.has(k.impl_block) && !self.lookup(name).is_empty();
            if !merged {
                self.define(def, sym, Value::Of(self.id(def)));
            }
        }
    }

    pub(super) fn enter_def(&mut self, def: Node<'t>, scoped: Option<Option<u32>>) {
        let (k, t) = (self.k, self.t);
        if def.child_sym(k.defname).is_none() {
            return;
        }
        self.declare_def(def);
        let parent = self.cur;
        self.cur = self.graph.block([parent]);
        if let Some(label) = scoped {
            self.scope(def, label, def.has_tag(t.hoisted), Some(parent));
        }
    }

    pub(super) fn bind_import(&mut self, import: Node<'t>, shadows: bool, type_only: u32) {
        let k = self.k;
        if !self.bound.insert(self.id(import)) {
            return;
        }
        let module = self.inline_module(import);
        for name in import.children_of(k.name) {
            let id = self.id(name);
            let local = name
                .child_sym(k.alias)
                .or(name.child_sym(k.ssa_hint))
                .unwrap_or(name.sym());
            if import.is(k.import_type) || name.has_tag(type_only) {
                let binding = self.declare(name, local);
                self.graph.write(binding, self.cur, Value::Opaque(id));
                continue;
            }
            if module.is_some_and(|m| self.bind_from_def(m, name, local)) {
                continue;
            }
            if !shadows && !self.lookup(local).is_empty() {
                continue;
            }
            if local == self.wildcard {
                self.chained
                    .extend(self.wildcards.last().map(|&last| (id, last)));
                self.wildcards.push(id);
            }
            let value = self.joined_import(local, Value::Of(id));
            self.define(name, local, value);
            let binding = self.binding(local);
            for alias in [k.alias, k.ssa_hint]
                .into_iter()
                .filter_map(|kind| name.child_sym(kind))
            {
                self.bind_name(alias, binding);
            }
        }
    }

    fn joined_import(&mut self, local: u32, value: Value) -> Value {
        let k = self.k;
        let depth = self.scopes.len() - 1;
        let Some(&(binding, at)) = self.visible.get(&local) else {
            return value;
        };
        let prior = self.lookup(local);
        let joins = |n: Node<'t>| n.is(k.name) || (n.is(k.def) && n.has(k.impl_block));
        if at != depth || prior.is_empty() || !prior.iter().all(|&n| joins(self.at(n))) {
            return value;
        }
        let prior = self.graph.read(binding, self.cur);
        self.graph.phi([prior, value])
    }

    fn inline_module(&mut self, import: Node<'t>) -> Option<Node<'t>> {
        let k = self.k;
        let path = import.child_sym(k.source_path).map_or("", resolve);
        let mut segments = path.split('/').filter(|s| !s.is_empty());
        let Some(first) = segments.next() else {
            return Some(self.root.at(self.root.tree.root));
        };
        let mut module = (self.lookup(intern(first)).into_iter())
            .map(|n| self.at(n))
            .find(|n| n.is(k.def))?;
        for segment in segments {
            module = child_def(k, module, intern(segment))?;
        }
        Some(module)
    }

    fn bind_from_def(&mut self, module: Node<'t>, name: Node<'t>, local: u32) -> bool {
        let k = self.k;
        let targets: Vec<(u32, u32)> = match name.sym() == self.wildcard {
            true => module
                .children()
                .filter(|d| d.is(k.def))
                .filter_map(|d| Some((d.child_sym(k.defname)?, self.id(d))))
                .collect(),
            false => child_def(k, module, name.sym())
                .map(|d| (local, self.id(d)))
                .into_iter()
                .collect(),
        };
        for &(bind_as, def) in &targets {
            self.define(name, bind_as, Value::Of(def));
        }
        !targets.is_empty()
    }

    pub(super) fn read_value(&mut self, binding: u32, at: u32) -> Value {
        match self.graph.read(binding, self.cur) {
            Value::Undefined => Value::Opaque(at),
            value => value,
        }
    }

    fn name_read(&mut self, name: u32) -> Read {
        let binding = self.binding(name);
        [self.cur, BlockId(0)]
            .into_iter()
            .map(|block| self.graph.read(binding, block))
            .collect()
    }

    /// The nodes whose values `name` holds here, every join opened.
    fn lookup(&mut self, name: u32) -> Vec<u32> {
        let read = self.name_read(name);
        let found = (read.iter())
            .map(|&v| self.graph.leaves(v, |_| false))
            .find(|l| !l.is_empty())
            .unwrap_or_default();
        (found.into_iter())
            .filter_map(|v| match v {
                Value::Of(n) => Some(n),
                _ => None,
            })
            .collect()
    }

    pub(super) fn read(&mut self, c: Node<'t>) -> Read {
        let k = self.k;
        if c.has(k.qualifier) {
            return self.lookup_static(c.sym()).into_iter().collect();
        }
        let callee = c.parent().filter(|p| c.is(k.ivar) && p.is(k.callee));
        if let Some(slot) = self.field_slot(callee.unwrap_or(c)) {
            let at = self.id(c);
            return [self.read_value(slot, at)].into_iter().collect();
        }
        if c.is(k.member) || callee.is_some() {
            return Read::new();
        }
        if !self.visible.contains_key(&c.sym()) {
            self.unbound.insert(self.id(c));
        }
        self.name_read(c.sym())
    }
}

fn child_def(k: Kinds, module: Node<'_>, name: u32) -> Option<Node<'_>> {
    module
        .children()
        .find(|d| d.is(k.def) && d.child_sym(k.defname) == Some(name))
}
