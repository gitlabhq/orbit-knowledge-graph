use std::collections::hash_map::Entry;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::{SmallVec, smallvec};

use super::{Build, Key, Kinds, Value};
use tree_vm::Node;

type Fields = FxHashMap<u32, u32>;

fn member_of(k: Kinds, node: Node<'_>) -> Option<Node<'_>> {
    Some(node)
        .filter(|n| n.is(k.member) || (n.is(k.phi) && n.has(k.object)))
        .or_else(|| node.child(k.member))
        .or_else(|| node.child(k.ivar))
}

fn object_of(k: Kinds, member: Node<'_>) -> Option<Node<'_>> {
    member.child(k.object).filter(|o| !o.has(k.qualifier))
}

impl<'t> Build<'_, '_, 't> {
    fn member_binding(&mut self, node: Node<'_>) -> Option<(u32, u32)> {
        let k = self.k;
        let member = member_of(k, node)?;
        let root = self.object_binding(object_of(k, member)?);
        let tracked = root != 0 && !self.statics.contains_key(&root);
        tracked.then_some((root, member.sym()))
    }

    fn object_binding(&mut self, object: Node<'_>) -> u32 {
        let k = self.k;
        let mut path = SmallVec::<[(u32, u32); 4]>::new();
        let mut at = object;
        let mut root = loop {
            if at.sym() != 0 {
                break self.binding(at.sym());
            }
            let id = self.ids.id(at);
            if let Some(&known) = self.chains.get(&id) {
                break known;
            }
            let Some((inner, below)) = member_of(k, at).and_then(|m| Some((m, object_of(k, m)?)))
            else {
                break 0;
            };
            path.push((id, inner.sym()));
            at = below;
        };
        while let Some((node, field)) = path.pop() {
            root = match root == 0 || self.statics.contains_key(&root) {
                true => 0,
                false => (self.fields.get(&root))
                    .and_then(|f| f.get(&field))
                    .copied()
                    .unwrap_or(0),
            };
            self.chains.insert(node, root);
        }
        root
    }

    pub(super) fn field_slot(&mut self, node: Node<'_>) -> Option<u32> {
        let (root, field) = self.member_binding(node)?;
        self.fields.get(&root)?.get(&field).copied()
    }

    pub(super) fn target(&mut self, c: Node<'t>) -> Option<u32> {
        let k = self.k;
        let field = self.member_binding(c).map(|(root, field)| {
            let key = self.key(Key::Field(root, field));
            *self
                .fields
                .entry(root)
                .or_default()
                .entry(field)
                .or_insert(key)
        });
        let declares = c.has(k.declaration) && c.child_sym(k.declaration).is_none();
        let lhs = match (declares || c.has(k.qualifier), field) {
            (true, _) => self.key(Key::Declaration(self.id(c), c.sym())),
            (false, Some(field)) => field,
            (false, None) => self.binding(c.sym()),
        };
        (lhs != 0 && !(c.has(k.ivar) && field.is_none())).then_some(lhs)
    }

    pub(super) fn bind(&mut self, target: Node<'t>, values: &[Value], from: Option<Node<'t>>) {
        let k = self.k;
        let Some(lhs) = self.target(target) else {
            return;
        };
        if !values.is_empty() && self.graph.has(lhs, self.cur) {
            self.cur = self.graph.block([self.cur]);
        }
        match values {
            [] => {}
            [value] => self.graph.write(lhs, self.cur, *value),
            _ => {
                let phi = self.graph.phi(values.iter().copied());
                self.graph.write(lhs, self.cur, phi);
            }
        }
        if target.has(k.qualifier)
            && let [value] = values
        {
            self.statics.insert(lhs, *value);
        }
        if let Some(from) = from {
            self.bind_fields(lhs, from);
        }
        let declares = target.has(k.declaration) && target.child_sym(k.declaration).is_none();
        if declares || target.has(k.qualifier) {
            self.bind_name(target.sym(), lhs);
        }
    }

    fn bind_fields(&mut self, lhs: u32, from: Node<'t>) {
        let k = self.k;
        let at = self.id(from);
        let sources: Fields = if from.is(k.obj) || from.is(k.args) {
            from.children_of(k.config_field)
                .map(|field| {
                    let source = field
                        .child_sym(k.binding)
                        .or_else(|| field.child_sym(k.rhs));
                    (field.sym(), self.binding(source.unwrap_or(0)))
                })
                .collect()
        } else {
            let source = match self.field_slot(from) {
                Some(slot) => slot,
                None if from.children().next().is_none() => self.binding(from.sym()),
                None => 0,
            };
            if source != lhs
                && self.reaches(source, lhs)
                && let Some(shared) = self.fields.get(&source).cloned()
            {
                self.fields.insert(lhs, shared);
                return;
            }
            self.fields.get(&source).cloned().unwrap_or_default()
        };
        let mut copies: SmallVec<[(u32, Fields); 4]> = smallvec![(lhs, sources)];
        let mut field_updates = SmallVec::<[(u32, Fields); 4]>::new();
        let mut value_updates = SmallVec::<[(u32, Value); 8]>::new();
        let mut copied = FxHashMap::default();
        let mut reset = FxHashSet::default();
        let mut aliases = SmallVec::<[(u32, u32); 4]>::new();
        while let Some((target, sources)) = copies.pop() {
            if !self.cx.tick() {
                return;
            }
            if sources.is_empty() && !self.fields.contains_key(&target) {
                continue;
            }
            let mut fields = self.fields.get(&target).cloned().unwrap_or_default();
            for &field in sources.keys() {
                if let Entry::Vacant(slot) = fields.entry(field) {
                    slot.insert(self.key(Key::Field(target, field)));
                }
            }
            for (&field, &slot) in &fields {
                let source = sources.get(&field).copied().unwrap_or(0);
                if slot == source {
                    continue;
                }
                value_updates.push((slot, self.read_value(source, at)));
                if source == 0 {
                    if self.fields.contains_key(&slot) && reset.insert(slot) {
                        copies.push((slot, Fields::default()));
                    }
                } else if self.fields.contains_key(&source) || self.fields.contains_key(&slot) {
                    match copied.entry(source) {
                        Entry::Occupied(first) => aliases.push((slot, *first.get())),
                        Entry::Vacant(entry) => {
                            entry.insert(slot);
                            let copy = self.fields.get(&source).cloned().unwrap_or_default();
                            copies.push((slot, copy));
                        }
                    }
                }
            }
            field_updates.push((target, fields));
        }
        self.fields.extend(field_updates);
        for (target, first) in aliases {
            if target != first
                && let Some(shared) = self.fields.get(&first).cloned()
            {
                self.fields.insert(target, shared);
            }
        }
        for (target, value) in value_updates {
            self.graph.write(target, self.cur, value);
        }
    }

    fn reaches(&self, from: u32, to: u32) -> bool {
        let mut seen = FxHashSet::default();
        let mut stack = vec![from];
        while let Some(binding) = stack.pop() {
            if binding == to {
                return true;
            }
            if seen.insert(binding) {
                stack.extend(
                    self.fields
                        .get(&binding)
                        .into_iter()
                        .flat_map(|f| f.values()),
                );
            }
        }
        false
    }
}
