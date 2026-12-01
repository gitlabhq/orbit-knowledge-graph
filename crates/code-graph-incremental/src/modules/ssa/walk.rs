//! Builds a tree's SSA in one walk over its canonical shapes, on the first
//! query, and records what each reference sees. The shapes carry the
//! meaning: imports bind names, named defs open scopes, bindings write their
//! right-hand side after visiting it, branches fork and join, loops get
//! headers, and a call whose callee is assigned later waits for the walk's end.

use smallvec::SmallVec;

use super::{Flow, Names, Ssa, Values};
use rule_engine::{Cursor, Cx, Val, Vals, one};

/// What runs when the walk leaves a node, or between a node's first child
/// group and the rest.
pub(super) enum Act {
    Leave,
    Fork(Option<u32>),
    LoopHeader(u32),
    Bind {
        target: u32,
        values: Option<u32>,
        from: Option<u32>,
    },
    Arm(u32),
}

pub(super) enum Step {
    Visit(u32),
    Do(Act),
}

pub(super) trait Walk<'t> {
    fn walked(&mut self);
    fn act(&mut self, act: Act);
    fn def_at(&mut self, name: &str, node: u32) -> Vals;
    fn record(&mut self, c: Cursor<'t>);
    fn visit(&mut self, c: Cursor<'t>, stack: &mut Vec<Step>);
    fn deferrable(&mut self, call: Cursor<'t>) -> bool;
    fn binding_order(
        &mut self,
        c: Cursor<'t>,
        exits: &mut SmallVec<[Act; 2]>,
    ) -> Option<Vec<Vec<u32>>>;
}

impl<'t> Walk<'t> for Cx<'_, 't, Ssa> {
    /// Walks the tree once; later reads answer from what it recorded.
    fn walked(&mut self) {
        if self.state().walked || self.state().walking {
            return;
        }
        self.write().walking = true;
        let k = self.state().k;
        let root = self.host_root();
        let mut stack: Vec<Step> = root
            .children_rev()
            .map(|c| Step::Visit(self.group_id(c)))
            .collect();
        while let Some(step) = stack.pop() {
            let chain = matches!(step, Step::Visit(n) if {
                let c = self.group_at(n);
                c.is(k.member) || c.is(k.object)
            });
            if !chain && !self.state().chains.is_empty() {
                self.state().chains.clear();
            }
            match step {
                Step::Visit(node) => self.visit(self.group_at(node), &mut stack),
                Step::Do(act) => self.act(act),
            }
        }
        let s = self.write();
        s.graph.seal_remaining();
        s.graph.remove_redundant_phi_sccs();
        let pending: Vec<u32> = s.pending.keys().copied().collect();
        for call in pending {
            let found = self.deferred(self.group_at(call));
            self.write().late.insert(call, found);
        }
        let s = self.write();
        s.chains.clear();
        s.walking = false;
        s.walked = true;
    }

    fn act(&mut self, act: Act) {
        match act {
            Act::Leave => self.leave(),
            Act::Fork(sink) => self.fork(sink.map(|n| self.group_at(n))),
            Act::LoopHeader(node) => self.loop_header(self.group_at(node)),
            Act::Bind {
                target,
                values,
                from,
            } => {
                let values = match values {
                    Some(node) => self.def_at("value_of", node),
                    None => Vals::new(),
                };
                let from =
                    from.and_then(|n| self.def_at("source", n).first().and_then(|v| v.loc()));
                self.bind(self.group_at(target), &values, from.map(|l| self.jump(l)));
            }
            Act::Arm(arm) => {
                if !self.def_at("valued", arm).is_empty() {
                    let values = self.def_at("value_of", arm);
                    let from = self.def_at("source", arm).first().and_then(|v| v.loc());
                    self.yields(&values, from.map(|l| self.jump(l)));
                }
                self.join();
            }
        }
    }

    fn def_at(&mut self, name: &str, node: u32) -> Vals {
        let at = Val::Node(self.group_loc(node));
        self.def(name, &[one(at)])
    }

    fn record(&mut self, c: Cursor<'t>) {
        let (k, id) = (self.state().k, self.group_id(c));
        if c.sym_opt().is_some() && !self.state().read_outside.contains(&id) {
            let found = self.read(c);
            self.write().seen.insert(id, found);
        }
        if c.is(k.call) || c.is(k.decorator) {
            let wildcards = std::rc::Rc::clone(&self.state().wildcards);
            self.write().wild_at.insert(id, wildcards);
        }
    }

    fn visit(&mut self, c: Cursor<'t>, stack: &mut Vec<Step>) {
        let (k, t) = (self.state().k, self.state().t);
        self.record(c);
        let mut exits: SmallVec<[Act; 2]> = SmallVec::new();
        let mut children: Option<Vec<Vec<u32>>> = None;
        let mut between: Option<Act> = None;
        let nodes = {
            let ids = self.group_ids();
            move |it: &mut dyn Iterator<Item = Cursor<'t>>| {
                it.map(|n| ids.id(n)).collect::<Vec<_>>()
            }
        };
        let named = c.is(k.def) && c.child_sym(k.defname).is_some();

        if c.is(k.import) || c.is(k.import_type) {
            self.bind_import(c, !c.has_tag(t.weak), t.type_only);
            return;
        }
        if named {
            for s in c.children().filter(|s| s.is(k.supertype)) {
                for i in s
                    .children()
                    .filter(|i| i.is(k.import) || i.is(k.import_type))
                {
                    self.bind_import(i, !i.has_tag(t.weak), t.type_only);
                }
            }
        }
        if c.is(k.call) {
            for i in c
                .children()
                .filter(|i| i.is(k.import) || i.is(k.import_type))
            {
                self.bind_import(i, !i.has_tag(t.weak), t.type_only);
            }
        }
        if named {
            for outer in c
                .children()
                .filter(|o| o.is(k.supertype) || o.has_tag(t.outer))
            {
                for n in std::iter::once(outer).chain(outer.descendants()) {
                    self.record(n);
                    let id = self.group_id(n);
                    self.write().read_outside.insert(id);
                }
            }
            let scoped = c.has_tag(t.scoped);
            self.enter_def(c, scoped.then(|| c.tag(t.scoped)));
            if scoped {
                exits.push(Act::Leave);
            } else {
                let decorators = nodes(&mut c.children().filter(|d| d.is(k.decorator)));
                children = Some(vec![decorators]);
            }
        } else if c.is(k.def) {
            children = Some(Vec::new());
        }
        if c.is(k.decorator)
            && !c
                .parent()
                .is_some_and(|p| p.is(k.def) && p.has_tag(t.scoped))
        {
            children = Some(Vec::new());
        }
        if c.is(k.call) && !c.has_tag(t.implicit_self) && self.deferrable(c) {
            self.defer(c);
        }
        if c.is(k.binding) {
            if let Some(steer) = self.binding_order(c, &mut exits) {
                children = Some(steer);
            }
        }
        if c.is(k.scope) {
            self.scope(c, c.tag(t.scoped), c.has_tag(t.hoisted), None);
            exits.push(Act::Leave);
        }
        if c.is(k.lambda) {
            self.fork(None);
            exits.push(Act::Leave);
        }
        if c.is(k.ssa_branch) {
            let arms: Vec<u32> = nodes(&mut c.children().filter(|a| a.is(k.ssa_arm)));
            if !arms.is_empty() {
                let parent = c.parent();
                let sink = match parent {
                    Some(p) if p.is(k.rhs) => p
                        .parent()
                        .filter(|b| b.is(k.binding))
                        .map(|b| self.group_id(b)),
                    Some(p) if p.is(k.ssa_arm) && p.children().all(|n| n.is(k.ssa_branch)) => {
                        Some(self.group_id(c))
                    }
                    _ => None,
                };
                let conds = nodes(&mut c.children().filter(|n| !n.is(k.ssa_arm)));
                children = Some(vec![conds, vec![arms[0]], arms[1..].to_vec()]);
                between = Some(Act::Fork(sink));
                exits.push(Act::Leave);
            }
        }
        if c.is(k.ssa_arm) && c.parent().is_some_and(|p| p.is(k.ssa_branch)) {
            exits.push(Act::Arm(self.group_id(c)));
        }
        if c.is(k.ssa_loop) {
            let lifted = c.children().find(|b| {
                b.is(k.binding) && b.has(k.declaration) && !b.has(k.rhs) && !b.has_tag(t.lifted)
            });
            match lifted {
                Some(b) => {
                    let head = nodes(
                        &mut c
                            .children()
                            .take_while(|k| self.group_id(*k) != self.group_id(b)),
                    );
                    let rest = nodes(
                        &mut c
                            .children()
                            .skip_while(|k| self.group_id(*k) != self.group_id(b))
                            .skip(1),
                    );
                    children = Some(vec![head, vec![self.group_id(b)], rest]);
                    between = Some(Act::LoopHeader(self.group_id(c)));
                }
                None => self.loop_header(c),
            }
            exits.push(Act::Leave);
        }

        if let Some(groups) = &children {
            let ids = self.group_ids();
            let visited = |n: Cursor<'t>| groups.iter().flatten().any(|&g| g == ids.id(n));
            let mut skipped: Vec<_> = c.children().filter(|&k| !visited(k)).collect();
            while let Some(n) = skipped.pop() {
                self.record(n);
                skipped.extend(n.children().filter(|&k| !visited(k)));
            }
        }
        stack.extend(exits.into_iter().rev().map(Step::Do));
        match children {
            None => stack.extend(c.children_rev().map(|k| Step::Visit(self.group_id(k)))),
            Some(groups) => {
                for (at, group) in groups.iter().enumerate().rev() {
                    stack.extend(group.iter().rev().map(|&n| Step::Visit(n)));
                    if at == 1
                        && let Some(act) = between.take()
                    {
                        stack.push(Step::Do(act));
                    }
                }
            }
        }
    }

    /// A call that is not a dispatch through a receiver; `defer` decides
    /// whether its callee or its receiver waits for later assignments.
    fn deferrable(&mut self, call: Cursor<'t>) -> bool {
        let k = self.state().k;
        call.child(k.callee)
            .is_some_and(|callee| !callee.child(k.member).is_some_and(|m| m.has(k.dispatch)))
    }

    /// What a binding writes and in which order its children are visited.
    fn binding_order(
        &mut self,
        c: Cursor<'t>,
        exits: &mut SmallVec<[Act; 2]>,
    ) -> Option<Vec<Vec<u32>>> {
        let k = self.state().k;
        let skip = Some(Vec::new());
        let parent = c.parent();
        if c.has(k.qualifier) {
            let target = Val::Node(self.group_loc(self.group_id(c)));
            self.bind(c, &[target], None);
            return skip;
        }
        if parent.is_some_and(|p| p.is(k.def) && k.class_like().iter().any(|&kind| p.has(kind)))
            && c.sym_opt().is_none()
        {
            return skip;
        }
        if parent.is_some_and(|p| p.is(k.destructure)) {
            if c.sym_opt().is_some() {
                let target = Val::Node(self.group_loc(self.group_id(c)));
                let from = c.child(k.rhs).and_then(|r| {
                    self.def_at("source", self.group_id(r))
                        .first()
                        .and_then(|v| v.loc())
                });
                self.bind(c, &[target], from.map(|l| self.jump(l)));
            }
            return skip;
        }
        let in_loop = parent.is_some_and(|p| p.is(k.ssa_loop));
        if in_loop && !c.has(k.rhs) {
            let calls: Vec<Val> = parent
                .and_then(|p| p.child(k.arr))
                .map(|arr| {
                    arr.children()
                        .filter(|n| n.is(k.call))
                        .map(|n| Val::Node(n.into()))
                        .collect()
                })
                .unwrap_or_default();
            if !calls.is_empty() {
                self.bind(c, &calls, None);
                return skip;
            }
            if c.child_sym(k.declaration).is_some() && self.target(c).is_some() {
                self.bind(c, &[Val::Opaque], None);
                return skip;
            }
        }
        if self.target(c).is_none() {
            return None;
        }
        if !c.has(k.rhs) && c.child_sym(k.declaration).is_some() {
            return skip;
        }
        let leading: Vec<u32> = c
            .children()
            .filter(|n| n.is(k.call))
            .map(|n| self.group_id(n))
            .collect();
        let rhs = c.child(k.rhs);
        match rhs {
            Some(r) if r.children().next().is_some_and(|b| b.is(k.ssa_branch)) => {
                let branch = r
                    .children()
                    .next()
                    .map(|b| self.group_id(b))
                    .into_iter()
                    .collect();
                let effects = r
                    .children()
                    .filter(|n| n.is(k.side_effect))
                    .map(|n| self.group_id(n))
                    .collect();
                exits.push(Act::Bind {
                    target: self.group_id(c),
                    values: None,
                    from: None,
                });
                Some(vec![branch, effects, leading])
            }
            _ => {
                let values: Vec<u32> = rhs
                    .map(|r| r.children().map(|k| self.group_id(k)).collect())
                    .unwrap_or_default();
                exits.push(Act::Bind {
                    target: self.group_id(c),
                    values: Some(self.group_id(c)),
                    from: rhs.map(|r| self.group_id(r)),
                });
                Some(vec![values, leading])
            }
        }
    }
}
