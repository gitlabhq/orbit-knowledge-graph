use smallvec::SmallVec;

use super::{Build, Value};
use tree_vm_next::tree::Node;
use tree_vm_next::val::Val;

enum Act {
    Leave,
    Fork(u32, Option<u32>),
    LoopHeader(u32),
    Bind { target: u32, rhs: Option<u32> },
    Declare(u32),
    Arm(u32),
}

enum Step {
    Visit(u32),
    Do(Act),
}

impl<'t> Build<'t> {
    pub(super) fn walk(&mut self) {
        let k = self.k;
        let root = self.root.at(self.root.tree.root);
        let mut stack: Vec<Step> = root.children().map(|c| Step::Visit(self.id(c))).collect();
        stack.reverse();
        while let Some(step) = stack.pop() {
            let chain = matches!(step, Step::Visit(n) if {
                let c = self.at(n);
                c.is(k.member) || c.is(k.object)
            });
            if !chain && !self.chains.is_empty() {
                self.chains.clear();
            }
            match step {
                Step::Visit(node) => self.visit(self.at(node), &mut stack),
                Step::Do(act) => self.act(act),
            }
        }
    }

    fn act(&mut self, act: Act) {
        match act {
            Act::Leave => self.leave(),
            Act::Fork(node, sink) => {
                let node = self.at(node);
                self.fork(Some(node), sink.map(|n| self.at(n)))
            }
            Act::LoopHeader(node) => self.loop_header(self.at(node)),
            Act::Bind { target, rhs } => {
                let target = self.at(target);
                let from = rhs.map(|r| self.source(self.at(r)));
                self.bind(target, &[Value::Of(self.id(target))], from);
            }
            Act::Declare(target) => self.bind(self.at(target), &[], None),
            Act::Arm(arm) => {
                let arm = self.at(arm);
                if !self.ends_flow(arm) {
                    let from = self.source(arm);
                    self.yields(arm, Some(from));
                }
                self.join();
            }
        }
    }

    fn record(&mut self, c: Node<'t>) {
        let id = self.id(c);
        if c.sym_opt().is_some() && !self.read_outside.contains(&id) {
            let found = self.read(c);
            self.reads.push((id, found));
        }
        if let Some(&last) = self.wildcards.last()
            && (c.is(self.k.call) || c.is(self.k.decorator))
        {
            self.chained.push((id, last));
        }
    }

    fn visit(&mut self, c: Node<'t>, stack: &mut Vec<Step>) {
        let (k, t) = (self.k, self.t);
        if c.is(k.phi) {
            return;
        }
        self.record(c);
        let mut exits: SmallVec<[Act; 2]> = SmallVec::new();
        let mut children: Option<Vec<Vec<u32>>> = None;
        let mut between: Option<Act> = None;
        let nodes = |it: &mut dyn Iterator<Item = Node<'t>>| it.map(|n| n.id).collect::<Vec<_>>();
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
                for n in outer.preorder(|_| true) {
                    self.record(n);
                    let id = self.id(n);
                    self.read_outside.insert(id);
                }
            }
            let scoped = c.has_tag(t.scoped);
            self.enter_def(
                c,
                scoped.then(|| {
                    c.tag(t.scoped).map(|v| match v {
                        Val::Sym(s) => s,
                        _ => 0,
                    })
                }),
            );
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
        if c.is(k.binding)
            && let Some(steer) = self.binding_order(c, &mut exits)
        {
            children = Some(steer);
        }
        if c.is(k.scope) {
            self.scope(
                c,
                c.tag(t.scoped).map(|v| match v {
                    Val::Sym(s) => s,
                    _ => 0,
                }),
                c.has_tag(t.hoisted),
                None,
            );
            exits.push(Act::Leave);
        }
        if c.is(k.lambda) {
            self.fork(None, None);
            exits.push(Act::Leave);
        }
        if c.is(k.ssa_branch) {
            let arms: Vec<u32> = nodes(&mut c.children().filter(|a| a.is(k.ssa_arm)));
            if !arms.is_empty() {
                let sink = match c.parent() {
                    Some(p) if p.is(k.rhs) => {
                        p.parent().filter(|b| b.is(k.binding)).map(|b| self.id(b))
                    }
                    Some(p) if p.is(k.ssa_arm) && p.children().all(|n| n.is(k.ssa_branch)) => {
                        Some(self.id(c))
                    }
                    _ => None,
                };
                let conds = nodes(&mut c.children().filter(|n| !n.is(k.ssa_arm) && !n.is(k.phi)));
                children = Some(vec![conds, vec![arms[0]], arms[1..].to_vec()]);
                between = Some(Act::Fork(self.id(c), sink));
                exits.push(Act::Leave);
            }
        }
        if c.is(k.ssa_arm) && c.parent().is_some_and(|p| p.is(k.ssa_branch)) {
            exits.push(Act::Arm(self.id(c)));
        }
        if c.is(k.ssa_loop) {
            let lifted = c.children().find(|b| {
                b.is(k.binding) && b.has(k.declaration) && !b.has(k.rhs) && !b.has_tag(t.lifted)
            });
            match lifted {
                Some(b) => {
                    let b = b.id;
                    let head = nodes(&mut c.children().take_while(|n| n.id != b));
                    let rest = nodes(&mut c.children().skip_while(|n| n.id != b).skip(1));
                    children = Some(vec![head, vec![b], rest]);
                    between = Some(Act::LoopHeader(self.id(c)));
                }
                None => self.loop_header(c),
            }
            exits.push(Act::Leave);
        }

        if let Some(groups) = &children {
            let groups: rustc_hash::FxHashSet<u32> = groups.iter().flatten().copied().collect();
            let visited = |n: Node<'t>| groups.contains(&n.id);
            let phi = k.phi;
            let mut skipped: Vec<_> = c
                .children()
                .filter(|&n| !visited(n) && !n.is(phi))
                .collect();
            while let Some(n) = skipped.pop() {
                self.record(n);
                skipped.extend(n.children().filter(|&n| !visited(n)));
            }
        }
        stack.extend(exits.into_iter().rev().map(Step::Do));
        match children {
            None => {
                let at = stack.len();
                stack.extend(c.children().map(|n| Step::Visit(n.id)));
                stack[at..].reverse();
            }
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

    fn binding_order(
        &mut self,
        c: Node<'t>,
        exits: &mut SmallVec<[Act; 2]>,
    ) -> Option<Vec<Vec<u32>>> {
        let k = self.k;
        let skip = Some(Vec::new());
        let parent = c.parent();
        let me = Value::Of(self.id(c));
        if c.has(k.qualifier) {
            self.bind(c, &[me], None);
            return skip;
        }
        if c.sym_opt().is_none()
            && parent.is_some_and(|p| p.is(k.def) && k.class_like().iter().any(|&kind| p.has(kind)))
        {
            return skip;
        }
        if parent.is_some_and(|p| p.is(k.destructure)) {
            if c.sym_opt().is_some() {
                let from = c.child(k.rhs).map(|r| self.source(r));
                self.bind(c, &[me], from);
            }
            return skip;
        }
        if parent.is_some_and(|p| p.is(k.ssa_loop)) && !c.has(k.rhs) {
            let calls: Vec<Value> = parent
                .and_then(|p| p.child(k.arr))
                .map(|arr| {
                    arr.children()
                        .filter(|n| n.is(k.call))
                        .map(|n| Value::Of(self.id(n)))
                        .collect()
                })
                .unwrap_or_default();
            if !calls.is_empty() {
                self.bind(c, &calls, None);
                return skip;
            }
            if c.child_sym(k.declaration).is_some() && self.target(c).is_some() {
                self.bind(c, &[Value::Opaque(self.id(c))], None);
                return skip;
            }
        }
        self.target(c)?;
        if !c.has(k.rhs) && c.child_sym(k.declaration).is_some() {
            return skip;
        }
        let leading: Vec<u32> = c
            .children()
            .filter(|n| n.is(k.call))
            .map(|n| self.id(n))
            .collect();
        let rhs = c.child(k.rhs);
        match rhs {
            Some(r) if r.children().next().is_some_and(|b| b.is(k.ssa_branch)) => {
                let branch = r
                    .children()
                    .next()
                    .map(|b| self.id(b))
                    .into_iter()
                    .collect();
                let effects = r
                    .children()
                    .filter(|n| n.is(k.side_effect))
                    .map(|n| self.id(n))
                    .collect();
                exits.push(Act::Declare(self.id(c)));
                Some(vec![branch, effects, leading])
            }
            _ => {
                let values: Vec<u32> = rhs
                    .map(|r| r.children().map(|n| self.id(n)).collect())
                    .unwrap_or_default();
                exits.push(Act::Bind {
                    target: self.id(c),
                    rhs: rhs.map(|r| self.id(r)),
                });
                Some(vec![values, leading])
            }
        }
    }
}
