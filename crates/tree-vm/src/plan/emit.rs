use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::base::id::Id;
use crate::pattern;
use crate::plan::{
    Again, At, Body, Cases, Def, IndexRule, Link, Op, Phase, Plan, Resource, Scan, Seq, Stream,
};
use crate::program::expr::Expr;
use crate::program::host::{Entry, Kind, Registry};
use crate::program::{Cache, Match, Template};

pub(crate) struct Case {
    pub(crate) group: u16,
    pub(crate) at: Option<Arc<Match>>,
    pub(crate) guard: Option<Expr>,
    pub(crate) value: Expr,
    pub(crate) stop: bool,
}

impl Case {
    pub(crate) fn calls(&self, f: &mut dyn FnMut(Id<Entry>)) {
        if let Some(g) = &self.guard {
            g.calls(f);
        }
        self.value.calls(f);
    }
}

pub(crate) struct Group {
    pub(crate) name: String,
    pub(crate) phases: std::ops::Range<usize>,
    pub(crate) max_passes: usize,
}

impl Plan {
    pub(crate) fn new(registry: &Registry) -> Plan {
        let mut plan = Plan::default();
        plan.root = plan.add(None, Body::Seq(Seq::Pipeline), "pipeline".into());
        let tree = plan.resource_node(Resource::Tree, "Tree(t)".into());
        let edges = plan.resource_node(Resource::Out(Stream::Edges), "Out(edges)".into());
        plan.resource_node(Resource::Out(Stream::Rows), "Out(rows)".into());
        for (slot, m) in registry.modules.iter().enumerate() {
            let state = Resource::State(slot as u8);
            let state = plan.resource_node(state, format!("State({}, t)", m.name));
            plan.link(state, Link::Derives, tree);
        }
        for (slot, m) in registry.modules.iter().enumerate() {
            let slot = slot as u8;
            let state = plan.resource(Resource::State(slot));
            let module = plan.add(None, Body::Module(slot), format!("module {}", m.name));
            for (at, f) in registry.table.iter().enumerate() {
                if f.slot != slot {
                    continue;
                }
                let id = Id::new(at as u32);
                let name = format!("native {}.{}", m.name, f.name);
                let native = plan.add(Some(module), Body::Native(id), name);
                plan.callee.insert(id, native);
                plan.link(native, Link::Reads, tree);
                match f.kind {
                    Kind::Flow => {
                        plan.link(native, Link::Reads, state);
                        plan.link(native, Link::Writes, state);
                    }
                    Kind::Pure => plan.link(native, Link::Reads, state),
                    Kind::Effect => {
                        plan.link(native, Link::Writes, tree);
                        plan.link(native, Link::Writes, edges);
                    }
                    Kind::Inline => {}
                }
                if matches!(f.kind, Kind::Pure | Kind::Flow) {
                    plan.memo(native, id);
                }
            }
        }
        plan
    }

    fn resource_node(&mut self, r: Resource, name: String) -> At {
        let at = self.add(None, Body::Resource(r, Vec::new()), name);
        self.resources.insert(r, at);
        at
    }

    pub(crate) fn define(
        &mut self,
        id: Id<Entry>,
        name: Box<str>,
        cache: Cache,
        slots: usize,
        cases: Vec<Case>,
    ) {
        let label = format!("def {name}");
        let def = Def {
            name,
            cases: Cases::default(),
            cache,
        };
        let node = self.add(None, Body::Def(Box::new(def)), label);
        self.callee.insert(id, node);
        self.memo(node, id);
        let meta = self.cases(node, cases, slots);
        if let Body::Def(def) = &mut self.nodes[node as usize].body {
            def.cases = meta;
        }
    }

    fn memo(&mut self, owner: At, id: Id<Entry>) {
        let name = self.node(owner).name.clone();
        let memo = self.resource_node(Resource::Memo(id), format!("Memo({name})"));
        let mut reads = vec![self.resource(Resource::Tree)];
        reads.extend(
            (self.resources.iter())
                .filter(|(r, _)| matches!(r, Resource::State(_)))
                .map(|(_, &at)| at),
        );
        for r in reads {
            self.link(memo, Link::Derives, r);
        }
        self.link(owner, Link::Reads, memo);
        self.link(owner, Link::Writes, memo);
        let start = self.nodes.len() as At;
        let (head, ret) = (start + 3, start + 7);
        let ops = [
            Op::MemoEnter { cycle: ret },
            Op::MemoGet { hit: ret },
            Op::Open,
            Op::Body,
            Op::Settled { head },
            Op::Close,
            Op::Put,
            Op::Ret,
        ];
        for op in ops {
            self.add_op(owner, op);
        }
        self.link(start + 4, Link::LoopBack, head);
        self.nodes[owner as usize].ops = start..ret + 1;
    }

    fn add_op(&mut self, parent: At, op: Op) -> At {
        let name = op_name(&op);
        self.add(Some(parent), Body::Op(op), name)
    }

    /// Defs keep their memo ops first, so their cases start where the memo ops end.
    pub(crate) fn program(&self, owner: At) -> At {
        let node = self.node(owner);
        match node.body {
            Body::Def(_) => node.ops.end,
            _ => node.ops.start,
        }
    }

    fn cases(&mut self, owner: At, cases: Vec<Case>, slots: usize) -> Cases {
        let meta = Cases {
            slots,
            width: (cases.iter())
                .map(|c| usize::from(c.group) + 1)
                .max()
                .unwrap_or(0),
            binds_kinds: (cases.iter())
                .any(|c| c.at.as_ref().is_some_and(|m| pattern::binds_kinds(&m.pat))),
        };
        let mut callees = Vec::new();
        for case in &cases {
            case.calls(&mut |id| callees.push(id));
        }
        self.calls.push((owner, callees));
        let mut by_kind: FxHashMap<u16, Vec<usize>> = FxHashMap::default();
        for (at, case) in cases.iter().enumerate() {
            for &kind in case.at.as_ref().map_or(&[0][..], |m| &m.kinds) {
                by_kind.entry(kind).or_default().push(at);
            }
        }
        let any = by_kind.remove(&0).unwrap_or_default();
        for list in by_kind.values_mut() {
            list.extend(&any);
            list.sort_unstable();
            list.dedup();
        }
        let mut kinds: Vec<(u16, Vec<usize>)> = by_kind.into_iter().collect();
        kinds.sort_unstable_by_key(|(k, _)| *k);
        let lists: Vec<(Option<u16>, Vec<usize>)> = (kinds.into_iter())
            .map(|(k, l)| (Some(k), l))
            .chain([(None, any)])
            .collect();
        let size = |c: usize| 3 + u32::from(cases[c].guard.is_some());
        let start = self.nodes.len() as At;
        let total: u32 = lists.iter().flat_map(|(_, l)| l).map(|&c| size(c)).sum();
        let end = start + 1 + total;
        let shared: Vec<_> = (cases.iter())
            .map(|c| {
                let m = c.at.clone();
                let guard = c.guard.clone().map(Arc::new);
                (m, guard, Arc::new(c.value.clone()))
            })
            .collect();
        let (mut table, mut any_at, mut at, mut ops) =
            (FxHashMap::default(), end, start + 1, Vec::new());
        for (kind, list) in &lists {
            let first = if list.is_empty() { end } else { at };
            match kind {
                Some(k) => _ = table.insert(*k, first),
                None => any_at = first,
            }
            for (i, &case) in list.iter().enumerate() {
                let next = match i + 1 == list.len() {
                    true => end,
                    false => at + size(case),
                };
                let c = &cases[case];
                let (m, guard, value) = &shared[case];
                ops.push(Op::SkipIfFired {
                    group: c.group,
                    to: next,
                });
                ops.push(Op::Match {
                    at: m.clone(),
                    miss: next,
                });
                if let Some(guard) = guard {
                    ops.push(Op::Guard {
                        guard: guard.clone(),
                        miss: next,
                    });
                }
                ops.push(Op::Fire {
                    value: value.clone(),
                    rule: m.is_some(),
                    group: c.group,
                    stops: c.stop,
                    end,
                });
                at += size(case);
            }
        }
        self.add_op(owner, Op::Switch { table, any: any_at });
        for op in ops {
            self.add_op(owner, op);
        }
        self.add_op(owner, Op::End);
        for at in start..=end {
            if let Body::Op(Op::SkipIfFired { to: next, .. } | Op::Match { miss: next, .. }) =
                self.node(at).body
                && next != at + 1
            {
                self.link(at, Link::Then, next);
            }
        }
        let node = &mut self.nodes[owner as usize];
        if node.ops.is_empty() {
            node.ops = start..end + 1;
        }
        meta
    }

    pub(crate) fn add_phase(&mut self, phase: Phase, until_stable: bool) -> At {
        let name = format!("phase {}", phase.name);
        let node = self.add(None, Body::Seq(Seq::Phase(Box::new(phase))), name);
        if until_stable {
            self.nodes[node as usize].again = Some(Again::UntilStable);
            self.link(node, Link::LoopBack, node);
        }
        node
    }

    pub(crate) fn rules_seq(&mut self, phase: At, rules: usize, mounted: bool) -> At {
        let (seq, name) = match mounted {
            true => (
                Seq::Mounted(rules),
                format!("seq mounted under rules {rules}"),
            ),
            false => (Seq::Rules(rules), format!("seq rules {rules}")),
        };
        self.add(Some(phase), Body::Seq(seq), name)
    }

    #[expect(clippy::too_many_arguments, reason = "a scan's compiled parts")]
    pub(crate) fn add_scan(
        &mut self,
        parent: At,
        name: String,
        post: bool,
        repeat: bool,
        slots: usize,
        cases: Vec<Case>,
        templates: Vec<Template>,
    ) -> At {
        let tree = self.resource(Resource::Tree);
        let edges = self.resource(Resource::Out(Stream::Edges));
        let writes = !templates.is_empty();
        let templates = (templates.into_iter())
            .map(|t| {
                let m = cases[usize::from(t.case)].at.clone();
                (t, m)
            })
            .collect();
        let scan = Scan {
            cases: Cases::default(),
            post,
            templates,
        };
        let order = if post { "post" } else { "pre" };
        let label = format!("scan {name} order {order}");
        let node = self.add(Some(parent), Body::Scan(Box::new(scan)), label);
        if let Some(&before) = self.node(parent).children.iter().rev().nth(1) {
            self.link(before, Link::Then, node);
        }
        if repeat {
            self.nodes[node as usize].again = Some(Again::Repeat);
            self.link(node, Link::LoopBack, node);
        }
        self.link(node, Link::Reads, tree);
        if writes {
            self.link(node, Link::Writes, tree);
        }
        self.link(node, Link::Writes, edges);
        let meta = self.cases(node, cases, slots);
        if let Body::Scan(scan) = &mut self.nodes[node as usize].body {
            scan.cases = meta;
        }
        node
    }

    pub(crate) fn indexes(&mut self, rules: Vec<(u32, IndexRule)>, count: u32, sets: u32) {
        let tree = self.resource(Resource::Tree);
        for ix in 0..count {
            let own = Resource::Index { set: None, ix };
            let own = self.resource_node(own, format!("Index(t, {ix})"));
            self.link(own, Link::Derives, tree);
            for set in 0..sets {
                let whole = Resource::Index { set: Some(set), ix };
                let whole = self.resource_node(whole, format!("Index(set {set}, {ix})"));
                self.link(whole, Link::Derives, own);
            }
        }
        for (ix, rule) in rules {
            let at = self.resource(Resource::Index { set: None, ix });
            if let Body::Resource(_, list) = &mut self.nodes[at as usize].body {
                list.push(rule);
            }
        }
    }

    pub(crate) fn assemble(&mut self, phases: &[At], groups: &[Group]) {
        let root = self.root;
        let (mut at, mut previous) = (0, None);
        while at < phases.len() {
            let node = match groups.iter().find(|g| g.phases.start == at) {
                Some(g) => {
                    let body = Body::Seq(Seq::Group {
                        name: g.name.clone(),
                        max_passes: g.max_passes,
                    });
                    let group = self.add(Some(root), body, format!("group {}", g.name));
                    self.nodes[group as usize].again = Some(Again::EdgesChanged(g.max_passes));
                    self.link(group, Link::LoopBack, group);
                    for k in g.phases.clone() {
                        self.adopt(group, phases[k]);
                        if k > g.phases.start {
                            self.link(phases[k - 1], Link::Then, phases[k]);
                        }
                    }
                    at = g.phases.end;
                    group
                }
                None => {
                    self.adopt(root, phases[at]);
                    at += 1;
                    phases[at - 1]
                }
            };
            if let Some(before) = previous {
                self.link(before, Link::Then, node);
            }
            previous = Some(node);
        }
        for (from, callees) in std::mem::take(&mut self.calls) {
            for id in callees {
                if let Some(&to) = self.callee.get(&id) {
                    self.link(from, Link::Calls, to);
                }
            }
        }
    }
}

fn op_name(op: &Op) -> String {
    match op {
        Op::Switch { table, any } => {
            let mut arms: Vec<(&u16, &At)> = table.iter().collect();
            arms.sort_unstable();
            let arms: Vec<String> = arms.iter().map(|(k, at)| format!("{k}:{at}")).collect();
            format!("SWITCH kind {{{} _:{any}}}", arms.join(" "))
        }
        Op::SkipIfFired { group, to } => format!("SKIP_IF_FIRED group {group} -> {to}"),
        Op::Match { at: Some(m), miss } => format!("MATCH {:?} miss -> {miss}", m.src),
        Op::Match { at: None, miss } => format!("MATCH _ miss -> {miss}"),
        Op::Guard { miss, .. } => format!("GUARD miss -> {miss}"),
        Op::Fire {
            group, stops, end, ..
        } => match stops {
            true => format!("FIRE group {group} stops -> {end}"),
            false => format!("FIRE group {group}"),
        },
        Op::End => "END".into(),
        Op::MemoEnter { cycle } => format!("MEMO_ENTER cycle -> {cycle}"),
        Op::MemoGet { hit } => format!("MEMO_GET hit -> {hit}"),
        Op::Open => "MEMO_OPEN".into(),
        Op::Body => "CALL_BODY".into(),
        Op::Settled { head } => format!("CYCLE_SETTLED? no -> {head}"),
        Op::Close => "MEMO_CLOSE".into(),
        Op::Put => "MEMO_PUT".into(),
        Op::Ret => "RET".into(),
    }
}
