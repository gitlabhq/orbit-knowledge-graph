use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::base::id::Id;
use crate::pattern;
use crate::plan::{
    Again, At, Body, Cases, Def, IndexRule, Link, Op, Plan, ROUNDS, Region, Resource, Scan, Stream,
    Walk,
};
use crate::program::expr::Expr;
use crate::program::host::{Entry, Kind, Registry};
use crate::program::{BudgetSpec, Cache, Match, Template};
use crate::tree::symbols::TreeSet;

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
        plan.root = plan.add(None, Body::Seq, "pipeline".into());
        let tree = plan.resource_node(Resource::Tree, "Tree(t)".into());
        let edges = plan.resource_node(Resource::Out(Stream::Edges), "Out(edges)".into());
        plan.resource_node(Resource::Out(Stream::Rows), "Out(rows)".into());
        for (slot, m) in registry.modules.iter().enumerate() {
            let state =
                plan.resource_node(Resource::State(slot as u8), format!("State({}, t)", m.name));
            plan.link(state, Link::Derives, tree);
        }
        for (slot, m) in registry.modules.iter().enumerate() {
            let state = plan.resource(Resource::State(slot as u8));
            let module = plan.add(None, Body::Module, format!("module {}", m.name));
            let natives =
                (registry.table.iter().enumerate()).filter(|(_, f)| usize::from(f.slot) == slot);
            for (at, f) in natives {
                let id = Id::new(at as u32);
                let native = plan.add(
                    Some(module),
                    Body::Native,
                    format!("native {}.{}", m.name, f.name),
                );
                plan.callee.insert(id, native);
                plan.link(native, Link::Reads, tree);
                let (reads, writes): (&[At], &[At]) = match f.kind {
                    Kind::Flow => (&[state], &[state]),
                    Kind::Pure => (&[state], &[]),
                    Kind::Effect => (&[], &[tree, edges]),
                    Kind::Inline => (&[], &[]),
                };
                reads
                    .iter()
                    .for_each(|&r| plan.link(native, Link::Reads, r));
                writes
                    .iter()
                    .for_each(|&w| plan.link(native, Link::Writes, w));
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

    /// Adds a def and returns its def index.
    pub(crate) fn define(
        &mut self,
        registry: &Registry,
        name: Box<str>,
        cache: Cache,
        slots: usize,
        cases: Vec<Case>,
    ) -> u16 {
        let at = self.defs.len() as u16;
        let def = Def {
            cases: Cases::default(),
            cache,
        };
        let node = self.add(None, Body::Def(Box::new(def)), name.into());
        self.defs.push(node);
        let id = registry.def_id(at);
        self.callee.insert(id, node);
        self.memo(node, id);
        let meta = self.cases(node, cases, slots);
        if let Body::Def(def) = &mut self.nodes[node as usize].body {
            def.cases = meta;
        }
        at
    }

    /// The memo ops of a callee: enter, probe, open, body, loop back until the cycle settles, close, put, return.
    fn memo(&mut self, owner: At, id: Id<Entry>) {
        let name = format!("Memo({})", self.node(owner).name);
        let memo = self.resource_node(Resource::Memo(id), name);
        let derives: Vec<At> = (self.resources.iter())
            .filter(|(r, _)| matches!(r, Resource::Tree | Resource::State(_)))
            .map(|(_, &at)| at)
            .collect();
        derives
            .into_iter()
            .for_each(|r| self.link(memo, Link::Derives, r));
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
        ops.into_iter().for_each(|op| _ = self.add_op(owner, op));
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

    /// The first-match chain: SWITCH on the node kind, then per case SKIP_IF_FIRED, MATCH, GUARD and FIRE, then END.
    fn cases(&mut self, owner: At, cases: Vec<Case>, slots: usize) -> Cases {
        let meta = Cases {
            slots,
            width: cases
                .iter()
                .map(|c| usize::from(c.group) + 1)
                .max()
                .unwrap_or(0),
            binds_kinds: cases
                .iter()
                .any(|c| c.at.as_ref().is_some_and(|m| pattern::binds_kinds(&m.pat))),
        };
        let mut callees = Vec::new();
        cases
            .iter()
            .for_each(|c| c.calls(&mut |id| callees.push(id)));
        self.calls.push((owner, callees));
        let mut by_kind: FxHashMap<u16, Vec<usize>> = FxHashMap::default();
        for (at, case) in cases.iter().enumerate() {
            for &kind in case.at.as_ref().map_or(&[0][..], |m| &m.kinds) {
                by_kind.entry(kind).or_default().push(at);
            }
        }
        let any = by_kind.remove(&0).unwrap_or_default();
        let mut arms: Vec<(Option<u16>, Vec<usize>)> = (by_kind.into_iter())
            .map(|(kind, mut list)| {
                list.extend(&any);
                list.sort_unstable();
                list.dedup();
                (Some(kind), list)
            })
            .collect();
        arms.sort_unstable_by_key(|(kind, _)| *kind);
        arms.push((None, any));
        let size = |c: usize| 3 + u32::from(cases[c].guard.is_some());
        let start = self.nodes.len() as At;
        let end = start
            + 1
            + arms
                .iter()
                .flat_map(|(_, l)| l)
                .map(|&c| size(c))
                .sum::<u32>();
        let values: Vec<(Option<Arc<Expr>>, Arc<Expr>)> = (cases.iter())
            .map(|c| (c.guard.clone().map(Arc::new), Arc::new(c.value.clone())))
            .collect();
        let (mut table, mut any_at, mut at, mut ops) =
            (FxHashMap::default(), end, start + 1, Vec::new());
        for (kind, list) in &arms {
            let first = if list.is_empty() { end } else { at };
            match kind {
                Some(k) => _ = table.insert(*k, first),
                None => any_at = first,
            }
            for (i, &c) in list.iter().enumerate() {
                let next = if i + 1 == list.len() {
                    end
                } else {
                    at + size(c)
                };
                let (case, (guard, value)) = (&cases[c], &values[c]);
                ops.push(Op::SkipIfFired {
                    group: case.group,
                    to: next,
                });
                ops.push(Op::Match {
                    at: case.at.clone(),
                    miss: next,
                });
                if let Some(guard) = guard {
                    ops.push(Op::Guard {
                        guard: guard.clone(),
                        miss: next,
                    });
                }
                let rule = case.at.is_some();
                ops.push(Op::Fire {
                    value: value.clone(),
                    rule,
                    group: case.group,
                    stops: case.stop,
                    end,
                });
                at += size(c);
            }
        }
        self.add_op(owner, Op::Switch { table, any: any_at });
        ops.into_iter().for_each(|op| _ = self.add_op(owner, op));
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

    pub(crate) fn add_scan(&mut self, scan: Scan, budget: BudgetSpec, until_stable: bool) -> At {
        let label = Box::leak(budget.label.as_deref().unwrap_or(&scan.name).into());
        let name = format!("scan {}", scan.name);
        let node = self.add(None, Body::Scan(Box::new(scan)), name);
        if until_stable {
            self.nodes[node as usize].again = Some(Again::UntilStable(ROUNDS as usize));
            self.link(node, Link::LoopBack, node);
        }
        self.regions.push(Region {
            nodes: vec![node],
            label,
            tree: budget.tree,
            scope: budget.scope,
            reason: budget.exhausted,
        });
        node
    }

    pub(crate) fn add_rules(&mut self, scan: At, rules: usize, mounted: bool) -> At {
        let name = match mounted {
            true => format!("rules {rules} mounted"),
            false => format!("rules {rules}"),
        };
        self.add(Some(scan), Body::Rules { rules, mounted }, name)
    }

    #[expect(clippy::too_many_arguments, reason = "a walk's compiled parts")]
    pub(crate) fn add_walk(
        &mut self,
        parent: At,
        name: String,
        post: bool,
        repeat: bool,
        slots: usize,
        cases: Vec<Case>,
        templates: Vec<Template>,
    ) -> At {
        let (tree, edges) = (
            self.resource(Resource::Tree),
            self.resource(Resource::Out(Stream::Edges)),
        );
        let writes = !templates.is_empty();
        let templates = (templates.into_iter())
            .map(|t| {
                let m = cases[usize::from(t.case)].at.clone();
                (t, m)
            })
            .collect();
        let walk = Walk {
            cases: Cases::default(),
            post,
            templates,
        };
        let order = if post { "post" } else { "pre" };
        let node = self.add(
            Some(parent),
            Body::Walk(Box::new(walk)),
            format!("walk {name} order {order}"),
        );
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
        if let Body::Walk(walk) = &mut self.nodes[node as usize].body {
            walk.cases = meta;
        }
        node
    }

    pub(crate) fn indexes(&mut self, rules: Vec<(u32, IndexRule)>, count: u32, sets: u32) {
        let tree = self.resource(Resource::Tree);
        for ix in 0..count {
            let own =
                self.resource_node(Resource::Index { set: None, ix }, format!("Index(t, {ix})"));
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

    /// The pipeline seq: PARSE, the per-input scans, the barrier, then the scans and groups over every tree.
    pub(crate) fn assemble(
        &mut self,
        scans: &[At],
        groups: &[Group],
        input: Id<TreeSet>,
        parse: BudgetSpec,
    ) {
        let root = self.root;
        let read_at = self.add(Some(root), Body::Read { sets: false }, "read inputs".into());
        let parse_at = self.add(None, Body::Parse, "parse".into());
        self.regions.push(Region {
            nodes: vec![parse_at],
            label: Box::leak(parse.label.as_deref().unwrap_or("parse").into()),
            tree: parse.tree,
            scope: None,
            reason: parse.exhausted,
        });
        let grouped = |k: usize| groups.iter().any(|g| g.phases.contains(&k));
        let split = (0..scans.len())
            .position(|k| grouped(k) || !self.scan(scans[k]).per_tree(input))
            .unwrap_or(scans.len());
        let mut order = vec![read_at, parse_at];
        order.extend(&scans[..split]);
        order.push(self.add(None, Body::Read { sets: true }, "read sets".into()));
        order.push(self.add(None, Body::Barrier, "barrier".into()));
        let mut k = split;
        while k < scans.len() {
            match groups.iter().find(|g| g.phases.start == k) {
                Some(g) => {
                    let seq = self.add(None, Body::Seq, format!("group {}", g.name));
                    self.nodes[seq as usize].again = Some(Again::UntilStable(g.max_passes));
                    self.link(seq, Link::LoopBack, seq);
                    for j in g.phases.clone() {
                        self.adopt(seq, scans[j]);
                        if j > g.phases.start {
                            self.link(scans[j - 1], Link::Then, scans[j]);
                        }
                    }
                    order.push(seq);
                    k = g.phases.end;
                }
                None => {
                    order.push(scans[k]);
                    k += 1;
                }
            }
        }
        for (k, &at) in order.iter().enumerate() {
            if k > 0 {
                self.adopt(root, at);
                self.link(order[k - 1], Link::Then, at);
            }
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
            group,
            stops: true,
            end,
            ..
        } => format!("FIRE group {group} stops -> {end}"),
        Op::Fire { group, .. } => format!("FIRE group {group}"),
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
