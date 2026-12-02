use crate::base::id::Id;
use crate::plan::{Again, At, Body, Link, Op, Plan, Resource, Seq, Stream};
use crate::program::host::{Entry, Kind};
use crate::program::{Cases, Pipeline};

impl Plan {
    pub(crate) fn lower(pipeline: &Pipeline, sets: usize) -> Plan {
        let mut plan = Plan::default();
        plan.root = plan.add(None, Body::Seq(Seq::Pipeline), "pipeline".into());
        let tree = plan.resource_node(Resource::Tree, "Tree(t)".into());
        for ix in 0..pipeline.index_count as u32 {
            let own =
                plan.resource_node(Resource::Index { set: None, ix }, format!("Index(t, {ix})"));
            plan.link(own, Link::Derives, tree);
            for set in 0..sets as u32 {
                let whole = Resource::Index { set: Some(set), ix };
                let whole = plan.resource_node(whole, format!("Index(set {set}, {ix})"));
                plan.link(whole, Link::Derives, own);
            }
        }
        let edges = plan.resource_node(Resource::Out(Stream::Edges), "Out(edges)".into());
        plan.resource_node(Resource::Out(Stream::Rows), "Out(rows)".into());
        plan.lower_modules(pipeline, tree, edges);
        plan.lower_defs(pipeline, tree);
        plan.lower_phases(pipeline, tree, edges);
        plan
    }

    fn resource_node(&mut self, r: Resource, name: String) -> At {
        let at = self.add(None, Body::Resource(r), name);
        self.resources.insert(r, at);
        at
    }

    fn lower_modules(&mut self, pipeline: &Pipeline, tree: At, edges: At) {
        let registry = &pipeline.registry;
        for (slot, m) in registry.modules.iter().enumerate() {
            let slot = slot as u8;
            let module = self.add(None, Body::Module(slot), format!("module {}", m.name));
            let state = self.resource_node(Resource::State(slot), format!("State({}, t)", m.name));
            self.link(state, Link::Derives, tree);
            for (at, f) in registry.table.iter().enumerate() {
                if f.slot != slot {
                    continue;
                }
                let id = Id::new(at as u32);
                let name = format!("native {}.{}", m.name, f.name);
                let native = self.add(Some(module), Body::Native(id), name);
                self.callee.insert(id, native);
                self.link(native, Link::Reads, tree);
                match f.kind {
                    Kind::Flow => {
                        self.link(native, Link::Reads, state);
                        self.link(native, Link::Writes, state);
                    }
                    Kind::Pure => self.link(native, Link::Reads, state),
                    Kind::Effect => {
                        self.link(native, Link::Writes, tree);
                        self.link(native, Link::Writes, edges);
                    }
                    Kind::Inline => {}
                }
                if matches!(f.kind, Kind::Pure | Kind::Flow) {
                    self.memo(native, id, None, &[tree, state]);
                }
            }
        }
    }

    fn lower_defs(&mut self, pipeline: &Pipeline, tree: At) {
        let states: Vec<At> = (0..pipeline.registry.modules.len())
            .map(|slot| self.resource(Resource::State(slot as u8)))
            .collect();
        let mut programs = Vec::with_capacity(pipeline.defs.len());
        for (d, def) in pipeline.defs.iter().enumerate() {
            let id = pipeline.registry.def_id(d as u16);
            let node = self.add(None, Body::Def(d), format!("def {}", def.name));
            self.callee.insert(id, node);
            programs.push((node, id));
        }
        for (d, (node, id)) in programs.into_iter().enumerate() {
            let cases = &pipeline.defs[d].cases;
            let mut reads = vec![tree];
            reads.extend(&states);
            self.memo(node, id, Some(cases), &reads);
            self.calls(node, cases);
        }
    }

    fn memo(&mut self, owner: At, id: Id<Entry>, cases: Option<&Cases>, reads: &[At]) {
        let name = self.name(owner).to_string();
        let memo = self.resource_node(Resource::Memo(id), format!("Memo({name})"));
        for &r in reads {
            self.link(memo, Link::Derives, r);
        }
        self.link(owner, Link::Reads, memo);
        self.link(owner, Link::Writes, memo);
        let start = self.nodes.len() as At;
        let ret = start + 7;
        let head = start + 3;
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
        if let Some(cases) = cases {
            self.cases(owner, cases);
        }
    }

    fn add_op(&mut self, parent: At, op: Op) -> At {
        let name = op_name(&op);
        self.add(Some(parent), Body::Op(op), name)
    }

    pub(crate) fn program(&self, owner: At) -> At {
        let node = self.node(owner);
        match node.body {
            Body::Def(_) => node.ops.end,
            _ => node.ops.start,
        }
    }

    fn cases(&mut self, owner: At, cases: &Cases) -> At {
        let start = self.nodes.len() as At;
        let size = |c: u16| 3 + u32::from(cases.items[usize::from(c)].1.is_some());
        let mut kinds: Vec<(&u16, &Vec<u16>)> = cases.by_kind.iter().collect();
        kinds.sort_unstable_by_key(|(k, _)| **k);
        let lists: Vec<(Option<u16>, &[u16])> = kinds
            .into_iter()
            .map(|(k, l)| (Some(*k), l.as_slice()))
            .chain([(None, cases.any.as_slice())])
            .collect();
        let total: u32 = lists
            .iter()
            .flat_map(|(_, l)| l.iter())
            .map(|&c| size(c))
            .sum();
        let end = start + 1 + total;
        let mut table = rustc_hash::FxHashMap::default();
        let mut any = end;
        let mut at = start + 1;
        let mut ops = Vec::new();
        for (kind, list) in &lists {
            match kind {
                Some(k) => table.insert(*k, if list.is_empty() { end } else { at }),
                None => {
                    any = if list.is_empty() { end } else { at };
                    None
                }
            };
            for (i, &case) in list.iter().enumerate() {
                let next = match i + 1 == list.len() {
                    true => end,
                    false => at + size(case),
                };
                let group = cases.group(case);
                ops.push(Op::SkipIfFired { group, to: next });
                ops.push(Op::Match { case, miss: next });
                if cases.items[usize::from(case)].1.is_some() {
                    ops.push(Op::Guard { case, miss: next });
                }
                let stops = cases.stops[usize::from(case)];
                ops.push(Op::Fire {
                    case,
                    group,
                    stops,
                    end,
                });
                at += size(case);
            }
        }
        self.add_op(owner, Op::Switch { table, any });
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
        start
    }

    fn calls(&mut self, from: At, cases: &Cases) {
        let mut callees = Vec::new();
        cases.calls(&mut |id| callees.push(id));
        for id in callees {
            if let Some(&to) = self.callee.get(&id) {
                self.link(from, Link::Calls, to);
            }
        }
    }

    fn lower_phases(&mut self, pipeline: &Pipeline, tree: At, edges: At) {
        let mut at = 0;
        let mut previous: Option<At> = None;
        while at < pipeline.phases.len() {
            let root = self.root;
            let node = match pipeline.groups.iter().position(|g| g.phases.start == at) {
                Some(g) => {
                    let group = &pipeline.groups[g];
                    let node = self.add(
                        Some(root),
                        Body::Seq(Seq::Group(g)),
                        format!("group {}", group.name),
                    );
                    self.nodes[node as usize].again = Some(Again::EdgesChanged(group.max_passes));
                    self.link(node, Link::LoopBack, node);
                    let mut inner = None;
                    for p in group.phases.clone() {
                        let phase = self.phase(pipeline, node, p, tree, edges);
                        if let Some(before) = inner {
                            self.link(before, Link::Then, phase);
                        }
                        inner = Some(phase);
                    }
                    at = group.phases.end;
                    node
                }
                None => {
                    let node = self.phase(pipeline, root, at, tree, edges);
                    at += 1;
                    node
                }
            };
            if let Some(before) = previous {
                self.link(before, Link::Then, node);
            }
            previous = Some(node);
        }
    }

    fn phase(&mut self, pipeline: &Pipeline, parent: At, p: usize, tree: At, edges: At) -> At {
        let phase = &pipeline.phases[p];
        let node = self.add(
            Some(parent),
            Body::Seq(Seq::Phase(p)),
            format!("phase {}", phase.name),
        );
        if phase.until_stable {
            self.nodes[node as usize].again = Some(Again::UntilStable);
            self.link(node, Link::LoopBack, node);
        }
        let own = phase
            .by_lang
            .iter()
            .enumerate()
            .map(|(r, l)| (Seq::Rules(r), l));
        let mounted = (phase.mounted_by_lang.iter().enumerate()).map(|(r, l)| (Seq::Mounted(r), l));
        for (seq, list) in own.chain(mounted) {
            if list.is_empty() {
                continue;
            }
            let name = match seq {
                Seq::Mounted(r) => format!("seq mounted under rules {r}"),
                Seq::Rules(r) => format!("seq rules {r}"),
                _ => unreachable!("a phase holds rule seqs"),
            };
            let lang = self.add(Some(node), Body::Seq(seq), name);
            let mut before = None;
            for &pass in list.iter() {
                let pass = usize::from(pass);
                let scan = self.scan(pipeline, lang, p, pass, tree, edges);
                if let Some(before) = before {
                    self.link(before, Link::Then, scan);
                }
                before = Some(scan);
            }
        }
        node
    }

    fn scan(
        &mut self,
        pipeline: &Pipeline,
        parent: At,
        p: usize,
        k: usize,
        tree: At,
        edges: At,
    ) -> At {
        let phase = &pipeline.phases[p];
        let pass = &phase.passes[k];
        let order = if pass.post { "post" } else { "pre" };
        let name = format!("scan {}.{k} order {order}", phase.name);
        let node = self.add(Some(parent), Body::Scan { phase: p, pass: k }, name);
        if pass.repeat {
            self.nodes[node as usize].again = Some(Again::Repeat);
            self.link(node, Link::LoopBack, node);
        }
        self.link(node, Link::Reads, tree);
        if pass.parses || !pass.templates.is_empty() || !pass.tag_keys.is_empty() {
            self.link(node, Link::Writes, tree);
        }
        self.link(node, Link::Writes, edges);
        let start = self.cases(node, &pass.cases);
        let end = self.nodes.len() as At;
        self.nodes[node as usize].ops = start..end;
        self.calls(node, &pass.cases);
        node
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
        Op::Match { case, miss } => format!("MATCH case {case} miss -> {miss}"),
        Op::Guard { case, miss } => format!("GUARD case {case} miss -> {miss}"),
        Op::Fire {
            case,
            group,
            stops,
            end,
        } => match stops {
            true => format!("FIRE case {case} group {group} stops -> {end}"),
            false => format!("FIRE case {case} group {group}"),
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
