use rustc_hash::{FxHashMap, FxHashSet};
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::Val;
use tree_vm_next::program::{
    BranchCond, EmitOp, FUNC_CYCLIC, FUNC_MEMO, IndexSpec, NavOp, Op, PassCase, PatElem, PatHead,
    PatText, Program, edge_bit,
};
use tree_vm_next::sst::to_bytes;

const IMPURE_NATIVES: &[Sym] = &[
    Sym::inline("ssa_lookup"),
    Sym::inline("ssa_phi_prev"),
    Sym::inline("ssa_before"),
    Sym::inline("elsewhere"),
    Sym::inline("in_files"),
    Sym::inline("instances"),
    Sym::inline("prefix_patterns"),
];

#[derive(Clone, Default)]
struct Effects {
    reads_edges: u64,
    writes_edges: u64,
    reads_tags: FxHashSet<Sym>,
    writes_tags: FxHashSet<Sym>,
    reads_sets: FxHashSet<Sym>,
    used_indexes: FxHashSet<u16>,
    mutates_tree: bool,
    emits_out: bool,
    non_local: bool,
}

impl Effects {
    fn merge(&mut self, other: &Self) {
        self.reads_edges |= other.reads_edges;
        self.writes_edges |= other.writes_edges;
        self.reads_tags.extend(&other.reads_tags);
        self.writes_tags.extend(&other.writes_tags);
        self.reads_sets.extend(&other.reads_sets);
        self.used_indexes.extend(&other.used_indexes);
        self.mutates_tree |= other.mutates_tree;
        self.emits_out |= other.emits_out;
        self.non_local |= other.non_local;
    }

    fn is_pure(&self) -> bool {
        !self.mutates_tree
            && self.writes_tags.is_empty()
            && self.writes_edges == 0
            && !self.emits_out
    }

    fn is_local(&self) -> bool {
        !self.non_local
            && self.reads_edges == 0
            && self.writes_edges == 0
            && self.reads_sets.is_empty()
            && !self.emits_out
    }
}

struct FuncInfo {
    callees: Vec<u32>,
    eff: Effects,
    op_count: u32,
    has_iter: bool,
    has_query: bool,
}

fn record_edge_slot(slots: &mut Vec<u16>, kind: u16, slot: u8) {
    let idx = kind as usize;
    if idx >= slots.len() {
        slots.resize(idx + 1, 0);
    }
    slots[idx] = if slot < 16 {
        slots[idx] | (1u16 << slot)
    } else {
        u16::MAX
    };
}

fn phase_cases(prog: &Program, idx: usize) -> impl Iterator<Item = &PassCase> {
    prog.passes
        .iter()
        .flat_map(move |sp| &sp[idx])
        .flat_map(|pass| &pass.groups)
        .flatten()
}

struct Scanner<'a> {
    prog: &'a Program,
    impure: Vec<bool>,
}

impl<'a> Scanner<'a> {
    fn heads(&self, heads: &[PatHead], callees: &mut Vec<u32>) {
        for head in heads {
            match head {
                PatHead::Hole(hole) => callees.push(hole.func),
                PatHead::Not(inner) => self.heads(inner, callees),
                _ => {}
            }
        }
    }

    fn text(&self, text: &PatText, callees: &mut Vec<u32>, eff: &mut Effects) {
        match text {
            PatText::Hole(hole) => callees.push(hole.func),
            PatText::Native(id, _, _) if self.impure[*id as usize] => eff.non_local = true,
            _ => {}
        }
    }

    fn elem(&self, elem: &PatElem, is_build: bool, callees: &mut Vec<u32>, eff: &mut Effects) {
        match elem {
            PatElem::Node(heads, items) => {
                eff.mutates_tree |= is_build;
                self.heads(heads, callees);
                for item in items {
                    self.elem(&item.elem, is_build, callees, eff);
                }
            }
            PatElem::Alt(alts) => {
                for alt in alts {
                    self.elem(alt, is_build, callees, eff);
                }
            }
            PatElem::Capture { test, rekind, .. } => {
                eff.mutates_tree |= is_build && rekind.is_some();
                if let Some((_, inner)) = test {
                    self.elem(inner, is_build, callees, eff);
                }
            }
            PatElem::Slot(_, rekind) => eff.mutates_tree |= is_build && rekind.is_some(),
            PatElem::Hole(hole, rekind) => {
                eff.mutates_tree |= is_build && rekind.is_some();
                callees.push(hole.func);
            }
            PatElem::Extend(_, items) => {
                for item in items {
                    eff.mutates_tree |= is_build && !matches!(item.elem, PatElem::Tag(..));
                    self.elem(&item.elem, is_build, callees, eff);
                }
            }
            PatElem::Tag(sym, text) => {
                let set = if is_build {
                    &mut eff.writes_tags
                } else {
                    &mut eff.reads_tags
                };
                set.insert(*sym);
                if let Some(text) = text {
                    self.text(text, callees, eff);
                }
            }
            PatElem::Text(text) => self.text(text, callees, eff),
            PatElem::Any => {}
        }
    }

    fn pat(&self, pat: u32, is_build: bool, callees: &mut Vec<u32>, eff: &mut Effects) {
        self.elem(&self.prog.pats[pat as usize].elem, is_build, callees, eff);
    }

    fn index(&self, spec: &IndexSpec, callees: &mut Vec<u32>, eff: &mut Effects) {
        self.pat(spec.pat, false, callees, eff);
        callees.extend(spec.by);
        if let Some(stop) = spec.stop {
            self.pat(stop, false, callees, eff);
        }
    }
}

fn func_sig(prog: &Program, fid: u32, memo: &mut FxHashMap<u32, Vec<u8>>) -> Vec<u8> {
    if let Some(cached) = memo.get(&fid) {
        return cached.clone();
    }
    memo.insert(fid, fid.to_le_bytes().to_vec());
    let meta = &prog.funcs[fid as usize];
    let mut out = Vec::new();
    out.extend_from_slice(&meta.locals.to_le_bytes());
    out.push(meta.flags);
    if let Some(cid) = meta.const_lit {
        out.push(1);
        out.extend_from_slice(&to_bytes(&prog.consts[cid as usize]));
    } else {
        out.push(0);
        let slice = &prog.code[meta.entry as usize..(meta.entry + meta.len) as usize];
        out.extend_from_slice(&(slice.len() as u32).to_le_bytes());
        for &op in slice {
            match op {
                Op::Const(cid) => {
                    out.push(10);
                    out.extend_from_slice(&to_bytes(&prog.consts[cid as usize]));
                }
                Op::Match { pat, fail } => {
                    out.push(11);
                    out.extend_from_slice(&(fail - meta.entry).to_le_bytes());
                    out.extend_from_slice(&to_bytes(&prog.pats[pat as usize]));
                }
                Op::Build(pat) => {
                    out.push(12);
                    out.extend_from_slice(&to_bytes(&prog.pats[pat as usize]));
                }
                Op::Jump(target) => {
                    out.push(13);
                    out.extend_from_slice(&(target - meta.entry).to_le_bytes());
                }
                Op::Branch { cond, target } => {
                    out.push(14);
                    out.push(cond as u8);
                    out.extend_from_slice(&(target - meta.entry).to_le_bytes());
                }
                Op::Iter { iter, elem, done } => {
                    out.push(15);
                    out.extend_from_slice(&iter.to_le_bytes());
                    out.extend_from_slice(&elem.to_le_bytes());
                    out.extend_from_slice(&(done - meta.entry).to_le_bytes());
                }
                Op::Call { func, argc } => {
                    out.push(16);
                    out.push(argc);
                    if func == fid {
                        out.push(0);
                    } else {
                        let child = func_sig(prog, func, memo);
                        out.extend_from_slice(&(child.len() as u32).to_le_bytes());
                        out.extend_from_slice(&child);
                    }
                }
                Op::Nav(NavOp::Tag(idx)) => {
                    out.push(17);
                    out.extend_from_slice(&to_bytes(&prog.syms[idx as usize]));
                }
                Op::Nav(NavOp::Child(idx)) => {
                    out.push(18);
                    out.extend_from_slice(&to_bytes(&prog.syms[idx as usize]));
                }
                Op::Leaf { id, argc } => {
                    out.push(20);
                    out.push(argc);
                    out.extend_from_slice(&to_bytes(&prog.native_names[id as usize]));
                }
                other => {
                    out.push(21);
                    out.extend_from_slice(&to_bytes(&other));
                }
            }
        }
    }
    memo.insert(fid, out.clone());
    out
}

fn dedup_set_indexes(prog: &mut Program) {
    let mut sig_memo = FxHashMap::default();
    let mut canon_map: FxHashMap<Vec<u8>, u16> = FxHashMap::default();
    let mut remap: Vec<u16> = Vec::with_capacity(prog.indexes.len());
    let mut new_indexes: Vec<IndexSpec> = Vec::with_capacity(prog.indexes.len());
    for spec in &prog.indexes {
        if let Some(set_sym) = spec.set {
            let mut key = Vec::new();
            key.extend_from_slice(&to_bytes(&set_sym));
            key.extend_from_slice(&to_bytes(&prog.pats[spec.pat as usize]));
            key.push(u8::from(spec.keyed));
            key.extend_from_slice(&to_bytes(&spec.stop_kinds));
            if let Some(stop) = spec.stop {
                key.push(1);
                key.extend_from_slice(&to_bytes(&prog.pats[stop as usize]));
            } else {
                key.push(0);
            }
            if let Some(by) = spec.by {
                key.push(1);
                key.extend_from_slice(&func_sig(prog, by, &mut sig_memo));
            } else {
                key.push(0);
            }
            let id = *canon_map.entry(key).or_insert_with(|| {
                let next = new_indexes.len() as u16;
                new_indexes.push(spec.clone());
                next
            });
            new_indexes[id as usize]
                .emit_scopes
                .extend_from_slice(&prog.scope_sees[spec.scope as usize]);
            new_indexes[id as usize].read_scopes.push(spec.scope);
            remap.push(id);
        } else {
            let next = new_indexes.len() as u16;
            new_indexes.push(spec.clone());
            remap.push(next);
        }
    }
    for spec in &mut new_indexes {
        spec.emit_scopes.sort_unstable();
        spec.emit_scopes.dedup();
        spec.read_scopes.sort_unstable();
        spec.read_scopes.dedup();
    }
    for op in &mut prog.code {
        if let Op::Query { index, .. } = op {
            *index = remap[*index as usize];
        }
    }
    prog.indexes = new_indexes;
}

fn tarjan_scc(adj: &[Vec<u32>]) -> (Vec<Vec<u32>>, Vec<usize>) {
    struct State<'a> {
        adj: &'a [Vec<u32>],
        next_idx: u32,
        index: Vec<u32>,
        low: Vec<u32>,
        on_stack: Vec<bool>,
        stack: Vec<u32>,
        sccs: Vec<Vec<u32>>,
        scc_of: Vec<usize>,
    }
    fn dfs(st: &mut State<'_>, v: u32) {
        let vu = v as usize;
        let idx = st.next_idx;
        st.next_idx += 1;
        st.index[vu] = idx;
        st.low[vu] = idx;
        st.stack.push(v);
        st.on_stack[vu] = true;
        for &w in &st.adj[vu] {
            let wu = w as usize;
            if st.index[wu] == u32::MAX {
                dfs(st, w);
                st.low[vu] = st.low[vu].min(st.low[wu]);
            } else if st.on_stack[wu] {
                st.low[vu] = st.low[vu].min(st.index[wu]);
            }
        }
        if st.low[vu] == st.index[vu] {
            let scc_id = st.sccs.len();
            let mut comp = Vec::new();
            while let Some(w) = st.stack.pop() {
                st.on_stack[w as usize] = false;
                st.scc_of[w as usize] = scc_id;
                comp.push(w);
                if w == v {
                    break;
                }
            }
            st.sccs.push(comp);
        }
    }
    let n = adj.len();
    let mut st = State {
        adj,
        next_idx: 0,
        index: vec![u32::MAX; n],
        low: vec![0; n],
        on_stack: vec![false; n],
        stack: Vec::new(),
        sccs: Vec::new(),
        scc_of: vec![0; n],
    };
    for v in 0..n as u32 {
        if st.index[v as usize] == u32::MAX {
            dfs(&mut st, v);
        }
    }
    (st.sccs, st.scc_of)
}

pub fn analyze(prog: &mut Program) {
    dedup_set_indexes(prog);

    let parse_sym = Sym::inline("parse");
    let walk_sets: FxHashSet<Sym> = prog
        .phases
        .iter()
        .flat_map(|p| p.walks.iter().copied())
        .collect();
    let const_non_local: Vec<bool> = prog
        .consts
        .iter()
        .map(|vs| {
            vs.iter()
                .any(|v| matches!(v, Val::Str(s) if walk_sets.contains(s)))
        })
        .collect();
    let sc = Scanner {
        prog,
        impure: prog
            .native_names
            .iter()
            .map(|s| IMPURE_NATIVES.contains(s))
            .collect(),
    };
    let func_count = prog.funcs.len();
    let mut used_edge_slots: Vec<u16> = Vec::new();
    let mut infos: Vec<FuncInfo> = Vec::with_capacity(func_count);

    for fid in 0..func_count {
        let meta = &prog.funcs[fid];
        let (mut callees, mut eff) = (Vec::new(), Effects::default());
        let (mut has_iter, mut has_query, mut body_ops) = (false, false, 0u32);
        let ops = if let Some(cid) = meta.const_lit {
            eff.non_local |= const_non_local[cid as usize];
            &[][..]
        } else {
            &prog.code[meta.entry as usize..(meta.entry + meta.len) as usize]
        };
        for &op in ops {
            body_ops += 1;
            match op {
                Op::Ret => break,
                Op::Const(cid) => eff.non_local |= const_non_local[cid as usize],
                Op::Call { func, .. } => callees.push(func),
                Op::Iter { .. } => has_iter = true,
                Op::Match { pat, .. } => sc.pat(pat, false, &mut callees, &mut eff),
                Op::Build(pat) => sc.pat(pat, true, &mut callees, &mut eff),
                Op::Nav(NavOp::Edge { kind, slot, .. }) => {
                    eff.reads_edges |= edge_bit(kind);
                    record_edge_slot(&mut used_edge_slots, kind, slot);
                }
                Op::Nav(NavOp::Tag(idx)) => {
                    eff.reads_tags.insert(prog.syms[idx as usize]);
                }
                Op::Query { index, .. } => {
                    has_query = true;
                    let spec = &prog.indexes[index as usize];
                    if let Some(set_sym) = spec.set {
                        eff.reads_sets.insert(set_sym);
                        eff.used_indexes.insert(index);
                    }
                    sc.index(spec, &mut callees, &mut eff);
                }
                Op::Emit(EmitOp::Edge { kind, .. }) => eff.writes_edges |= edge_bit(kind),
                Op::Emit(EmitOp::Kv { .. }) => eff.emits_out = true,
                Op::Leaf { id, .. } => {
                    eff.non_local |= sc.impure[id as usize];
                    eff.mutates_tree |= prog.native_names[id as usize] == parse_sym;
                }
                _ => {}
            }
        }
        let prologue = u32::from(matches!(
            ops.get(3),
            Some(Op::Branch {
                cond: BranchCond::Multi,
                ..
            })
        )) * 4;
        callees.sort_unstable();
        callees.dedup();
        infos.push(FuncInfo {
            callees,
            eff,
            op_count: body_ops.saturating_sub(prologue),
            has_iter,
            has_query,
        });
    }

    let adj: Vec<Vec<u32>> = infos.iter().map(|i| i.callees.clone()).collect();
    let (sccs, scc_of) = tarjan_scc(&adj);
    let mut scc_eff: Vec<Effects> = vec![Effects::default(); sccs.len()];
    let mut is_cyclic = vec![false; func_count];

    for (scc_id, comp) in sccs.iter().enumerate() {
        let mut combined = Effects::default();
        for &fid in comp {
            let info = &infos[fid as usize];
            is_cyclic[fid as usize] = comp.len() > 1 || info.callees.binary_search(&fid).is_ok();
            combined.merge(&info.eff);
            for &callee in &info.callees {
                let c_scc = scc_of[callee as usize];
                if c_scc != scc_id {
                    combined.merge(&scc_eff[c_scc]);
                }
            }
        }
        scc_eff[scc_id] = combined;
    }

    let index_reads: Vec<(FxHashSet<Sym>, u64)> = prog
        .indexes
        .iter()
        .map(|spec| {
            let (mut callees, mut eff) = (Vec::new(), Effects::default());
            sc.index(spec, &mut callees, &mut eff);
            for callee in callees {
                eff.merge(&scc_eff[scc_of[callee as usize]]);
            }
            (eff.reads_tags, eff.reads_edges)
        })
        .collect();

    let local_count = (0..prog.phases.len())
        .take_while(|&idx| {
            let phase = &prog.phases[idx];
            phase.exclusive
                && phase.walks.len() == 1
                && phase.walks == prog.phases[0].walks
                && phase_cases(prog, idx).all(|case| {
                    if !scc_eff[scc_of[case.body as usize]].is_local() {
                        return false;
                    }
                    let (mut pat_callees, mut pat_eff) = (Vec::new(), Effects::default());
                    sc.pat(case.pat, false, &mut pat_callees, &mut pat_eff);
                    pat_eff.is_local()
                        && pat_callees
                            .iter()
                            .all(|&fid| scc_eff[scc_of[fid as usize]].is_local())
                })
        })
        .count();
    let impure = sc.impure;

    for fid in 0..func_count {
        let meta = &mut prog.funcs[fid];
        let eff = &scc_eff[scc_of[fid]];
        if meta.name.is_empty() || eff.emits_out {
            meta.flags = 0;
            continue;
        }
        let info = &infos[fid];
        let cyclic = is_cyclic[fid];
        let non_trivial = cyclic
            || info.has_iter
            || info.has_query
            || eff.reads_edges != 0
            || !info.callees.is_empty()
            || info.op_count > 12;
        meta.flags =
            (u8::from(cyclic) * FUNC_CYCLIC) | (u8::from(eff.is_pure() && non_trivial) * FUNC_MEMO);
    }

    if local_count > 0 {
        prog.phases[0].local = true;
        if local_count > 1 {
            prog.phases[0].name = prog.phases[..local_count]
                .iter()
                .map(|p| p.name.as_str())
                .collect::<Vec<_>>()
                .join("+");
            for scope_passes in &mut prog.passes {
                let mut merged = Vec::new();
                for (stage, passes) in scope_passes.drain(0..local_count).enumerate() {
                    for mut pass in passes {
                        pass.stage = stage as u8;
                        merged.push(pass);
                    }
                }
                scope_passes.insert(0, merged);
            }
            prog.phases[0].max_stage = prog
                .passes
                .iter()
                .flat_map(|sp| &sp[0])
                .map(|p| p.stage)
                .max()
                .unwrap_or(0);
            prog.phases.drain(1..local_count);
        }
    }

    let phase_count = prog.phases.len();
    let sc = Scanner { prog, impure };
    let mut phase_eff = Vec::with_capacity(phase_count);
    for phase_idx in 0..phase_count {
        let mut eff = Effects::default();
        for case in phase_cases(prog, phase_idx) {
            let mut pat_callees = Vec::new();
            sc.pat(case.pat, false, &mut pat_callees, &mut eff);
            for fid in pat_callees.into_iter().chain([case.body]) {
                eff.merge(&scc_eff[scc_of[fid as usize]]);
            }
        }
        phase_eff.push(eff);
    }

    for (phase, eff) in prog.phases.iter_mut().zip(&phase_eff) {
        phase.writes_edges = eff.writes_edges != 0;
        let reads_own_set = eff.reads_sets.iter().any(|s| phase.walks.contains(s));
        phase.self_edge_mask = eff.writes_edges & eff.reads_edges;
        phase.fixpoint = phase.self_edge_mask != 0 || (eff.mutates_tree && reads_own_set);
        phase.emit_indexes.clear();
    }

    let mut next_kind = prog
        .code
        .iter()
        .filter_map(|&op| match op {
            Op::Nav(NavOp::Edge { kind, .. }) | Op::Emit(EmitOp::Edge { kind, .. }) => Some(kind),
            _ => None,
        })
        .max()
        .unwrap_or(0)
        .max(255)
        + 1;
    for (idx, spec) in prog.indexes.iter_mut().enumerate() {
        let Some(set_sym) = spec.set else { continue };
        let idx_u16 = idx as u16;
        let Some(first_reader) =
            (0..phase_count).find(|&p| phase_eff[p].used_indexes.contains(&idx_u16))
        else {
            continue;
        };
        spec.kind = next_kind;
        next_kind += 1;
        let (reads_tags, reads_edges) = &index_reads[idx];
        let prod = if *reads_edges != 0 {
            (0..phase_count)
                .rev()
                .find(|&p| phase_eff[p].writes_edges & *reads_edges != 0)
                .and_then(|w| {
                    ((w + 1)..phase_count).find(|&p| prog.phases[p].walks.contains(&set_sym))
                })
        } else {
            (0..first_reader)
                .rev()
                .find(|&p| prog.phases[p].walks.contains(&set_sym))
                .or_else(|| (0..phase_count).find(|&p| prog.phases[p].walks.contains(&set_sym)))
        };
        if let Some(prod) = prod {
            prog.phases[prod].emit_indexes.push(idx_u16);
            prog.phases[prod].writes_edges = true;
            for p in (prod + 1)..phase_count {
                let pe = &phase_eff[p];
                if prog.phases[p].walks.contains(&set_sym)
                    && (pe.mutates_tree || pe.writes_tags.iter().any(|t| reads_tags.contains(t)))
                {
                    prog.phases[p].emit_indexes.push(idx_u16);
                    prog.phases[p].writes_edges = true;
                }
            }
        }
    }

    prog.used_edge_slots = used_edge_slots;
}
