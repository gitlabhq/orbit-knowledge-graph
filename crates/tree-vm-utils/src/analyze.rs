use rustc_hash::{FxHashMap, FxHashSet};
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::program::{
    EmitOp, FUNC_CYCLIC, FUNC_LIFT, FUNC_MEMO, IndexSpec, NavOp, Op, PatElem, PatHead, PatText,
    Program,
};
use tree_vm_next::sst::to_bytes;

#[derive(Clone, Default)]
struct Effects {
    reads_edges: u64,
    writes_edges: u64,
    reads_tags: FxHashSet<Sym>,
    writes_tags: FxHashSet<Sym>,
    reads_sets: FxHashSet<Sym>,
    mutates_tree: bool,
    emits_out: bool,
}

impl Effects {
    fn merge(&mut self, other: &Self) {
        self.reads_edges |= other.reads_edges;
        self.writes_edges |= other.writes_edges;
        self.reads_tags.extend(other.reads_tags.iter().copied());
        self.writes_tags.extend(other.writes_tags.iter().copied());
        self.reads_sets.extend(other.reads_sets.iter().copied());
        self.mutates_tree |= other.mutates_tree;
        self.emits_out |= other.emits_out;
    }

    fn is_pure(&self) -> bool {
        !self.mutates_tree
            && self.writes_tags.is_empty()
            && self.writes_edges == 0
            && !self.emits_out
    }
}

struct FuncInfo {
    callees: Vec<u32>,
    eff: Effects,
    op_count: u32,
    has_iter: bool,
    has_query: bool,
    has_reach: bool,
}

fn edge_bit(kind: u16) -> u64 {
    if kind < 64 { 1u64 << kind } else { u64::MAX }
}

fn record_edge_slot(slots: &mut Vec<u16>, kind: u16, slot: u8) {
    let idx = kind as usize;
    if idx >= slots.len() {
        slots.resize(idx + 1, 0);
    }
    if slot < 16 {
        slots[idx] |= 1u16 << slot;
    } else {
        slots[idx] = u16::MAX;
    }
}

fn scan_pat_heads(heads: &[PatHead], callees: &mut Vec<u32>) {
    for head in heads {
        match head {
            PatHead::Hole(hole) => callees.push(hole.func),
            PatHead::Not(inner) => scan_pat_heads(inner, callees),
            _ => {}
        }
    }
}

fn scan_pat_elem(elem: &PatElem, is_build: bool, callees: &mut Vec<u32>, eff: &mut Effects) {
    match elem {
        PatElem::Node(heads, items) => {
            if is_build {
                eff.mutates_tree = true;
            }
            scan_pat_heads(heads, callees);
            for item in items {
                scan_pat_elem(&item.elem, is_build, callees, eff);
            }
        }
        PatElem::Alt(alts) => {
            for alt in alts {
                scan_pat_elem(alt, is_build, callees, eff);
            }
        }
        PatElem::Capture { test, rekind, .. } => {
            if is_build && rekind.is_some() {
                eff.mutates_tree = true;
            }
            if let Some((_, inner)) = test {
                scan_pat_elem(inner, is_build, callees, eff);
            }
        }
        PatElem::Slot(_, rekind) => {
            if is_build && rekind.is_some() {
                eff.mutates_tree = true;
            }
        }
        PatElem::Hole(hole, rekind) => {
            if is_build && rekind.is_some() {
                eff.mutates_tree = true;
            }
            callees.push(hole.func);
        }
        PatElem::Extend(_, items) => {
            for item in items {
                if is_build && !matches!(item.elem, PatElem::Tag(..)) {
                    eff.mutates_tree = true;
                }
                scan_pat_elem(&item.elem, is_build, callees, eff);
            }
        }
        PatElem::Tag(sym, text) => {
            if is_build {
                eff.writes_tags.insert(*sym);
            } else {
                eff.reads_tags.insert(*sym);
            }
            if let Some(PatText::Hole(hole)) = text {
                callees.push(hole.func);
            }
        }
        PatElem::Text(PatText::Hole(hole)) => callees.push(hole.func),
        PatElem::Any | PatElem::Text(_) => {}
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
                Op::Branch { empty, target } => {
                    out.push(14);
                    out.push(u8::from(empty));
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
                    let child = func_sig(prog, func, memo);
                    out.extend_from_slice(&(child.len() as u32).to_le_bytes());
                    out.extend_from_slice(&child);
                }
                Op::Nav(NavOp::Tag(idx)) => {
                    out.push(17);
                    out.extend_from_slice(&to_bytes(&prog.syms[idx as usize]));
                }
                Op::Nav(NavOp::Child(idx)) => {
                    out.push(18);
                    out.extend_from_slice(&to_bytes(&prog.syms[idx as usize]));
                }
                Op::Nav(NavOp::Reach(spec_id)) => {
                    out.push(19);
                    let spec = prog.reaches[spec_id as usize];
                    out.extend_from_slice(&to_bytes(&spec.nav));
                    out.extend_from_slice(&to_bytes(&spec.depth));
                    if let Some(sp) = spec.stop {
                        out.extend_from_slice(&to_bytes(&prog.pats[sp as usize]));
                    }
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
            key.extend_from_slice(&to_bytes(&prog.scope_sees[spec.scope as usize]));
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
            remap.push(id);
        } else {
            let next = new_indexes.len() as u16;
            new_indexes.push(spec.clone());
            remap.push(next);
        }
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

    let parse_sym = Sym::from_str("parse");
    let func_count = prog.funcs.len();
    let mut used_edge_slots: Vec<u16> = Vec::new();
    let mut infos: Vec<FuncInfo> = Vec::with_capacity(func_count);

    for fid in 0..func_count {
        let meta = &prog.funcs[fid];
        let mut callees = Vec::new();
        let mut eff = Effects::default();
        let (mut has_iter, mut has_query, mut has_reach) = (false, false, false);
        let ops = if meta.const_lit.is_some() {
            &[][..]
        } else {
            &prog.code[meta.entry as usize..(meta.entry + meta.len) as usize]
        };
        for &op in ops {
            match op {
                Op::Call { func, .. } => callees.push(func),
                Op::Iter { .. } => has_iter = true,
                Op::Match { pat, .. } => {
                    scan_pat_elem(&prog.pats[pat as usize].elem, false, &mut callees, &mut eff);
                }
                Op::Build(pat) => {
                    scan_pat_elem(&prog.pats[pat as usize].elem, true, &mut callees, &mut eff);
                }
                Op::Nav(NavOp::Edge { kind, slot, .. }) => {
                    eff.reads_edges |= edge_bit(kind);
                    record_edge_slot(&mut used_edge_slots, kind, slot);
                }
                Op::Nav(NavOp::Tag(idx)) => {
                    eff.reads_tags.insert(prog.syms[idx as usize]);
                }
                Op::Nav(NavOp::Reach(spec_id)) => {
                    has_reach = true;
                    let spec = prog.reaches[spec_id as usize];
                    match spec.nav {
                        NavOp::Edge { kind, slot, .. } => {
                            eff.reads_edges |= edge_bit(kind);
                            record_edge_slot(&mut used_edge_slots, kind, slot);
                        }
                        NavOp::Tag(idx) => {
                            eff.reads_tags.insert(prog.syms[idx as usize]);
                        }
                        _ => {}
                    }
                    if let Some(stop) = spec.stop {
                        scan_pat_elem(
                            &prog.pats[stop as usize].elem,
                            false,
                            &mut callees,
                            &mut eff,
                        );
                    }
                }
                Op::Query { index, .. } => {
                    has_query = true;
                    let spec = &prog.indexes[index as usize];
                    if let Some(set_sym) = spec.set {
                        eff.reads_sets.insert(set_sym);
                    }
                    scan_pat_elem(
                        &prog.pats[spec.pat as usize].elem,
                        false,
                        &mut callees,
                        &mut eff,
                    );
                    if let Some(by) = spec.by {
                        callees.push(by);
                    }
                    if let Some(stop) = spec.stop {
                        scan_pat_elem(
                            &prog.pats[stop as usize].elem,
                            false,
                            &mut callees,
                            &mut eff,
                        );
                    }
                }
                Op::Emit(EmitOp::Edge { kind, .. }) => {
                    eff.writes_edges |= edge_bit(kind);
                }
                Op::Emit(EmitOp::Out | EmitOp::Kv { .. }) => {
                    eff.emits_out = true;
                }
                Op::Leaf { id, .. } if prog.native_names[id as usize] == parse_sym => {
                    eff.mutates_tree = true;
                }
                _ => {}
            }
        }
        callees.sort_unstable();
        callees.dedup();
        infos.push(FuncInfo {
            callees,
            eff,
            op_count: ops.len() as u32,
            has_iter,
            has_query,
            has_reach,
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
            if comp.len() > 1 || info.callees.binary_search(&fid).is_ok() {
                is_cyclic[fid as usize] = true;
            }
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

    for fid in 0..func_count {
        let meta = &mut prog.funcs[fid];
        if meta.flags & FUNC_LIFT == 0 {
            continue;
        }
        let info = &infos[fid];
        let eff = &scc_eff[scc_of[fid]];
        let cyclic = is_cyclic[fid];
        let non_trivial = cyclic
            || info.has_iter
            || info.has_query
            || info.has_reach
            || eff.reads_edges != 0
            || !info.callees.is_empty()
            || info.op_count > 12;
        let mut flags = FUNC_LIFT;
        if cyclic {
            flags |= FUNC_CYCLIC;
        }
        if eff.is_pure() && non_trivial {
            flags |= FUNC_MEMO;
        }
        meta.flags = flags;
    }

    let index_eff: Vec<Effects> = prog
        .indexes
        .iter()
        .map(|spec| {
            let mut eff = Effects::default();
            let mut callees = Vec::new();
            scan_pat_elem(
                &prog.pats[spec.pat as usize].elem,
                false,
                &mut callees,
                &mut eff,
            );
            if let Some(by) = spec.by {
                callees.push(by);
            }
            if let Some(stop) = spec.stop {
                scan_pat_elem(
                    &prog.pats[stop as usize].elem,
                    false,
                    &mut callees,
                    &mut eff,
                );
            }
            for callee in callees {
                eff.merge(&scc_eff[scc_of[callee as usize]]);
            }
            eff
        })
        .collect();

    let phase_count = prog.phases.len();
    let mut phase_eff = vec![Effects::default(); phase_count];
    let mut phase_used_indexes: Vec<Vec<u16>> = vec![Vec::new(); phase_count];

    for phase_idx in 0..phase_count {
        let mut seen_funcs = FxHashSet::default();
        let mut work = Vec::new();
        let mut used_idx = FxHashSet::default();
        let mut eff = Effects::default();
        for case in prog
            .passes
            .iter()
            .flat_map(|sp| &sp[phase_idx])
            .flat_map(|pass| &pass.groups)
            .flatten()
        {
            let mut pat_callees = Vec::new();
            scan_pat_elem(
                &prog.pats[case.pat as usize].elem,
                false,
                &mut pat_callees,
                &mut eff,
            );
            for fid in pat_callees.into_iter().chain([case.body]) {
                if seen_funcs.insert(fid) {
                    work.push(fid);
                }
            }
        }
        while let Some(fid) = work.pop() {
            eff.merge(&scc_eff[scc_of[fid as usize]]);
            let meta = &prog.funcs[fid as usize];
            if meta.const_lit.is_none() {
                for &op in &prog.code[meta.entry as usize..(meta.entry + meta.len) as usize] {
                    if let Op::Query { index, .. } = op
                        && prog.indexes[index as usize].set.is_some()
                    {
                        used_idx.insert(index);
                    }
                }
            }
            for &callee in &infos[fid as usize].callees {
                if seen_funcs.insert(callee) {
                    work.push(callee);
                }
            }
        }
        let mut idx_reads_tags = FxHashSet::default();
        for &idx in &used_idx {
            eff.merge(&index_eff[idx as usize]);
            idx_reads_tags.extend(index_eff[idx as usize].reads_tags.iter().copied());
        }
        let mut ids: Vec<u16> = used_idx.into_iter().collect();
        ids.sort_unstable();
        phase_used_indexes[phase_idx] = ids;

        let phase = &mut prog.phases[phase_idx];
        phase.writes_edges = eff.writes_edges != 0;
        let reads_own_set = eff.reads_sets.iter().any(|s| phase.walks.contains(s));
        let tag_index_conflict = eff.writes_tags.iter().any(|t| idx_reads_tags.contains(t));
        phase.fixpoint = (eff.writes_edges & eff.reads_edges) != 0
            || (eff.mutates_tree && reads_own_set)
            || tag_index_conflict;
        phase_eff[phase_idx] = eff;
    }

    for phase in &mut prog.phases {
        phase.drop_indexes.clear();
    }
    for (idx, spec) in prog.indexes.iter().enumerate() {
        let Some(set_sym) = spec.set else { continue };
        let idx_u16 = idx as u16;
        let ie = &index_eff[idx];
        let mut cur_last: Option<usize> = None;
        for phase_idx in 0..phase_count {
            if phase_used_indexes[phase_idx]
                .binary_search(&idx_u16)
                .is_ok()
            {
                cur_last = Some(phase_idx);
            }
            let pe = &phase_eff[phase_idx];
            let killed = (pe.mutates_tree && prog.phases[phase_idx].walks.contains(&set_sym))
                || (pe.writes_edges & ie.reads_edges) != 0
                || pe.writes_tags.iter().any(|t| ie.reads_tags.contains(t));
            if killed && let Some(last) = cur_last.take() {
                prog.phases[last].drop_indexes.push(idx_u16);
            }
        }
        if let Some(last) = cur_last {
            prog.phases[last].drop_indexes.push(idx_u16);
        }
    }

    prog.used_edge_slots = used_edge_slots;
}
