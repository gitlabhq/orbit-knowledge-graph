use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::hash;
use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val, Vals, dedup, kind_bit};
use crate::program::{EmitOp, NavOp, Op, Pass, PatElem, SetOp};
use crate::session::{DepKey, SubtreeEntry};
use crate::tree::NONE;
use crate::vm::call_table::{CallTable, MemoFrame};
use crate::vm::index::{get_or_build_phase_index, index_subtree};
use crate::vm::pat::{build_pat, match_pat};
use crate::vm::view::{Args, View, Writes, sample_ns};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VmError(pub &'static str);

pub(crate) struct CallFrame {
    pub func: u32,
    pub bp: usize,
    pub pc: usize,
    pub entry: usize,
    pub arity: usize,
    pub locals: usize,
    pub memo: Option<MemoFrame>,
    pub cursors: SmallVec<[(u16, u32); 2]>,
}

pub(crate) struct BatchFrame {
    pub func: u32,
    pub bp: usize,
    pub items: Vals,
    pub next: usize,
    pub rest: SmallVec<[Vals; 3]>,
    pub out: Vals,
}

pub(crate) enum Frame {
    Call(CallFrame),
    Batch(BatchFrame),
}

#[inline]
fn extend_vals(dst: &mut Vals, src: Vals) {
    if src.is_empty() {
        return;
    }
    if dst.is_empty() {
        *dst = src;
    } else {
        dst.extend_from_slice(&src);
    }
}

#[inline]
fn collect_buckets<S: AsRef<[Loc]>>(
    buckets: &FxHashMap<Sym, S>,
    keys: Option<&[Sym]>,
    out: &mut Vals,
) {
    match keys {
        Some(keys) => {
            for key in keys {
                if let Some(locs) = buckets.get(key) {
                    out.extend(locs.as_ref().iter().copied().map(Val::Node));
                }
            }
        }
        None => {
            if let Some(locs) = buckets.get(&Sym::EMPTY) {
                out.extend(locs.as_ref().iter().copied().map(Val::Node));
            }
        }
    }
}

#[derive(Default)]
pub struct Vm {
    pub(crate) stack: Vec<Vals>,
    pub(crate) frames: Vec<Frame>,
    pub(crate) calls: CallTable,
}

impl Vm {
    fn pop_val(&mut self) -> Result<Vals, VmError> {
        self.stack.pop().ok_or(VmError("stack underflow"))
    }

    fn top_call_mut(&mut self) -> &mut CallFrame {
        match self.frames.last_mut() {
            Some(Frame::Call(frame)) => frame,
            _ => unreachable!("expected call frame"),
        }
    }

    fn unwind(&mut self, writes: &mut Writes) {
        while let Some(frame) = self.frames.pop() {
            let (bp, memo) = match frame {
                Frame::Call(call) => (call.bp, call.memo),
                Frame::Batch(batch) => (batch.bp, None),
            };
            self.stack.truncate(bp);
            if let Some(mut memo) = memo
                && self.calls.exit(writes, &mut memo).is_some()
                && memo.cyclic
            {
                self.calls.low = self.calls.low.min(memo.saved_low);
            }
        }
        self.stack.clear();
    }

    fn stack_label(&self, view: &View<'_>, leaf_func: Option<u32>, native: Option<u16>) -> String {
        let mut out = String::new();
        let push = |out: &mut String, prefix: &str, name: &str| {
            if !name.is_empty() {
                if !out.is_empty() {
                    out.push(';');
                }
                out.push_str(prefix);
                out.push_str(name);
            }
        };
        for frame in &self.frames {
            let fid = match frame {
                Frame::Call(c) => c.func,
                Frame::Batch(b) => b.func,
            };
            if let Some(meta) = view.plan.program.funcs.get(fid as usize) {
                push(&mut out, "", view.session.resolve(meta.name).as_str());
            }
        }
        if let Some(fid) = leaf_func
            && let Some(meta) = view.plan.program.funcs.get(fid as usize)
        {
            push(&mut out, "", view.session.resolve(meta.name).as_str());
        }
        if let Some(nid) = native
            && let Some(&sym) = view.plan.program.native_names.get(nid as usize)
        {
            push(&mut out, "native:", view.session.resolve(sym).as_str());
        }
        out
    }

    fn push_call(
        &mut self,
        view: &View<'_>,
        func: u32,
        bp: usize,
        argc: usize,
        memo: Option<MemoFrame>,
    ) -> Result<(), VmError> {
        let meta = view
            .plan
            .program
            .funcs
            .get(func as usize)
            .ok_or(VmError("bad func"))?;
        let locals = meta.locals as usize;
        let arity = argc.min(locals);
        self.stack.truncate(bp + arity);
        self.stack.resize_with(bp + locals, Vals::new);
        let entry = meta.entry as usize;
        self.frames.push(Frame::Call(CallFrame {
            func,
            bp,
            pc: entry,
            entry,
            arity,
            locals,
            memo,
            cursors: SmallVec::new(),
        }));
        Ok(())
    }

    fn start_single(
        &mut self,
        view: &View<'_>,
        writes: &mut Writes,
        func: u32,
        bp: usize,
        argc: usize,
    ) -> Result<Option<Vals>, VmError> {
        let meta = view
            .plan
            .program
            .funcs
            .get(func as usize)
            .ok_or(VmError("bad func"))?;
        let cyclic = meta.is_cyclic();
        let cache = meta.is_memo()
            && view.cache_memos
            && writes.local_clean()
            && view.session.memo_admit(func);
        if !cyclic && !cache {
            self.push_call(view, func, bp, argc, None)?;
            return Ok(None);
        }
        let started = writes.sample_now(view);
        match self.calls.begin(
            view,
            writes,
            func,
            &self.stack[bp..bp + argc],
            cache,
            cyclic,
            started,
        ) {
            Ok(memo) => {
                self.push_call(view, func, bp, argc, Some(memo))?;
                Ok(None)
            }
            Err((hit, outcome)) => {
                self.stack.truncate(bp);
                writes.note_call(view, func, outcome, 0, || {
                    self.stack_label(view, Some(func), None)
                });
                Ok(Some(hit))
            }
        }
    }

    fn invoke(
        &mut self,
        view: &View<'_>,
        writes: &mut Writes,
        func: u32,
        bp: usize,
        argc: usize,
    ) -> Result<Option<Vals>, VmError> {
        let meta = view
            .plan
            .program
            .funcs
            .get(func as usize)
            .ok_or(VmError("bad func"))?;
        if let Some(cid) = meta.const_lit {
            let val = view
                .plan
                .program
                .consts
                .get(cid as usize)
                .ok_or(VmError("bad const"))?
                .clone();
            self.stack.truncate(bp);
            return Ok(Some(val));
        }
        if !meta.is_lifted() {
            self.push_call(view, func, bp, argc, None)?;
            return Ok(None);
        }
        if argc > 0 && self.stack[bp].is_empty() {
            self.stack.truncate(bp);
            return Ok(Some(Vals::new()));
        }
        if argc == 0 || self.stack[bp].len() == 1 {
            return self.start_single(view, writes, func, bp, argc);
        }
        let mut drained = self.stack.drain(bp..bp + argc);
        let items = drained.next().unwrap_or_default();
        let rest: SmallVec<[Vals; 3]> = drained.collect();
        self.frames.push(Frame::Batch(BatchFrame {
            func,
            bp,
            items,
            next: 0,
            rest,
            out: Vals::new(),
        }));
        Ok(None)
    }

    fn deliver(&mut self, mut val: Vals) -> Option<Vals> {
        loop {
            match self.frames.last_mut() {
                None => return Some(val),
                Some(Frame::Call(_)) => {
                    self.stack.push(val);
                    return None;
                }
                Some(Frame::Batch(batch)) => {
                    extend_vals(&mut batch.out, val);
                    if batch.next < batch.items.len() {
                        return None;
                    }
                    let Frame::Batch(batch) = self.frames.pop().expect("batch") else {
                        unreachable!()
                    };
                    self.stack.truncate(batch.bp);
                    val = dedup(batch.out);
                }
            }
        }
    }

    fn finish_and_deliver(
        &mut self,
        view: &View<'_>,
        writes: &mut Writes,
        got: Vals,
    ) -> Result<Option<Vals>, VmError> {
        if self.finish_frame(view, writes, got)? {
            return Ok(None);
        }
        let val = self.stack.pop().unwrap_or_default();
        Ok(self.deliver(val))
    }

    fn finish_frame(
        &mut self,
        view: &View<'_>,
        writes: &mut Writes,
        got: Vals,
    ) -> Result<bool, VmError> {
        let cut = writes.is_cut();
        let Some(Frame::Call(top)) = self.frames.last_mut() else {
            return Err(VmError("stack underflow"));
        };
        if let Some(memo) = top.memo.as_mut()
            && memo.depth != usize::MAX
            && !cut
            && self.calls.busy[memo.depth].reentered
            && self.calls.busy[memo.depth].value != got
        {
            memo.had_cycle = true;
            self.calls.clear_cycles();
            self.calls.busy[memo.depth].value = got;
            self.calls.busy[memo.depth].reentered = false;
            writes.rollback_memo(memo.wrote_mark, memo.out_mark, memo.dep);
            self.stack.truncate(top.bp + top.locals);
            self.stack[top.bp + top.arity..top.bp + top.locals]
                .iter_mut()
                .for_each(Vals::clear);
            top.cursors.clear();
            top.pc = top.entry;
            return Ok(true);
        }
        let Frame::Call(call) = self.frames.pop().expect("frame") else {
            unreachable!()
        };
        self.stack.truncate(call.bp);
        if let Some(memo) = call.memo {
            let (func, outcome, ns) = self.calls.complete(view, writes, memo, &got);
            writes.note_call(view, func, outcome, ns, || {
                self.stack_label(view, Some(func), None)
            });
        }
        self.stack.push(got);
        Ok(false)
    }

    pub(crate) fn run_func(
        &mut self,
        view: &View<'_>,
        writes: &mut Writes,
        func: u32,
        args: &[Vals],
    ) -> Result<Vals, VmError> {
        let bp = self.stack.len();
        self.stack.extend_from_slice(args);
        if let Some(hit) = self.invoke(view, writes, func, bp, args.len())? {
            return Ok(hit);
        }
        let program = &view.plan.program;
        loop {
            if !writes.tick(1) {
                self.unwind(writes);
                return Ok(Vals::new());
            }
            match self.frames.last_mut() {
                None => return Ok(self.stack.pop().unwrap_or_default()),
                Some(Frame::Batch(batch)) => {
                    if batch.next < batch.items.len() {
                        let (func, item, rest) =
                            (batch.func, batch.items[batch.next], batch.rest.clone());
                        batch.next += 1;
                        let bp = self.stack.len();
                        self.stack.push(item.one());
                        self.stack.extend_from_slice(&rest);
                        if let Some(hit) =
                            self.start_single(view, writes, func, bp, 1 + rest.len())?
                            && let Some(done) = self.deliver(hit)
                        {
                            return Ok(done);
                        }
                    } else {
                        let Frame::Batch(batch) = self.frames.pop().expect("batch") else {
                            unreachable!()
                        };
                        self.stack.truncate(batch.bp);
                        let out = dedup(batch.out);
                        if let Some(done) = self.deliver(out) {
                            return Ok(done);
                        }
                    }
                    continue;
                }
                Some(Frame::Call(_)) => {}
            }

            let (op, bp) = {
                let frame = self.top_call_mut();
                let op = *program.code.get(frame.pc).ok_or(VmError("bad pc"))?;
                frame.pc += 1;
                (op, frame.bp)
            };

            match op {
                Op::Const(cid) => {
                    self.stack.push(
                        program
                            .consts
                            .get(cid as usize)
                            .ok_or(VmError("bad const"))?
                            .clone(),
                    );
                }
                Op::Load(slot) => {
                    self.stack.push(
                        self.stack
                            .get(bp + slot as usize)
                            .ok_or(VmError("bad local"))?
                            .clone(),
                    );
                }
                Op::Store(slot) => {
                    let val = self.pop_val()?;
                    *self
                        .stack
                        .get_mut(bp + slot as usize)
                        .ok_or(VmError("bad local"))? = val;
                    if let Some(entry) = self
                        .top_call_mut()
                        .cursors
                        .iter_mut()
                        .find(|(s, _)| *s == slot)
                    {
                        entry.1 = 0;
                    }
                }
                Op::Dup => self
                    .stack
                    .push(self.stack.last().ok_or(VmError("stack underflow"))?.clone()),
                Op::Pop => {
                    self.pop_val()?;
                }
                Op::Jump(target) => self.top_call_mut().pc = target as usize,
                Op::Branch { empty, target } => {
                    if self.pop_val()?.is_empty() == empty {
                        self.top_call_mut().pc = target as usize;
                    }
                }
                Op::Iter { iter, elem, done } => {
                    let (iter_idx, elem_idx) = (bp + iter as usize, bp + elem as usize);
                    let len = self.stack.get(iter_idx).ok_or(VmError("bad local"))?.len();
                    let pos = {
                        let cursors = &mut self.top_call_mut().cursors;
                        if let Some(entry) = cursors.iter_mut().find(|(s, _)| *s == iter) {
                            let cur = entry.1 as usize;
                            (cur < len).then(|| {
                                entry.1 += 1;
                                cur
                            })
                        } else if len > 0 {
                            cursors.push((iter, 1));
                            Some(0)
                        } else {
                            None
                        }
                    };
                    if let Some(cur) = pos {
                        *self.stack.get_mut(elem_idx).ok_or(VmError("bad local"))? =
                            self.stack[iter_idx][cur].one();
                    } else {
                        self.stack[iter_idx].clear();
                        let frame = self.top_call_mut();
                        if let Some(idx) = frame.cursors.iter().position(|&(s, _)| s == iter) {
                            frame.cursors.swap_remove(idx);
                        }
                        frame.pc = done as usize;
                    }
                }
                Op::Call { func, argc } => {
                    let argc = argc as usize;
                    if self.stack.len() < argc {
                        return Err(VmError("stack underflow"));
                    }
                    let call_bp = self.stack.len() - argc;
                    if let Some(hit) = self.invoke(view, writes, func, call_bp, argc)?
                        && let Some(done) = self.deliver(hit)
                    {
                        return Ok(done);
                    }
                }
                Op::Ret => {
                    let got = self.pop_val()?;
                    if let Some(done) = self.finish_and_deliver(view, writes, got)? {
                        return Ok(done);
                    }
                }
                Op::Set(set_op) => {
                    let rhs = self.pop_val()?;
                    let mut lhs = self.pop_val()?;
                    match set_op {
                        SetOp::Extend => extend_vals(&mut lhs, rhs),
                        SetOp::Union => {
                            extend_vals(&mut lhs, rhs);
                            lhs = dedup(lhs);
                        }
                        SetOp::Intersect | SetOp::Difference => {
                            let keep = set_op == SetOp::Intersect;
                            if lhs.len() > 16 && rhs.len() > 16 {
                                let set: FxHashSet<Val> = rhs.iter().copied().collect();
                                lhs.retain(|val| set.contains(val) == keep);
                            } else {
                                lhs.retain(|val| rhs.contains(val) == keep);
                            }
                            lhs = dedup(lhs);
                        }
                    }
                    self.stack.push(lhs);
                }
                Op::Match { pat, fail } => {
                    let pat_meta = program.pats.get(pat as usize).ok_or(VmError("bad pat"))?;
                    let ok = match self.pop_val()?.first().copied().and_then(Val::loc) {
                        Some(loc) => match_pat(
                            view,
                            writes,
                            &mut self.stack,
                            pat,
                            bp,
                            pat_meta.caps as usize,
                            loc,
                            (pat_meta.up_depth > 0).then_some(loc),
                            true,
                            &mut |w, f, a| eval_detached(view, w, f, a),
                        )
                        .is_some(),
                        None => matches!(pat_meta.elem, PatElem::Any),
                    };
                    if !ok {
                        self.top_call_mut().pc = fail as usize;
                    }
                }
                Op::Build(pat) => {
                    if (pat as usize) >= program.pats.len() {
                        return Err(VmError("bad pat"));
                    }
                    self.stack
                        .push(build_pat(view, writes, &self.stack, pat, bp));
                }
                Op::Nav(nav) => {
                    let src = self.pop_val()?;
                    let out = exec_nav(view, writes, nav, src, &self.stack, bp);
                    self.stack.push(out);
                }
                Op::Query { index, keyed } => {
                    let spec = program
                        .indexes
                        .get(index as usize)
                        .ok_or(VmError("bad index"))?;
                    let keys: Option<SmallVec<[Sym; 4]>> = if keyed {
                        Some(
                            self.pop_val()?
                                .into_iter()
                                .map(|k| view.symbol(writes, k))
                                .collect(),
                        )
                    } else {
                        None
                    };
                    let mut out = Vals::new();
                    if spec.set.is_some() {
                        if let Some(slot) = view.indexes.get(index as usize) {
                            let pi = get_or_build_phase_index(
                                slot,
                                view.plan,
                                view.phase_idx as usize,
                                view.session,
                                index,
                                eval_detached,
                            );
                            writes.read_key(DepKey::Set(pi.set, pi.group));
                            if !pi.empty {
                                collect_buckets(&pi.buckets, keys.as_deref(), &mut out);
                            }
                        }
                    } else {
                        let target = self.pop_val()?;
                        if keys.as_ref().is_none_or(|ks| !ks.is_empty()) {
                            let caps_len = program.pats[spec.pat as usize].caps as usize;
                            let cacheable = view.cache_memos && writes.local_clean();
                            for loc in view.roots(&target) {
                                writes.read_key(DepKey::Tree(loc.tree));
                                let caps = &self.stack[bp..bp + caps_len];
                                if cacheable {
                                    let cache_key = if caps.is_empty() {
                                        hash(&(index, loc))
                                    } else {
                                        hash(&(index, loc, caps))
                                    };
                                    if let Some(entry) =
                                        view.session.subtree_get(cache_key).filter(|e| {
                                            e.index == index
                                                && e.loc == loc
                                                && e.caps.as_slice() == caps
                                        })
                                    {
                                        writes.push_dep_memo(Arc::clone(&entry.deps));
                                        collect_buckets(&entry.buckets, keys.as_deref(), &mut out);
                                    } else {
                                        let dep = writes.push_dep_frame();
                                        let raw = index_subtree(
                                            view,
                                            writes,
                                            spec,
                                            loc,
                                            caps,
                                            &mut |w, f, a| eval_detached(view, w, f, a),
                                        );
                                        let buckets: FxHashMap<Sym, Box<[Loc]>> = raw
                                            .into_iter()
                                            .map(|(k, v)| (k, v.into_boxed_slice()))
                                            .collect();
                                        collect_buckets(&buckets, keys.as_deref(), &mut out);
                                        if !writes.is_cut() && writes.local_clean() {
                                            let deps = writes.finish_dep_frame(dep);
                                            let entry = Arc::new(SubtreeEntry {
                                                index,
                                                loc,
                                                caps: caps.into(),
                                                buckets,
                                                deps,
                                            });
                                            view.session.subtree_put(cache_key, entry);
                                        } else {
                                            writes.restore_dep_frame(dep);
                                        }
                                    }
                                } else {
                                    let buckets = index_subtree(
                                        view,
                                        writes,
                                        spec,
                                        loc,
                                        caps,
                                        &mut |w, f, a| eval_detached(view, w, f, a),
                                    );
                                    collect_buckets(&buckets, keys.as_deref(), &mut out);
                                }
                            }
                        }
                    }
                    self.stack.push(dedup(out));
                }
                Op::Emit(EmitOp::Edge { kind, argc }) => {
                    let argc = argc as usize;
                    if argc < 2 || self.stack.len() < argc {
                        return Err(VmError("stack underflow"));
                    }
                    let start = self.stack.len() - argc;
                    let raw: SmallVec<[Vals; 4]> = self.stack.drain(start..).collect();
                    if !raw[0].is_empty() && !raw[1].is_empty() {
                        let mut rows: SmallVec<[SmallVec<[Val; 4]>; 2]> =
                            smallvec::smallvec![SmallVec::new()];
                        for vals in &raw[2..] {
                            let slice: &[Val] = if vals.is_empty() {
                                &[Val::Str(Sym::EMPTY)]
                            } else {
                                vals.as_slice()
                            };
                            rows = rows
                                .iter()
                                .flat_map(|row| {
                                    slice.iter().map(move |&val| {
                                        let mut next = row.clone();
                                        next.push(val);
                                        next
                                    })
                                })
                                .collect();
                        }
                        for to_loc in raw[1].iter().filter_map(|v| v.loc()) {
                            for from_loc in raw[0].iter().filter_map(|v| v.loc()) {
                                for row in &rows {
                                    writes.link(view, kind, from_loc, to_loc, row);
                                }
                            }
                        }
                    }
                }
                Op::Emit(EmitOp::Kv { keys_start, count }) => {
                    let count = count as usize;
                    if self.stack.len() < count {
                        return Err(VmError("stack underflow"));
                    }
                    let start = self.stack.len() - count;
                    let raw: SmallVec<[Vals; 8]> = self.stack.drain(start..).collect();
                    let ks = keys_start as usize;
                    writes.write_kv(view, &program.syms[ks..ks + count], &raw);
                }
                Op::Leaf { id, argc } => {
                    let argc = argc as usize;
                    let native = *view
                        .plan
                        .natives
                        .get(id as usize)
                        .ok_or(VmError("bad native"))?;
                    if self.stack.len() < argc {
                        return Err(VmError("stack underflow"));
                    }
                    let start = self.stack.len() - argc;
                    let raw: SmallVec<[Vals; 4]> = self.stack.drain(start..).collect();
                    let started = writes.sample_now(view);
                    let result = native(view, writes, &Args(&raw));
                    if let Some(started) = started {
                        writes.note_leaf(view, id, sample_ns(started), || {
                            self.stack_label(view, None, Some(id))
                        });
                    }
                    self.stack.push(result);
                }
            }
        }
    }

    pub(crate) fn run_pass(
        &mut self,
        view: &View<'_>,
        writes: &mut Writes,
        at: Loc,
        pass: &Pass,
    ) -> bool {
        let (item_id, top_down) = (at.tree, !pass.bottom_up);
        let (start, mut node_id, born_cutoff) = {
            let tree = view.tree(writes, item_id);
            if pass.any_kind.is_empty()
                && ((tree.kind_mask & pass.kind_mask) == 0
                    || !tree.vocab.iter().any(|k| pass.by_kind.contains_key(k)))
            {
                return false;
            }
            let start = if at.node == NONE { tree.root } else { at.node };
            (start, tree.begin(start, top_down), tree.nodes.len() as u32)
        };
        let mut changed = false;
        while node_id != NONE && !writes.is_cut() {
            let (kind, skip) = {
                let tree = view.tree(writes, item_id);
                (
                    tree.kind(node_id),
                    node_id >= born_cutoff || tree.mounted(node_id),
                )
            };
            let candidates = if skip {
                &[][..]
            } else if (pass.kind_mask & kind_bit(kind)) != 0 {
                pass.by_kind
                    .get(&kind)
                    .map_or(pass.any_kind.as_slice(), Vec::as_slice)
            } else {
                pass.any_kind.as_slice()
            };
            if candidates.is_empty() {
                node_id = view.tree(writes, item_id).step(node_id, start, top_down);
                continue;
            }
            let mut next_override = None;
            for group_run in candidates.chunk_by(|a, b| a.0 == b.0) {
                let group = &pass.groups[group_run[0].0 as usize];
                let loc = Loc::new(item_id, node_id);
                writes.anchor = loc;
                let mut vals = Vals::new();
                for &(_, case_idx) in group_run {
                    let case = &group[case_idx as usize];
                    let locals = view.plan.program.pats[case.pat as usize].locals as usize;
                    self.stack.clear();
                    if match_pat(
                        view,
                        writes,
                        &mut self.stack,
                        case.pat,
                        0,
                        0,
                        loc,
                        Some(loc),
                        true,
                        &mut |w, f, a| eval_detached(view, w, f, a),
                    )
                    .is_some()
                    {
                        let args: SmallVec<[Vals; 4]> = self.stack[..locals].into();
                        self.stack.clear();
                        vals = self
                            .run_func(view, writes, case.body, &args)
                            .unwrap_or_default();
                        if !vals.is_empty() {
                            break;
                        }
                    }
                }
                self.stack.clear();
                let replacement: SmallVec<[u32; 4]> = vals
                    .iter()
                    .filter_map(|v| v.loc())
                    .filter(|l| l.tree == item_id)
                    .map(|l| l.node)
                    .collect();
                if replacement.is_empty() || replacement.as_slice() == [node_id] {
                    continue;
                }
                writes.apply_staged(view);
                writes.mutated = true;
                self.calls.clear_cycles();
                self.calls.clear_local();
                writes
                    .local_tree_mut(view.session, item_id)
                    .replace(node_id, &replacement);
                next_override = Some(replacement[0]);
                changed = true;
                break;
            }
            if writes.apply_staged(view) {
                self.calls.clear_cycles();
                self.calls.clear_local();
            }
            let tree = view.tree(writes, item_id);
            node_id = match next_override {
                Some(first_new) if pass.bottom_up => tree.step(first_new, start, false),
                Some(first_new) => first_new,
                None => tree.step(node_id, start, top_down),
            };
        }
        changed
    }
}

pub(crate) fn eval_detached(
    view: &View<'_>,
    writes: &mut Writes,
    func: u32,
    args: &[Vals],
) -> Vals {
    Vm::default()
        .run_func(view, writes, func, args)
        .unwrap_or_default()
}

fn exec_reach(
    view: &View<'_>,
    writes: &mut Writes,
    spec_id: u16,
    mut level: Vals,
    stack: &[Vals],
    bp: usize,
) -> Vals {
    let spec = view.plan.program.reaches[spec_id as usize];
    let (mut seen, mut out, mut scratch) = (FxHashSet::default(), Vals::new(), Vec::new());
    for hop in 0..spec.depth.map_or(usize::MAX, usize::from) {
        if level.is_empty() || writes.is_cut() {
            break;
        }
        let mut next = Vals::new();
        for val in level {
            if !writes.tick(1) {
                break;
            }
            if hop > 0
                && let Some(stop_pat) = spec.stop
                && let Some(loc) = val.loc()
            {
                let stop_caps = view.plan.program.pats[stop_pat as usize].caps as usize;
                scratch.clear();
                scratch.extend_from_slice(&stack[bp..bp + stop_caps]);
                if match_pat(
                    view,
                    writes,
                    &mut scratch,
                    stop_pat,
                    0,
                    stop_caps,
                    loc,
                    None,
                    false,
                    &mut |w, f, a| eval_detached(view, w, f, a),
                )
                .is_some()
                {
                    continue;
                }
            }
            extend_vals(
                &mut next,
                exec_nav(view, writes, spec.nav, val.one(), stack, bp),
            );
        }
        next.retain(|val| seen.insert(*val));
        if next.is_empty() {
            break;
        }
        out.extend_from_slice(&next);
        level = next;
    }
    out
}

fn exec_nav(
    view: &View<'_>,
    writes: &mut Writes,
    nav: NavOp,
    src: Vals,
    stack: &[Vals],
    bp: usize,
) -> Vals {
    if src.is_empty() {
        return Vals::new();
    }
    if let NavOp::Reach(spec_id) = nav {
        return exec_reach(view, writes, spec_id, src, stack, bp);
    }
    let mut expanded = src.len() > 1;
    let allow_roots = !matches!(nav, NavOp::Root | NavOp::Tag(_));
    let sym = match nav {
        NavOp::Tag(sid) | NavOp::Child(sid) => view.plan.program.syms[sid as usize],
        _ => Sym::EMPTY,
    };
    let mut out = Vals::new();
    let mut emit = |writes: &mut Writes, loc: Loc| match nav {
        NavOp::Root => out.push(Val::Node(view.root_of(writes, loc))),
        NavOp::Tag(_) => out.extend(view.node_tag(writes, loc, sym)),
        NavOp::Parent => out.extend(view.up(writes, loc, 1).map(Val::Node)),
        NavOp::Scope => out.extend(view.scope_owner(writes, loc).map(Val::Node)),
        NavOp::Children => {
            writes.read_key(DepKey::Tree(loc.tree));
            out.extend(
                view.tree(writes, loc.tree)
                    .kids(loc.node)
                    .map(|k| Val::Node(Loc::new(loc.tree, k))),
            );
        }
        NavOp::Child(_) => {
            writes.read_key(DepKey::Tree(loc.tree));
            let tree = view.tree(writes, loc.tree);
            out.extend(
                tree.kids(loc.node)
                    .filter(|&k| tree.field(k) == sym)
                    .map(|k| Val::Node(Loc::new(loc.tree, k))),
            );
        }
        NavOp::Edge {
            kind,
            slot,
            without,
        } => {
            for (to, attrs) in view.edges(writes, kind, loc, slot as usize) {
                if without == u8::MAX
                    || attrs
                        .get(without as usize)
                        .is_none_or(|v| *v == Val::Str(Sym::EMPTY))
                {
                    out.push(Val::Node(to));
                }
            }
        }
        NavOp::Reach(_) => unreachable!(),
    };
    'outer: for val in src {
        if let Some(loc) = val.loc() {
            if expanded && !matches!(nav, NavOp::Root) && !writes.tick(1) {
                break;
            }
            emit(writes, loc);
        } else if allow_roots && matches!(val, Val::Str(_)) {
            expanded = true;
            for loc in view.roots(&[val]) {
                if !writes.tick(1) {
                    break 'outer;
                }
                emit(writes, loc);
            }
        }
    }
    if expanded && out.len() > 1 {
        dedup(out)
    } else {
        out
    }
}
