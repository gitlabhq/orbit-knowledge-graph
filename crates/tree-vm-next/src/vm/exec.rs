use std::sync::Arc;

use rustc_hash::FxHashSet;
use smallvec::SmallVec;

use crate::base::hash;
use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val, Vals, dedup, dedup_by, hash_vals_128};
use crate::program::{Op, Outcome, SetOp, StepOp};
use crate::session::{DepKey, MemoDeps, MemoEntry, MemoKey};
use crate::vm::cx::{
    ActiveCall, Args, Batch, Capture, Cx, CycleEntry, Frame, MAX_REENTRY_DEPTH, Memo, ProfAcc,
};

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

fn memo_key(func: u32, scope: usize, phase: u16, batch: bool, args: &[Vals]) -> MemoKey {
    let single = args.iter().all(|a| a.len() == 1);
    let mut arg_vals: SmallVec<[Val; 2]> = SmallVec::new();
    if single {
        for arg in args {
            arg_vals.push(arg[0]);
        }
    } else {
        for (pos, arg) in args.iter().enumerate() {
            if pos > 0 {
                arg_vals.push(Val::Stop);
            }
            if arg.len() <= 4 {
                arg_vals.extend_from_slice(arg);
            } else {
                let d = hash_vals_128(arg);
                arg_vals.extend_from_slice(&[
                    Val::Node(Loc::new(u32::MAX, arg.len() as u32)),
                    Val::Int(d as i64),
                    Val::Int((d >> 64) as i64),
                ]);
            }
        }
    }
    MemoKey {
        func,
        scope: scope as u32,
        phase,
        batch,
        single,
        args: arg_vals,
    }
}

impl<'a> Cx<'a> {
    pub fn call_code(&mut self, code: Val, args: &[Vals]) -> Vals {
        let Val::Code(h) = code else {
            return Vals::new();
        };
        let c = &self.s.captures[h as usize];
        let (func, argc, bp) = (c.id, c.caps.len() + args.len(), self.s.stack.len());
        self.s.stack.extend_from_slice(&c.caps);
        self.s.stack.extend_from_slice(args);
        self.run_in_place(func, bp, argc)
    }

    pub fn match_pat(&mut self, pat_val: Val, at: Loc) -> bool {
        let Val::Pat(h) = pat_val else { return false };
        if self.s.reentry_depth >= MAX_REENTRY_DEPTH {
            self.s.cut_reason = "stack";
            return false;
        }
        let b = &self.s.captures[h as usize];
        let (pat_id, caps_len, bp) = (b.id, b.caps.len(), self.s.stack.len());
        self.s.stack.extend_from_slice(&b.caps);
        self.s.reentry_depth += 1;
        let ok = self.match_pat_raw(pat_id, bp, caps_len, at);
        self.s.reentry_depth -= 1;
        ok
    }

    pub(crate) fn call_closure_raw(&mut self, func: u32, caps: &[Vals], args: &[Vals]) -> Vals {
        let bp = self.s.stack.len();
        self.s.stack.extend_from_slice(caps);
        self.s.stack.extend_from_slice(args);
        self.run_in_place(func, bp, caps.len() + args.len())
    }

    pub(crate) fn run_in_place(&mut self, func: u32, bp: usize, argc: usize) -> Vals {
        if self.s.reentry_depth >= MAX_REENTRY_DEPTH {
            self.s.stack.truncate(bp);
            self.s.cut_reason = "stack";
            return Vals::new();
        }
        self.s.reentry_depth += 1;
        let stop = self.s.frames.len();
        self.invoke_in_place(func, bp, argc, stop);
        let out = self.exec_loop(stop);
        self.s.stack.truncate(bp);
        self.s.reentry_depth -= 1;
        out
    }

    fn push_frame_in_place(&mut self, func: u32, bp: usize, argc: usize, memo: Option<Memo>) {
        let meta = &self.plan.program.funcs[func as usize];
        let locals = meta.locals as usize;
        let arity = argc.min(locals);
        self.s.stack.truncate(bp + arity);
        self.s.stack.resize_with(bp + locals, Vals::new);
        let entry = meta.entry as usize;
        self.s.frames.push(Frame {
            func,
            bp,
            pc: entry,
            entry,
            arity,
            locals,
            cap_mark: self.s.captures.len(),
            memo,
            batch: u32::MAX,
        });
    }

    #[inline]
    fn should_memo(&self, func: u32) -> bool {
        !self.s.in_emit
            && self.cache_memos
            && self.local_clean()
            && self.session.memo.is_useful(func)
    }

    fn find_busy(&self, func: u32, call_hash: u64, key: &MemoKey) -> Option<usize> {
        if self.s.busy_counts.get(func as usize).copied().unwrap_or(0) == 0 {
            return None;
        }
        if self.s.busy_head.is_empty() {
            self.s
                .busy_hash
                .iter()
                .enumerate()
                .rev()
                .find(|&(pos, &bh)| bh == call_hash && self.s.busy[pos].key == *key)
                .map(|(pos, _)| pos)
        } else {
            let mut cur = self
                .s
                .busy_head
                .get(&call_hash)
                .copied()
                .unwrap_or(u32::MAX);
            while cur != u32::MAX {
                let pos = cur as usize;
                if self.s.busy[pos].key == *key {
                    return Some(pos);
                }
                cur = self.s.busy[pos].prev_hash;
            }
            None
        }
    }

    #[inline]
    fn inc_busy(&mut self, func: usize) {
        if func >= self.s.busy_counts.len() {
            self.s.busy_counts.resize(func + 1, 0);
        }
        self.s.busy_counts[func] += 1;
    }

    fn push_busy(&mut self, call_hash: u64, key: MemoKey) -> usize {
        self.inc_busy(key.func as usize);
        let depth = self.s.busy.len();
        if depth == 64 && self.s.busy_head.is_empty() {
            for (pos, &bh) in self.s.busy_hash.iter().enumerate() {
                let prev = self.s.busy_head.insert(bh, pos as u32).unwrap_or(u32::MAX);
                self.s.busy[pos].prev_hash = prev;
            }
        }
        let prev_hash = if !self.s.busy_head.is_empty() {
            self.s
                .busy_head
                .insert(call_hash, depth as u32)
                .unwrap_or(u32::MAX)
        } else {
            u32::MAX
        };
        self.s.busy_hash.push(call_hash);
        self.s.busy.push(ActiveCall {
            key,
            value: Vals::new(),
            reentered: false,
            prev_hash,
        });
        depth
    }

    fn pop_busy(&mut self) -> MemoKey {
        let bh = self.s.busy_hash.pop().expect("active");
        let active = self.s.busy.pop().expect("active");
        self.s.busy_counts[active.key.func as usize] -= 1;
        if !self.s.busy_head.is_empty() {
            if active.prev_hash == u32::MAX {
                self.s.busy_head.remove(&bh);
            } else {
                self.s.busy_head.insert(bh, active.prev_hash);
            }
        }
        active.key
    }

    fn begin_memo(
        &mut self,
        func: u32,
        batch: bool,
        bp: usize,
        argc: usize,
        cache: bool,
    ) -> Result<Option<Memo>, Vals> {
        if self.s.in_emit {
            return Ok(None);
        }
        if !cache
            && self.s.cycle_memo.is_empty()
            && self.s.busy_counts.get(func as usize).copied().unwrap_or(0) == 0
        {
            self.inc_busy(func as usize);
            let started = (!batch).then(|| self.sample_now()).flatten();
            return Ok(Some(Memo {
                func,
                batch,
                call_hash: 0,
                depth: usize::MAX,
                dep: Default::default(),
                wrote_mark: 0,
                out_mark: 0,
                saved_low: usize::MAX,
                start_steps: 0,
                started,
                had_cycle: false,
                cache: false,
            }));
        }
        let key = memo_key(
            func,
            self.scope,
            self.phase_idx,
            batch,
            &self.s.stack[bp..bp + argc],
        );
        let call_hash = hash(&key);
        if let Some(pos) = self.find_busy(func, call_hash, &key) {
            self.session.memo.pin(func);
            self.s.busy[pos].reentered = true;
            self.s.low = self.s.low.min(pos);
            self.record(func, Outcome::Cycle, 0);
            return Err(self.s.busy[pos].value.clone());
        }
        if !self.s.cycle_memo.is_empty()
            && let Some(entry) = self.s.cycle_memo.get(&call_hash).filter(|e| e.key == key)
        {
            self.s.wrote.extend(entry.wrote.iter().cloned());
            self.s.out.extend_from_slice(&entry.out);
            let res = entry.vals.clone();
            self.s.low = self.s.low.min(self.s.cycle_floor);
            self.record(func, Outcome::Hit, 0);
            return Err(res);
        }
        if cache {
            let l1 = self
                .s
                .local_memo
                .get(&call_hash)
                .filter(|e| e.key == key)
                .cloned();
            let hit = match l1 {
                Some(entry) => {
                    self.session.memo.note_l1_hit(func);
                    Some(entry)
                }
                None => self
                    .session
                    .memo
                    .get_gated(func, call_hash, |e| e.key == key)
                    .inspect(|entry| {
                        if self.local_clean() && self.s.local_memo.len() < 1024 {
                            self.s.local_memo.insert(call_hash, Arc::clone(entry));
                        }
                    }),
            };
            if let Some(entry) = hit {
                self.s.wrote.extend(entry.wrote.iter().cloned());
                self.s.out.extend_from_slice(&entry.out);
                let res = Vals::from_slice(&entry.vals);
                self.push_dep_memo(Arc::clone(&entry.deps));
                self.record(func, Outcome::Hit, 0);
                return Err(res);
            }
        }
        let started = (!batch).then(|| self.sample_now()).flatten();
        let dep = self.push_dep_frame();
        let depth = self.push_busy(call_hash, key);
        Ok(Some(Memo {
            func,
            batch,
            call_hash,
            depth,
            dep,
            wrote_mark: self.s.wrote.len(),
            out_mark: self.s.out.len(),
            saved_low: std::mem::replace(&mut self.s.low, usize::MAX),
            start_steps: self.s.steps,
            started,
            had_cycle: false,
            cache,
        }))
    }

    fn exit_memo(&mut self, m: &Memo) -> Option<MemoKey> {
        if m.depth == usize::MAX {
            self.s.busy_counts[m.func as usize] -= 1;
            None
        } else {
            let key = self.pop_busy();
            self.restore_dep_frame(m.dep);
            Some(key)
        }
    }

    fn complete_memo(&mut self, m: Memo, vals: &Vals) {
        if let Some(key) = self.exit_memo(&m) {
            let cost = if m.had_cycle {
                64
            } else {
                self.s.steps.saturating_sub(m.start_steps)
            };
            if self.s.low < m.depth {
                if !self.is_cut() && self.local_clean() && self.s.cycle_memo.len() < 8192 {
                    self.s.cycle_floor = self.s.cycle_floor.min(self.s.low);
                    self.s.cycle_memo.insert(
                        m.call_hash,
                        CycleEntry {
                            key,
                            vals: vals.clone(),
                            wrote: self.s.wrote[m.wrote_mark..].into(),
                            out: self.s.out[m.out_mark..].to_vec(),
                        },
                    );
                }
            } else {
                if m.cache
                    && !self.is_cut()
                    && self.local_clean()
                    && (cost >= 8
                        || !self.s.wrote[m.wrote_mark..].is_empty()
                        || !self.s.out[m.out_mark..].is_empty())
                {
                    let deps: Box<[DepKey]> = dedup_by::<[DepKey; 8], _>(
                        &self.s.dep_keys[m.dep.dep_keys_mark..],
                        |&dk| dk,
                    )
                    .as_slice()
                    .into();
                    let mut seen: SmallVec<[usize; 8]> = SmallVec::new();
                    let children: Box<[Arc<MemoDeps>]> = self.s.dep_memos[m.dep.dep_memos_mark..]
                        .iter()
                        .filter(|c| {
                            let p = Arc::as_ptr(c) as usize;
                            !seen.contains(&p) && {
                                seen.push(p);
                                true
                            }
                        })
                        .cloned()
                        .collect();
                    self.s.dep_keys.truncate(m.dep.dep_keys_mark);
                    self.s.dep_memos.truncate(m.dep.dep_memos_mark);
                    self.s.low = usize::MAX;
                    let memo_deps = Arc::new(MemoDeps { deps, children });
                    let entry = Arc::new(MemoEntry {
                        key,
                        vals: vals.as_slice().into(),
                        wrote: self.s.wrote[m.wrote_mark..].into(),
                        out: self.s.out[m.out_mark..].into(),
                        deps: Arc::clone(&memo_deps),
                    });
                    let bytes = entry.approx_bytes();
                    let _ = self
                        .session
                        .memo
                        .insert_clean(m.call_hash, Arc::clone(&entry), bytes);
                    if self.s.local_memo.len() < 1024 {
                        self.s.local_memo.insert(m.call_hash, Arc::clone(&entry));
                    }
                    self.push_dep_memo(memo_deps);
                }
                if m.depth <= self.s.cycle_floor {
                    self.s.cycle_memo.clear();
                    self.s.cycle_floor = usize::MAX;
                }
            }
            self.s.low = self.s.low.min(m.saved_low);
        }
        if !m.batch {
            let outcome = if !m.cache && self.cache_memos && self.local_clean() {
                Outcome::Gated
            } else {
                Outcome::Miss
            };
            self.record(m.func, outcome, m.started.map_or(0, ProfAcc::sample_ns));
        }
    }

    fn try_start_single(&mut self, func: u32, bp: usize, argc: usize) -> Option<Vals> {
        let cache = self.should_memo(func);
        match self.begin_memo(func, false, bp, argc, cache) {
            Ok(memo) => {
                self.push_frame_in_place(func, bp, argc, memo);
                None
            }
            Err(hit) => {
                self.s.stack.truncate(bp);
                Some(hit)
            }
        }
    }

    fn invoke_in_place(&mut self, func: u32, bp: usize, argc: usize, stop: usize) {
        let meta = &self.plan.program.funcs[func as usize];
        if let Some(cid) = meta.const_lit {
            self.s.stack.truncate(bp);
            return self.deliver(self.plan.program.consts[cid as usize].clone(), stop);
        }
        if !meta.memo {
            return self.push_frame_in_place(func, bp, argc, None);
        }
        if argc > 0 && self.s.stack[bp].is_empty() {
            self.s.stack.truncate(bp);
            return self.deliver(Vals::new(), stop);
        }
        if argc == 0 || self.s.stack[bp].len() == 1 {
            if let Some(hit) = self.try_start_single(func, bp, argc) {
                self.deliver(hit, stop);
            }
            return;
        }
        let batch_memo = if (5..=32).contains(&self.s.stack[bp].len()) && self.should_memo(func) {
            match self.begin_memo(func, true, bp, argc, true) {
                Ok(memo) => memo,
                Err(hit) => {
                    self.s.stack.truncate(bp);
                    return self.deliver(hit, stop);
                }
            }
        } else {
            None
        };
        let mut drained = self.s.stack.drain(bp..bp + argc);
        let items = drained.next().unwrap_or_default();
        let rest: SmallVec<[Vals; 3]> = drained.collect();
        let batch = self.s.batches.len() as u32;
        self.s.batches.push(Batch {
            func,
            items,
            next: 0,
            rest,
            out: Vals::new(),
        });
        self.s.frames.push(Frame {
            func,
            bp,
            pc: 0,
            entry: 0,
            arity: 0,
            locals: 0,
            cap_mark: self.s.captures.len(),
            memo: batch_memo,
            batch,
        });
        self.advance_batch(stop);
    }

    fn advance_batch(&mut self, stop: usize) {
        while self.s.frames.len() > stop {
            let bi = self.s.frames.last().expect("f").batch;
            if bi == u32::MAX {
                return;
            }
            let bi = bi as usize;
            let b = &mut self.s.batches[bi];
            if b.next < b.items.len() {
                let (func, item, rest_len) = (b.func, b.items[b.next], b.rest.len());
                b.next += 1;
                let bp = self.s.stack.len();
                self.s.stack.push(item.one());
                self.s.stack.extend_from_slice(&b.rest);
                if let Some(hit) = self.try_start_single(func, bp, 1 + rest_len) {
                    extend_vals(&mut self.s.batches[bi].out, hit);
                } else {
                    return;
                }
            } else {
                let out = dedup(std::mem::take(&mut b.out));
                if self.finish_top_frame(out, stop) {
                    return;
                }
            }
        }
    }

    fn finish_top_frame(&mut self, got: Vals, stop: usize) -> bool {
        let cut = self.is_cut();
        let retry = {
            let top = self.s.frames.last_mut().expect("frame");
            if let Some(m) = top.memo.as_mut()
                && m.depth != usize::MAX
                && !cut
                && self.s.busy[m.depth].reentered
                && self.s.busy[m.depth].value != got
            {
                m.had_cycle = true;
                self.s.cycle_memo.clear();
                self.s.cycle_floor = usize::MAX;
                self.s.busy[m.depth].value = got.clone();
                self.s.busy[m.depth].reentered = false;
                self.s.wrote.truncate(m.wrote_mark);
                self.s.out.truncate(m.out_mark);
                self.s.dep_keys.truncate(m.dep.dep_keys_mark);
                self.s.dk_tree = None;
                self.s.dep_memos.truncate(m.dep.dep_memos_mark);
                self.s.captures.truncate(top.cap_mark);
                self.s.stack.truncate(top.bp + top.locals);
                self.s.stack[top.bp + top.arity..top.bp + top.locals]
                    .iter_mut()
                    .for_each(Vals::clear);
                top.pc = top.entry;
                if top.batch != u32::MAX {
                    let b = &mut self.s.batches[top.batch as usize];
                    b.next = 0;
                    b.out.clear();
                }
                true
            } else {
                false
            }
        };
        if retry {
            if self.s.frames.last().is_some_and(|f| f.batch != u32::MAX) {
                self.advance_batch(stop);
            }
            return true;
        }
        let frame = self.pop_frame();
        if let Some(m) = frame.memo {
            self.complete_memo(m, &got);
        }
        if let Some(bi) = self.top_batch(stop) {
            extend_vals(&mut self.s.batches[bi].out, got);
            false
        } else {
            self.s.stack.push(got);
            true
        }
    }

    fn pop_frame(&mut self) -> Frame {
        let frame = self.s.frames.pop().expect("frame");
        if frame.batch != u32::MAX {
            debug_assert_eq!(frame.batch as usize, self.s.batches.len() - 1);
            self.s.batches.pop();
        }
        self.s.stack.truncate(frame.bp);
        self.s.captures.truncate(frame.cap_mark);
        frame
    }

    #[inline]
    fn top_batch(&self, stop: usize) -> Option<usize> {
        (self.s.frames.len() > stop)
            .then(|| self.s.frames.last().map(|f| f.batch))
            .flatten()
            .filter(|&b| b != u32::MAX)
            .map(|b| b as usize)
    }

    fn deliver(&mut self, val: Vals, stop: usize) {
        if let Some(bi) = self.top_batch(stop) {
            extend_vals(&mut self.s.batches[bi].out, val);
            self.advance_batch(stop);
        } else {
            self.s.stack.push(val);
        }
    }

    fn unwind_to(&mut self, stop: usize) {
        while self.s.frames.len() > stop {
            let frame = self.pop_frame();
            if let Some(m) = frame.memo
                && self.exit_memo(&m).is_some()
            {
                self.s.low = self.s.low.min(m.saved_low);
            }
        }
    }

    fn exec_set(&mut self, op: SetOp, argc: usize) {
        match op {
            SetOp::Extend => {
                let rhs = self.s.stack.pop().unwrap_or_default();
                extend_vals(self.s.stack.last_mut().expect("acc"), rhs);
            }
            _ if argc == 0 => self.s.stack.push(Vals::new()),
            SetOp::Union => {
                let start = self.s.stack.len() - argc;
                if argc > 1 {
                    let (head, tail) = self.s.stack[start..].split_at_mut(1);
                    tail.iter().for_each(|a| head[0].extend_from_slice(a));
                    self.s.stack.truncate(start + 1);
                }
                let top = &mut self.s.stack[start];
                if top.len() > 1 {
                    let has_stop = top.contains(&Val::Stop);
                    if has_stop {
                        top.retain(|v| *v != Val::Stop);
                    }
                    if top.len() > 1 {
                        *top = dedup(std::mem::take(top));
                    } else if top.is_empty() && has_stop {
                        top.push(Val::Stop);
                    }
                }
            }
            SetOp::Intersect | SetOp::Difference => {
                let keep = op == SetOp::Intersect;
                let start = self.s.stack.len() - argc;
                let others: SmallVec<[Vals; 2]> = self.s.stack.drain(start + 1..).collect();
                let mut cur = self.s.stack.pop().unwrap_or_default();
                cur.retain(|v| *v != Val::Stop);
                for other in &others {
                    if cur.is_empty() || !self.tick(1) {
                        break;
                    }
                    match other.as_slice() {
                        [pat @ Val::Pat(_)] => cur.retain(
                            |v| matches!(v, Val::Node(l) if self.match_pat(*pat, *l) == keep),
                        ),
                        _ if cur.len() > 16 && other.len() > 16 => {
                            let set: FxHashSet<Val> = other.iter().copied().collect();
                            cur.retain(|v| set.contains(v) == keep);
                        }
                        _ => cur.retain(|v| other.contains(v) == keep),
                    }
                }
                self.s
                    .stack
                    .push(if cur.len() > 1 { dedup(cur) } else { cur });
            }
        }
    }

    fn exec_step(&mut self, step: StepOp) {
        let src = std::mem::take(self.s.stack.last_mut().expect("top"));
        if src.is_empty() {
            return;
        }
        let mut expanded = src.len() > 1;
        let allow_roots = matches!(step, StepOp::Parent | StepOp::Child(_));
        let sym = match step {
            StepOp::Tag(sid) => self.plan.program.syms[sid as usize],
            StepOp::Child(sid) if sid != u32::MAX => self.plan.program.syms[sid as usize],
            _ => Sym::EMPTY,
        };
        let mut out = Vals::new();
        let mut emit = |cx: &mut Self, loc: Loc| match step {
            StepOp::File => out.push(Val::Node(cx.file_root(loc))),
            StepOp::Tag(_) => out.extend(cx.node_tag(loc, sym)),
            StepOp::Parent => out.extend(cx.up(loc, 1).map(Val::Node)),
            StepOp::Child(_) => {
                cx.read_key(DepKey::Tree(loc.tree));
                let t = cx.tree(loc.tree);
                out.extend(
                    t.kids(loc.node)
                        .filter(|&k| sym.is_empty() || t.field(k) == sym)
                        .map(|k| Val::Node(Loc::new(loc.tree, k))),
                );
            }
        };
        'outer: for v in src {
            if let Some(loc) = v.loc() {
                if expanded && !matches!(step, StepOp::File) && !self.tick(1) {
                    break;
                }
                emit(self, loc);
            } else if allow_roots && matches!(v, Val::Str(_)) {
                expanded = true;
                for loc in self.roots(&[v]) {
                    if !self.tick(1) {
                        break 'outer;
                    }
                    emit(self, loc);
                }
            }
        }
        *self.s.stack.last_mut().expect("top") = if expanded && out.len() > 1 {
            dedup(out)
        } else {
            out
        };
    }

    fn exec_loop(&mut self, stop: usize) -> Vals {
        let program = &self.plan.program;
        while self.s.frames.len() > stop {
            if !self.tick(1) {
                self.unwind_to(stop);
                return Vals::new();
            }
            let (op, bp) = {
                let f = self.s.frames.last_mut().expect("frame");
                let op = program.code[f.pc];
                f.pc += 1;
                (op, f.bp)
            };
            match op {
                Op::Const(cid) => self.s.stack.push(program.consts[cid as usize].clone()),
                Op::Load(s) => self.s.stack.push(self.s.stack[bp + s as usize].clone()),
                Op::Store(s) => {
                    self.s.stack[bp + s as usize] = self.s.stack.pop().unwrap_or_default()
                }
                Op::Dup => self
                    .s
                    .stack
                    .push(self.s.stack.last().cloned().unwrap_or_default()),
                Op::Pop => {
                    self.s.stack.pop();
                }
                Op::Live => {
                    if let Some(top) = self.s.stack.last_mut() {
                        top.retain(|v| *v != Val::Stop);
                    }
                }
                Op::Text => {
                    let src = std::mem::take(self.s.stack.last_mut().expect("top"));
                    let (multi, mut out) = (src.len() > 1, Vals::new());
                    for v in src {
                        if v != Val::Stop {
                            if multi && !self.tick(1) {
                                break;
                            }
                            out.extend(self.str_of(v));
                        }
                    }
                    *self.s.stack.last_mut().expect("top") =
                        if out.len() > 1 { dedup(out) } else { out };
                }
                Op::Set { op, argc } => self.exec_set(op, argc as usize),
                Op::Step(step) => self.exec_step(step),
                Op::IterPrep(slot) => {
                    let mut xs = self.s.stack.pop().unwrap_or_default();
                    xs.retain(|v| *v != Val::Stop);
                    xs.reverse();
                    self.s.stack[bp + slot as usize] = xs;
                }
                Op::IterNext { iter, elem, done } => {
                    if let Some(v) = self.s.stack[bp + iter as usize].pop() {
                        self.s.stack[bp + elem as usize] = v.one();
                    } else {
                        self.s.frames.last_mut().expect("f").pc = done as usize;
                    }
                }
                Op::Jump(t) => self.s.frames.last_mut().expect("f").pc = t as usize,
                Op::JumpIfEmpty(t) => {
                    if self.s.stack.pop().is_none_or(|v| v.is_empty()) {
                        self.s.frames.last_mut().expect("f").pc = t as usize;
                    }
                }
                Op::JumpIfNonEmpty(t) => {
                    if self.s.stack.pop().is_some_and(|v| !v.is_empty()) {
                        self.s.frames.last_mut().expect("f").pc = t as usize;
                    }
                }
                Op::Call { func, argc } => {
                    let call_bp = self.s.stack.len() - argc as usize;
                    self.invoke_in_place(func, call_bp, argc as usize, stop);
                }
                Op::Native {
                    id,
                    pos,
                    named,
                    names,
                } => {
                    let (pos, named, names) = (pos as usize, named as usize, names as usize);
                    let start = self.s.stack.len() - (pos + named);
                    let raw: SmallVec<[Vals; 4]> = self.s.stack.drain(start..).collect();
                    let native = self.plan.natives[id as usize];
                    let named_keys = if named == 0 {
                        &[]
                    } else {
                        &program.syms[names..names + named]
                    };
                    let (prof_t, sampled_calls) = if let Some(prof) = self.prof.as_deref_mut() {
                        prof.native_stats[id as usize].0 += 1;
                        let calls = if prof.native_stats[id as usize].0 & 63 == 0 {
                            64
                        } else {
                            0
                        };
                        (prof.sample_now(), calls)
                    } else {
                        (None, 0)
                    };
                    let res = native(
                        self,
                        &Args {
                            pos: &raw[..pos],
                            named_keys,
                            named_vals: &raw[pos..],
                        },
                    );
                    let ns = prof_t.map_or(0, ProfAcc::sample_ns);
                    if ns > 0
                        && let Some(prof) = self.prof.as_deref_mut()
                    {
                        prof.native_stats[id as usize].1 += ns;
                    }
                    if sampled_calls > 0 || ns > 0 {
                        let slot = self.plan.func_count() as u32 + 1 + id as u32;
                        self.record_stack(slot, sampled_calls, ns);
                    }
                    self.s.stack.push(res);
                }
                Op::Closure { func: id, caps } | Op::BindPat { pat: id, caps } => {
                    let start = self.s.stack.len() - caps as usize;
                    let h = self.s.captures.len() as u32;
                    self.s.captures.push(Capture {
                        id,
                        caps: self.s.stack.drain(start..).collect(),
                    });
                    let val = if matches!(op, Op::Closure { .. }) {
                        Val::Code(h)
                    } else {
                        Val::Pat(h)
                    };
                    self.s.stack.push(val.one());
                }
                Op::Match { pat, fail } => {
                    let cand = self.s.stack.pop().and_then(|v| v.first().copied());
                    if !self.match_pat_in_frame(pat, cand, bp) {
                        self.s.frames.last_mut().expect("f").pc = fail as usize;
                    }
                }
                Op::Build(pat) => {
                    let built = self.build_pat_in_frame(pat, bp);
                    self.s.stack.push(built);
                }
                Op::Ret => {
                    let got = self.s.stack.pop().unwrap_or_default();
                    if !self.finish_top_frame(got, stop) {
                        self.advance_batch(stop);
                    }
                }
            }
        }
        self.s.stack.pop().unwrap_or_default()
    }
}
