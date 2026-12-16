use std::sync::Arc;
use std::time::Instant;

use smallvec::SmallVec;

use crate::base::hash;
use crate::base::val::{Loc, Val, Vals, dedup, dedup_by, hash_vals_128, live};
use crate::program::{Op, Outcome};
use crate::session::{DepKey, MemoEntry, MemoKey};
use crate::vm::cx::{
    ActiveCall, Args, Batch, BoundPat, Closure, Cx, Frame, MAX_REENTRY_DEPTH, Memo,
};

fn memo_key(func: u32, scope: usize, phase: u16, batch: bool, args: &[Vals]) -> MemoKey {
    let mut arg_vals: SmallVec<[Val; 8]> = SmallVec::new();
    for arg in args {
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
        arg_vals.push(Val::Stop);
    }
    MemoKey {
        func,
        scope: scope as u32,
        phase,
        batch,
        args: arg_vals,
    }
}

impl<'a> Cx<'a> {
    pub fn call_code(&mut self, code: Val, args: &[Vals]) -> Vals {
        let Val::Code(h) = code else {
            return Vals::new();
        };
        if self.s.reentry_depth >= MAX_REENTRY_DEPTH {
            self.s.cut_reason = "stack";
            return Vals::new();
        }
        let c = &self.s.closures[h as usize];
        let (func, caps_len) = (c.func, c.caps.len());
        let bp = self.s.stack.len();
        self.s.stack.extend_from_slice(&c.caps);
        self.s.stack.extend_from_slice(args);
        self.run_in_place(func, bp, caps_len + args.len())
    }

    pub fn match_pat(&mut self, pat_val: Val, at: Loc) -> bool {
        let Val::Pat(h) = pat_val else { return false };
        if self.s.reentry_depth >= MAX_REENTRY_DEPTH {
            self.s.cut_reason = "stack";
            return false;
        }
        let b = &self.s.pats[h as usize];
        let (pat_id, caps_len) = (b.pat, b.caps.len());
        let bp = self.s.stack.len();
        self.s.stack.extend_from_slice(&b.caps);
        self.s.reentry_depth += 1;
        let ok = self.match_pat_at(pat_id, bp, caps_len, at);
        self.s.reentry_depth -= 1;
        ok
    }

    pub(crate) fn call_func(&mut self, func: u32, args: &[Vals]) -> Vals {
        self.call_closure_raw(func, &[], args)
    }

    pub(crate) fn call_closure_raw(&mut self, func: u32, caps: &[Vals], args: &[Vals]) -> Vals {
        if self.s.reentry_depth >= MAX_REENTRY_DEPTH {
            self.s.cut_reason = "stack";
            return Vals::new();
        }
        let bp = self.s.stack.len();
        self.s.stack.extend(caps.iter().cloned());
        self.s.stack.extend(args.iter().cloned());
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
        self.s.stack.resize(bp + locals, Vals::new());
        let entry = meta.entry as usize;
        self.s.frames.push(Frame {
            bp,
            pc: entry,
            entry,
            arity,
            locals,
            closure_mark: self.s.closures.len(),
            pat_mark: self.s.pats.len(),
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

    fn push_busy(&mut self, call_hash: u64, key: MemoKey) -> usize {
        let func = key.func as usize;
        if func >= self.s.busy_counts.len() {
            self.s.busy_counts.resize(func + 1, 0);
        }
        if self.s.busy_counts[func] > 0 {
            self.session.memo.pin(key.func);
        }
        self.s.busy_counts[func] += 1;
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
        if !cache && !self.s.busy_funcs.contains(&(func, batch)) {
            let started = (!batch).then(|| self.sample_now()).flatten();
            self.s.busy_funcs.push((func, batch));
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
            self.s.busy[pos].reentered = true;
            self.s.low = self.s.low.min(pos);
            self.record(func, Outcome::Cycle, 0);
            return Err(self.s.busy[pos].value.clone());
        }
        if cache
            && let Some(entry) = self
                .session
                .memo
                .get_gated(func, call_hash, |e| e.key == key)
        {
            self.s.wrote.extend(entry.wrote.iter().cloned());
            self.s.out.extend_from_slice(&entry.out);
            let res = Vals::from_slice(&entry.vals);
            self.push_dep_memo(entry);
            self.record(func, Outcome::Hit, 0);
            return Err(res);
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

    fn complete_memo(&mut self, m: Memo, vals: &Vals) {
        if m.depth == usize::MAX {
            self.s.busy_funcs.pop();
        } else {
            let key = self.pop_busy();
            self.s.dk_floor = m.dep.prev_dk_floor;
            self.s.dm_floor = m.dep.prev_dm_floor;
            let cost = if m.had_cycle {
                64
            } else {
                self.s.steps.saturating_sub(m.start_steps)
            };
            if m.cache
                && !self.is_cut()
                && self.local_clean()
                && self.s.low >= m.depth
                && (cost >= 8
                    || !self.s.wrote[m.wrote_mark..].is_empty()
                    || !self.s.out[m.out_mark..].is_empty())
            {
                let deps: Box<[DepKey]> = dedup_by::<[(DepKey, u32); 8], _>(
                    &self.s.dep_keys[m.dep.dep_keys_mark..],
                    |&(dk, _)| dk,
                )
                .iter()
                .map(|&(dk, _)| dk)
                .collect();
                let mut seen: SmallVec<[usize; 8]> = SmallVec::new();
                let children: Box<[Arc<MemoEntry>]> = self.s.dep_memos[m.dep.dep_memos_mark..]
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
                let entry = Arc::new(MemoEntry {
                    key,
                    vals: vals.as_slice().into(),
                    wrote: self.s.wrote[m.wrote_mark..].into(),
                    out: self.s.out[m.out_mark..].into(),
                    deps,
                    children,
                });
                let bytes = entry.approx_bytes();
                let _ = self
                    .session
                    .memo
                    .insert_clean(m.call_hash, Arc::clone(&entry), bytes);
                self.push_dep_memo(entry);
            }
            self.s.low = self.s.low.min(m.saved_low);
        }
        if !m.batch {
            let outcome = if !m.cache && self.cache_memos && self.local_clean() {
                Outcome::Gated
            } else {
                Outcome::Miss
            };
            self.record(
                m.func,
                outcome,
                m.started.map_or(0, |t| t.elapsed().as_nanos() as u64 * 64),
            );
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
        let batch_memo = if self.s.stack[bp].len() > 4 && self.should_memo(func) {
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
            bp,
            pc: 0,
            entry: 0,
            arity: 0,
            locals: 0,
            closure_mark: self.s.closures.len(),
            pat_mark: self.s.pats.len(),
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
                    self.s.batches[bi].out.extend(hit);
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
                self.s.busy[m.depth].value = got.clone();
                self.s.busy[m.depth].reentered = false;
                self.s.wrote.truncate(m.wrote_mark);
                self.s.out.truncate(m.out_mark);
                self.s.dep_keys.truncate(m.dep.dep_keys_mark);
                self.s.dep_memos.truncate(m.dep.dep_memos_mark);
                self.s.closures.truncate(top.closure_mark);
                self.s.pats.truncate(top.pat_mark);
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
        let frame = self.s.frames.pop().expect("frame");
        if frame.batch != u32::MAX {
            debug_assert_eq!(frame.batch as usize, self.s.batches.len() - 1);
            self.s.batches.pop();
        }
        self.s.stack.truncate(frame.bp);
        self.s.closures.truncate(frame.closure_mark);
        self.s.pats.truncate(frame.pat_mark);
        if let Some(m) = frame.memo {
            self.complete_memo(m, &got);
        }
        if let Some(bi) = self.top_batch(stop) {
            self.s.batches[bi].out.extend(got);
            false
        } else {
            self.s.stack.push(got);
            true
        }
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
            self.s.batches[bi].out.extend(val);
            self.advance_batch(stop);
        } else {
            self.s.stack.push(val);
        }
    }

    fn unwind_to(&mut self, stop: usize) {
        while self.s.frames.len() > stop {
            let f = self.s.frames.pop().expect("frame");
            if f.batch != u32::MAX {
                self.s.batches.pop();
            }
            self.s.stack.truncate(f.bp);
            self.s.closures.truncate(f.closure_mark);
            self.s.pats.truncate(f.pat_mark);
            if let Some(m) = f.memo {
                if m.depth == usize::MAX {
                    self.s.busy_funcs.pop();
                } else {
                    let _ = self.pop_busy();
                    self.s.dk_floor = m.dep.prev_dk_floor;
                    self.s.dm_floor = m.dep.prev_dm_floor;
                    self.s.low = self.s.low.min(m.saved_low);
                }
            }
        }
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
                        *top = live(std::mem::take(top));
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
                    let raw: SmallVec<[Vals; 8]> = self.s.stack.drain(start..).collect();
                    let native = self.plan.natives[id as usize];
                    let named_keys = if named == 0 {
                        &[]
                    } else {
                        &program.syms[names..names + named]
                    };
                    let prof_t = if let Some(prof) = self.prof.as_deref_mut() {
                        prof.native_stats[id as usize].0 += 1;
                        prof.sample_tick = prof.sample_tick.wrapping_add(1);
                        (prof.sample_tick & 63 == 0).then(Instant::now)
                    } else {
                        None
                    };
                    let res = native(
                        self,
                        &Args {
                            pos: &raw[..pos],
                            named_keys,
                            named_vals: &raw[pos..],
                        },
                    );
                    if let Some(t) = prof_t
                        && let Some(prof) = self.prof.as_deref_mut()
                    {
                        prof.native_stats[id as usize].1 += t.elapsed().as_nanos() as u64 * 64;
                    }
                    self.s.stack.push(res);
                }
                Op::Closure { func, caps } => {
                    let start = self.s.stack.len() - caps as usize;
                    let captured: SmallVec<[Vals; 2]> = self.s.stack.drain(start..).collect();
                    let h = self.s.closures.len() as u32;
                    self.s.closures.push(Closure {
                        func,
                        caps: captured,
                    });
                    self.s.stack.push(Val::Code(h).one());
                }
                Op::BindPat { pat, caps } => {
                    let start = self.s.stack.len() - caps as usize;
                    let captured: SmallVec<[Vals; 2]> = self.s.stack.drain(start..).collect();
                    let h = self.s.pats.len() as u32;
                    self.s.pats.push(BoundPat {
                        pat,
                        caps: captured,
                    });
                    self.s.stack.push(Val::Pat(h).one());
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
