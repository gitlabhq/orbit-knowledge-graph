use std::sync::Arc;
use std::time::Instant;

use smallvec::SmallVec;

use crate::base::hash;
use crate::base::symbols::Sym;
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
        let c = self.s.closures[h as usize].clone();
        self.call_closure_raw(c.func, &c.caps, args)
    }

    pub fn match_pat(&mut self, pat_val: Val, at: Loc) -> bool {
        let Val::Pat(h) = pat_val else { return false };
        if self.s.reentry_depth >= MAX_REENTRY_DEPTH {
            self.s.cut_reason = "stack";
            return false;
        }
        let b = self.s.pats[h as usize].clone();
        self.s.reentry_depth += 1;
        let ok = self.match_pat_direct(b.pat, &b.caps, at);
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
            batch: None,
        });
    }

    fn begin_memo(
        &mut self,
        func: u32,
        batch: bool,
        bp: usize,
        argc: usize,
    ) -> Result<Option<Memo>, Vals> {
        if self.s.in_emit {
            return Ok(None);
        }
        let cache = self.cache_memos && self.session.memo.enabled() && self.local_clean();
        let started =
            (!batch && self.session.cfg.observe && self.s.counts[1] & 15 == 0).then(Instant::now);
        if !cache && !self.s.busy_funcs.contains(&(func, batch)) {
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
        if let Some((pos, _)) = self
            .s
            .busy_hash
            .iter()
            .enumerate()
            .rev()
            .find(|&(pos, &bh)| bh == call_hash && self.s.busy[pos].key == key)
        {
            self.s.busy[pos].reentered = true;
            self.s.low = self.s.low.min(pos);
            self.record(func, Outcome::Cycle, 0);
            return Err(self.s.busy[pos].value.clone());
        }
        if cache && let Some(entry) = self.session.memo.get(call_hash, &key) {
            self.s.wrote.extend(entry.wrote.iter().cloned());
            self.s.out.extend_from_slice(&entry.out);
            let res = Vals::from_slice(&entry.vals);
            self.push_dep_memo(entry);
            self.record(func, Outcome::Hit, 0);
            return Err(res);
        }
        let dep = self.push_dep_frame();
        let depth = self.s.busy.len();
        self.s.busy_hash.push(call_hash);
        self.s.busy.push(ActiveCall {
            key,
            value: Vals::new(),
            reentered: false,
        });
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
            self.s.busy_hash.pop();
            let key = self.s.busy.pop().expect("active").key;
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
                    vals: vals.as_slice().into(),
                    wrote: self.s.wrote[m.wrote_mark..].into(),
                    out: self.s.out[m.out_mark..].into(),
                    deps,
                    children,
                });
                self.session
                    .memo
                    .insert(m.call_hash, key, Arc::clone(&entry));
                self.push_dep_memo(entry);
            }
            self.s.low = self.s.low.min(m.saved_low);
        }
        if !m.batch {
            self.record(
                m.func,
                Outcome::Miss,
                m.started.map_or(0, |t| t.elapsed().as_nanos() as u64 * 16),
            );
        }
    }

    fn try_start_single(&mut self, func: u32, bp: usize, argc: usize) -> Option<Vals> {
        match self.begin_memo(func, false, bp, argc) {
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
        let batch_memo = if self.s.stack[bp].len() > 4
            && self.cache_memos
            && self.session.memo.enabled()
            && self.local_clean()
        {
            match self.begin_memo(func, true, bp, argc) {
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
        self.s.frames.push(Frame {
            bp,
            pc: 0,
            entry: 0,
            arity: 0,
            locals: 0,
            closure_mark: self.s.closures.len(),
            pat_mark: self.s.pats.len(),
            memo: batch_memo,
            batch: Some(Batch {
                func,
                items,
                next: 0,
                rest,
                out: Vals::new(),
            }),
        });
        self.advance_batch(stop);
    }

    fn advance_batch(&mut self, stop: usize) {
        while self.s.frames.len() > stop {
            let step = {
                let Some(b) = self.s.frames.last_mut().and_then(|f| f.batch.as_mut()) else {
                    return;
                };
                if b.next < b.items.len() {
                    let item = b.items[b.next];
                    b.next += 1;
                    Some((b.func, item, b.rest.len()))
                } else {
                    None
                }
            };
            match step {
                Some((func, item, rest_len)) => {
                    let bp = self.s.stack.len();
                    self.s.stack.push(item.one());
                    for i in 0..rest_len {
                        let v = self
                            .s
                            .frames
                            .last()
                            .expect("f")
                            .batch
                            .as_ref()
                            .expect("b")
                            .rest[i]
                            .clone();
                        self.s.stack.push(v);
                    }
                    if let Some(hit) = self.try_start_single(func, bp, 1 + rest_len) {
                        self.s
                            .frames
                            .last_mut()
                            .expect("f")
                            .batch
                            .as_mut()
                            .expect("b")
                            .out
                            .extend(hit);
                    } else {
                        return;
                    }
                }
                None => {
                    let out = dedup(std::mem::take(
                        &mut self
                            .s
                            .frames
                            .last_mut()
                            .expect("f")
                            .batch
                            .as_mut()
                            .expect("b")
                            .out,
                    ));
                    if self.finish_top_frame(out, stop) {
                        return;
                    }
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
                if let Some(b) = top.batch.as_mut() {
                    b.next = 0;
                    b.out.clear();
                }
                true
            } else {
                false
            }
        };
        if retry {
            if self.s.frames.last().is_some_and(|f| f.batch.is_some()) {
                self.advance_batch(stop);
            }
            return true;
        }
        let frame = self.s.frames.pop().expect("frame");
        self.s.stack.truncate(frame.bp);
        self.s.closures.truncate(frame.closure_mark);
        self.s.pats.truncate(frame.pat_mark);
        if let Some(m) = frame.memo {
            self.complete_memo(m, &got);
        }
        if self.s.frames.len() > stop
            && let Some(b) = self.s.frames.last_mut().and_then(|f| f.batch.as_mut())
        {
            b.out.extend(got);
            false
        } else {
            self.s.stack.push(got);
            true
        }
    }

    fn deliver(&mut self, val: Vals, stop: usize) {
        if self.s.frames.len() > stop
            && let Some(b) = self.s.frames.last_mut().and_then(|f| f.batch.as_mut())
        {
            b.out.extend(val);
            self.advance_batch(stop);
        } else {
            self.s.stack.push(val);
        }
    }

    fn unwind_to(&mut self, stop: usize) {
        while self.s.frames.len() > stop {
            let f = self.s.frames.pop().expect("frame");
            self.s.stack.truncate(f.bp);
            self.s.closures.truncate(f.closure_mark);
            self.s.pats.truncate(f.pat_mark);
            if let Some(m) = f.memo {
                if m.depth == usize::MAX {
                    self.s.busy_funcs.pop();
                } else {
                    self.s.busy_hash.pop();
                    self.s.busy.pop();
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
                    let total = pos as usize + named as usize;
                    let start = self.s.stack.len() - total;
                    let raw: SmallVec<[Vals; 6]> = self.s.stack.drain(start..).collect();
                    let native = self.plan.natives[id as usize];
                    let res = if named == 0 {
                        native(
                            self,
                            &Args {
                                pos: &raw,
                                named: &[],
                            },
                        )
                    } else {
                        let pairs: SmallVec<[(Sym, Vals); 4]> = program.syms
                            [names as usize..names as usize + named as usize]
                            .iter()
                            .copied()
                            .zip(raw[pos as usize..].iter().cloned())
                            .collect();
                        native(
                            self,
                            &Args {
                                pos: &raw[..pos as usize],
                                named: &pairs,
                            },
                        )
                    };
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
