use std::sync::Arc;
use std::time::Instant;

use smallvec::SmallVec;

use crate::base::hash;
use crate::base::symbols::{Sym, SymStr};
use crate::base::val::{Loc, Val, Vals, dedup, dedup_by, hash_vals_128, live};
use crate::ir::{Body, Call, Case, Define, Elem, Env, Expr, Outcome, env_get};
use crate::session::{DepKey, MemoEntry, MemoKey};
use crate::vm::cx::{ActiveCall, Cx};

impl<'a> Cx<'a> {
    pub fn arg(&mut self, call: &Call, pos: usize, env: &mut Env) -> Vals {
        call.args
            .get(pos)
            .map_or_else(Vals::new, |expr| self.eval(expr, env))
    }

    pub fn sym(&mut self, call: &Call, pos: usize, env: &mut Env) -> SymStr {
        let vals = self.arg(call, pos, env);
        let sym = vals.first().map_or(Sym::EMPTY, |&val| self.symbol(val));
        self.session.resolve(sym)
    }

    pub fn apply(&mut self, expr: Option<&Expr>, env: &mut Env, value: Vals) -> Vals {
        match expr {
            Some(Expr::Lambda(param, body)) => {
                env.push((*param, value));
                let result = self.eval(body, env);
                env.pop();
                result
            }
            Some(other) => self.eval(other, env),
            None => Vals::new(),
        }
    }

    pub fn eval(&mut self, expr: &Expr, env: &mut Env) -> Vals {
        self.s.steps += 1;
        if self.s.steps & 4095 == 0 {
            self.s.cut_reason = if self.session.aborted() {
                "abort"
            } else if self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                "timeout"
            } else if self.session.cfg.max_edges > 0
                && self.s.wrote.len() > self.session.cfg.max_edges
            {
                "edges"
            } else {
                self.s.cut_reason
            };
        }
        if self.is_cut() {
            return Vals::new();
        }
        match expr {
            Expr::Var(var) => env_get(env, *var).cloned().unwrap_or_default(),
            Expr::Lit(vals) => vals.clone(),
            Expr::Or(alts) => alts
                .iter()
                .find_map(|alt| {
                    let vals = self.eval(alt, env);
                    (!vals.is_empty()).then_some(vals)
                })
                .unwrap_or_default(),
            Expr::Lambda(..) => Vals::new(),
            Expr::Term(elem) => {
                let anchor = self.s.anchor;
                let mut built = Vec::new();
                self.build(anchor, elem, env, &mut built);
                built
                    .into_iter()
                    .map(|node_id| Val::Node(Loc::new(anchor.tree, node_id)))
                    .collect()
            }
            Expr::Call(call) => match self.plan.ir.scopes[self.scope].names.get(&call.f) {
                None => Vals::new(),
                Some(&func_id) => {
                    let idx = func_id as usize;
                    if let Some(define) = self.plan.ir.defines.get(idx) {
                        let args = call.args.iter().map(|arg| self.eval(arg, env)).collect();
                        self.call_define(define, func_id, args)
                    } else {
                        let native = self.plan.natives[idx - self.plan.ir.defines.len()];
                        native(self, call, env)
                    }
                }
            },
        }
    }

    fn memo(
        &mut self,
        func: u32,
        batch: bool,
        args: &[Vals],
        mut body: impl FnMut(&mut Self) -> Vals,
    ) -> Vals {
        if self.s.in_emit {
            return body(self);
        }
        let cache = self.track_deps && self.session.memo.enabled();
        let func_tag = (func, batch);
        if !cache && !self.s.busy_funcs.contains(&func_tag) {
            let started = (!batch
                && self.session.cfg.observe
                && self.s.counts[Outcome::Miss as usize] & 15 == 0)
                .then(Instant::now);
            self.s.busy_funcs.push(func_tag);
            let vals = stacker::maybe_grow(1 << 16, 1 << 22, || body(self));
            self.s.busy_funcs.pop();
            if !batch {
                let elapsed = started.map_or(0, |t0| (t0.elapsed().as_nanos() as u64) * 16);
                self.record(func, Outcome::Miss, elapsed);
            }
            return vals;
        }

        let mut arg_vals: SmallVec<[Val; 8]> = SmallVec::new();
        for arg in args {
            if arg.len() <= 4 {
                arg_vals.extend_from_slice(arg);
            } else {
                let digest = hash_vals_128(arg);
                arg_vals.extend_from_slice(&[
                    Val::Node(Loc::new(u32::MAX, arg.len() as u32)),
                    Val::Int(digest as i64),
                    Val::Int((digest >> 64) as i64),
                ]);
            }
            arg_vals.push(Val::Stop);
        }
        let memo_key = MemoKey {
            func,
            scope: self.scope as u32,
            phase: self.phase_idx,
            batch,
            args: arg_vals,
        };
        let call_hash = hash(&memo_key);

        if let Some((cycle_depth, _)) = self
            .s
            .busy_hash
            .iter()
            .enumerate()
            .rev()
            .find(|&(pos, &busy_hash)| busy_hash == call_hash && self.s.busy[pos].key == memo_key)
        {
            self.s.busy[cycle_depth].reentered = true;
            self.s.low = self.s.low.min(cycle_depth);
            self.record(func, Outcome::Cycle, 0);
            return self.s.busy[cycle_depth].value.clone();
        }

        if cache
            && let Some(entry) = self.session.memo.get(call_hash, &memo_key)
            && self.memo_local_clean(&entry)
        {
            if !entry.wrote.is_empty() {
                self.s.wrote.extend(entry.wrote.iter().cloned());
            }
            if !entry.out.is_empty() {
                self.s.out.extend_from_slice(&entry.out);
            }
            let result = Vals::from_slice(&entry.vals);
            self.push_dep_memo(entry);
            self.record(func, Outcome::Hit, 0);
            return result;
        }

        let started =
            (!batch && self.session.cfg.observe && self.s.counts[Outcome::Miss as usize] & 15 == 0)
                .then(Instant::now);
        let frame = self.push_dep_frame();
        let wrote_mark = self.s.wrote.len();
        let out_mark = self.s.out.len();
        let saved_low = std::mem::replace(&mut self.s.low, usize::MAX);
        let depth = self.s.busy.len();
        let start_steps = self.s.steps;

        self.s.busy_hash.push(call_hash);
        self.s.busy.push(ActiveCall {
            key: memo_key,
            value: Vals::new(),
            reentered: false,
        });
        let mut had_cycle = false;
        let vals = stacker::maybe_grow(1 << 16, 1 << 22, || {
            loop {
                self.s.wrote.truncate(wrote_mark);
                self.s.out.truncate(out_mark);
                self.s.dep_keys.truncate(frame.dep_keys_mark);
                self.s.dep_memos.truncate(frame.dep_memos_mark);
                let got = body(self);
                let cut = self.is_cut();
                let active = &mut self.s.busy[depth];
                if !active.reentered || active.value == got || cut {
                    break got;
                }
                had_cycle = true;
                active.value = got;
                active.reentered = false;
            }
        });

        self.s.busy_hash.pop();
        let memo_key = self.s.busy.pop().expect("active call").key;
        self.s.dk_floor = frame.prev_dk_floor;
        self.s.dm_floor = frame.prev_dm_floor;

        let cost = if had_cycle {
            64
        } else {
            self.s.steps - start_steps
        };
        let keys_ok = cache
            && !self.is_cut()
            && self.s.low >= depth
            && (cost >= 8
                || !self.s.wrote[wrote_mark..].is_empty()
                || !self.s.out[out_mark..].is_empty())
            && self.s.dep_keys[frame.dep_keys_mark..]
                .iter()
                .all(|&(dep_key, ver)| {
                    self.local_delta(dep_key) == 0 && self.dep_version(dep_key) == ver
                });
        let should_store = if !keys_ok {
            false
        } else if self.s.local_tree_rev == 0 && self.s.local_tag_vers.is_empty() {
            true
        } else {
            let child_count = self.s.dep_memos.len() - frame.dep_memos_mark;
            let mut all_clean = true;
            for offset in 0..child_count {
                let child = Arc::clone(&self.s.dep_memos[frame.dep_memos_mark + offset]);
                if !self.memo_local_clean(&child) {
                    all_clean = false;
                    break;
                }
            }
            all_clean
        };
        if should_store {
            let dedup_pairs: SmallVec<[(DepKey, u32); 8]> =
                dedup_by(&self.s.dep_keys[frame.dep_keys_mark..], |&(dep_key, _)| {
                    dep_key
                });
            let deps: Box<[DepKey]> = dedup_pairs.iter().map(|&(dk, _)| dk).collect();
            let raw_children = &self.s.dep_memos[frame.dep_memos_mark..];
            let children: Box<[Arc<MemoEntry>]> = if raw_children.len() <= 1 {
                raw_children.into()
            } else {
                let mut seen: SmallVec<[usize; 8]> = SmallVec::new();
                let mut out: Vec<Arc<MemoEntry>> = Vec::with_capacity(raw_children.len());
                for child in raw_children {
                    let ptr = Arc::as_ptr(child) as usize;
                    if !seen.contains(&ptr) {
                        seen.push(ptr);
                        out.push(Arc::clone(child));
                    }
                }
                out.into_boxed_slice()
            };
            self.s.dep_keys.truncate(frame.dep_keys_mark);
            self.s.dep_memos.truncate(frame.dep_memos_mark);
            self.s.low = usize::MAX;
            let entry = Arc::new(MemoEntry {
                vals: vals.as_slice().into(),
                wrote: self.s.wrote[wrote_mark..].into(),
                out: self.s.out[out_mark..].into(),
                deps,
                children,
            });
            self.session
                .memo
                .insert(call_hash, memo_key, Arc::clone(&entry));
            self.push_dep_memo(entry);
        }
        self.s.low = self.s.low.min(saved_low);
        if !batch {
            let elapsed = started.map_or(0, |t0| (t0.elapsed().as_nanos() as u64) * 16);
            self.record(func, Outcome::Miss, elapsed);
        }
        vals
    }

    fn call_define(&mut self, define: &Define, func_id: u32, args: SmallVec<[Vals; 4]>) -> Vals {
        if let Body::Expr(Expr::Lit(vals)) = &define.body {
            return vals.clone();
        }
        let eval_single = |cx: &mut Self, single_args: &[Vals]| {
            cx.memo(func_id, false, single_args, |cx| {
                let mut env: Env = define
                    .params
                    .iter()
                    .copied()
                    .zip(single_args.iter().cloned())
                    .collect();
                match &define.body {
                    Body::Expr(expr) => cx.eval(expr, &mut env),
                    Body::Cases(case_list) => cx.cases(case_list.iter(), &mut env),
                }
            })
        };
        if args.is_empty() || args[0].len() == 1 {
            return eval_single(self, &args);
        }
        let eval_batch = |cx: &mut Self, mut batch_args: SmallVec<[Vals; 4]>| {
            let mut out = Vals::new();
            for item in std::mem::take(&mut batch_args[0]) {
                batch_args[0] = item.one();
                out.extend(eval_single(cx, &batch_args));
            }
            dedup(out)
        };
        if args[0].len() > 4 && self.track_deps && self.session.memo.enabled() {
            self.memo(func_id, true, &args, |cx| eval_batch(cx, args.clone()))
        } else {
            eval_batch(self, args)
        }
    }

    pub fn cases<'c>(&mut self, cases: impl IntoIterator<Item = &'c Case>, env: &mut Env) -> Vals {
        let first_val = env.first().and_then(|entry| entry.1.first().copied());
        let mark = env.len();
        for case in cases {
            env.truncate(mark);
            let matched = match first_val.and_then(Val::loc) {
                Some(loc) => self
                    .up(loc, case.depth)
                    .is_some_and(|anc| self.matches(&case.term, anc, env)),
                None => matches!(case.term, Elem::Any),
            };
            if matched {
                let vals = self.eval(&case.body, env);
                if !vals.is_empty() {
                    env.truncate(mark);
                    return live(vals);
                }
            }
        }
        env.truncate(mark);
        Vals::new()
    }
}
