use std::time::Instant;

use smallvec::SmallVec;

use crate::base::arena::{Id, hash};
use crate::base::val::{Loc, Val, Vals, dedup, dedup_by, hash_vals_128, live};
use crate::ir::{Body, Call, Case, Define, Elem, Env, Expr, Outcome, env_get};
use crate::session::BATCH_FUNC_BIT;
use crate::vm::cx::{ActiveCall, Cx, push_unique};

impl<'a> Cx<'a> {
    pub fn arg(&mut self, call: &Call, pos: usize, env: &mut Env) -> Vals {
        call.args
            .get(pos)
            .map_or_else(Vals::new, |expr| self.eval(expr, env))
    }

    pub fn sym(&mut self, call: &Call, pos: usize, env: &mut Env) -> &'a str {
        let vals = self.arg(call, pos, env);
        let sym = vals.first().map_or(0, |&val| self.symbol(val));
        self.session.symbols.resolve(sym)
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

    #[inline]
    fn verify_memo(&mut self, id: u32) -> bool {
        let crag = &self.session.crag;
        let memo = crag.memos.get(Id(id));
        if self.s.local_tree_rev == 0
            && self.s.local_tag_vers.is_empty()
            && memo.rev == self.session.rel.rev
        {
            return true;
        }
        if let Some(&ok) = self.s.verified.get(&id) {
            return ok;
        }
        let dep_keys = memo.dep_keys;
        let dep_memos = memo.dep_memos;
        let ok =
            crag.dep_keys
                .get(dep_keys)
                .iter()
                .all(|&(key, ver)| self.dep_version(key) == ver)
                && crag.dep_memos.get(dep_memos).iter().all(|&child| {
                    stacker::maybe_grow(1 << 16, 1 << 22, || self.verify_memo(child))
                });
        self.s.verified.insert(id, ok);
        ok
    }

    fn memo(
        &mut self,
        stat_func: u32,
        memo_func: u32,
        args: &[Vals],
        mut body: impl FnMut(&mut Self) -> Vals,
    ) -> Vals {
        if self.s.in_emit {
            return body(self);
        }
        let cache = self.track_deps && self.session.crag.memoize(memo_func);
        if !cache && !self.s.busy_funcs.contains(&memo_func) {
            let started = (memo_func == stat_func
                && self.session.cfg.observe
                && self.s.counts.misses & 15 == 0)
                .then(Instant::now);
            self.s.busy_funcs.push(memo_func);
            let vals = stacker::maybe_grow(1 << 16, 1 << 22, || body(self));
            self.s.busy_funcs.pop();
            if memo_func == stat_func {
                let elapsed = started.map_or(0, |t0| (t0.elapsed().as_nanos() as u64) * 16);
                self.record(stat_func, Outcome::Miss, elapsed);
            }
            return vals;
        }

        let mut key: SmallVec<[Val; 8]> = SmallVec::from_elem(Val::Int(self.scope as i64), 1);
        for arg in args {
            if arg.len() <= 4 {
                key.extend_from_slice(arg);
            } else {
                let digest = hash_vals_128(arg);
                key.extend_from_slice(&[
                    Val::Node(Loc::new(u32::MAX, arg.len() as u32)),
                    Val::Int(digest as i64),
                    Val::Int((digest >> 64) as i64),
                ]);
            }
            key.push(Val::Stop);
        }
        let call_hash = hash(&(self.phase_idx, memo_func, key.as_slice()));

        if let Some((cycle_depth, _)) =
            self.s
                .busy_hash
                .iter()
                .enumerate()
                .rev()
                .find(|&(idx, &busy_hash)| {
                    busy_hash == call_hash
                        && self.s.busy[idx].func == memo_func
                        && self.s.busy[idx].key == key
                })
        {
            self.s.busy[cycle_depth].reentered = true;
            self.s.low = self.s.low.min(cycle_depth);
            self.record(stat_func, Outcome::Cycle, 0);
            return self.s.busy[cycle_depth].value.clone();
        }

        if cache {
            for id in self
                .session
                .crag
                .find(call_hash, self.phase_idx, memo_func, &key)
            {
                if self.verify_memo(id.0) {
                    self.session.crag.note(memo_func, true);
                    self.session.crag.touch(id);
                    push_unique(&mut self.s.dep_memos, self.s.dm_floor, id.0);
                    let crag = &self.session.crag;
                    let memo = crag.memos.get(id);
                    self.s.wrote.extend_from_slice(crag.edges.get(memo.edges));
                    self.s.out.extend_from_slice(crag.out.get(memo.out));
                    self.record(stat_func, Outcome::Hit, 0);
                    return Vals::from_slice(crag.vals.get(memo.val));
                }
            }
            self.session.crag.note(memo_func, false);
        }

        let started =
            (memo_func == stat_func && self.session.cfg.observe && self.s.counts.misses & 15 == 0)
                .then(Instant::now);
        let frame = self.push_dep_frame();
        let wrote_mark = self.s.wrote.len();
        let out_mark = self.s.out.len();
        let saved_low = std::mem::replace(&mut self.s.low, usize::MAX);
        let depth = self.s.busy.len();
        let start_steps = self.s.steps;

        self.s.busy_hash.push(call_hash);
        self.s.busy.push(ActiveCall {
            func: memo_func,
            key,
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
        let key = self.s.busy.pop().expect("active call").key;
        self.s.dk_floor = frame.prev_dk_floor;
        self.s.dm_floor = frame.prev_dm_floor;

        let raw_keys = &self.s.dep_keys[frame.dep_keys_mark..];
        let cost = if had_cycle {
            64
        } else {
            self.s.steps - start_steps
        };
        let should_store = cache
            && !self.s.no_crag
            && !self.is_cut()
            && self.s.low >= depth
            && (cost >= 8
                || !self.s.wrote[wrote_mark..].is_empty()
                || !self.s.out[out_mark..].is_empty())
            && raw_keys.iter().all(|&(dep_key, ver)| {
                self.local_delta(dep_key) == 0 && self.dep_version(dep_key) == ver
            });
        if should_store {
            let dedup_keys: SmallVec<[_; 8]> = dedup_by(raw_keys, |&(dep_key, _)| dep_key);
            let dedup_memos: SmallVec<[_; 8]> =
                dedup_by(&self.s.dep_memos[frame.dep_memos_mark..], |&memo_id| {
                    memo_id
                });
            self.s.low = usize::MAX;
            let id = self.session.crag.push(
                call_hash,
                self.phase_idx,
                memo_func,
                cost.clamp(1, u32::MAX as u64) as u32,
                self.session.rel.rev,
                None,
                &key,
                &vals,
                &self.s.wrote[wrote_mark..],
                &self.s.out[out_mark..],
                &dedup_keys,
                &dedup_memos,
            );
            if self.s.local_tree_rev != 0 || !self.s.local_tag_vers.is_empty() {
                self.s.verified.insert(id.0, true);
            }
            self.s.dep_keys.truncate(frame.dep_keys_mark);
            self.s.dep_memos.truncate(frame.dep_memos_mark);
            self.s.dep_memos.push(id.0);
        }
        self.s.low = self.s.low.min(saved_low);
        if memo_func == stat_func {
            let elapsed = started.map_or(0, |t0| (t0.elapsed().as_nanos() as u64) * 16);
            self.record(stat_func, Outcome::Miss, elapsed);
        }
        vals
    }

    fn call_define(&mut self, define: &Define, func_id: u32, args: SmallVec<[Vals; 4]>) -> Vals {
        if let Body::Expr(Expr::Lit(vals)) = &define.body {
            return vals.clone();
        }
        let eval_single = |cx: &mut Self, single_args: &[Vals]| {
            cx.memo(func_id, func_id, single_args, |cx| {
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
        let batch_func = func_id | BATCH_FUNC_BIT;
        if args[0].len() > 4 && self.track_deps && self.session.crag.memoize(batch_func) {
            self.memo(func_id, batch_func, &args, |cx| {
                eval_batch(cx, args.clone())
            })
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
