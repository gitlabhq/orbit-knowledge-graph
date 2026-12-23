use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::{Val, Vals};
use tree_vm_next::program::{
    EmitOp, FuncMeta, Hole, IndexSpec, NavOp, Op, Pass, PassCase, Pat, PatElem, PatHead, PatItem,
    PatText, Program, Quant, ReachSpec, SetOp,
};

use crate::ir::{
    Body, Call, Elem, Expr, FrontendPlan, Head, Item, Text, collect_captures, free_elem, free_expr,
    root_guard, root_path,
};

pub type CompiledVariants = FxHashMap<u32, Vec<Vec<u32>>>;

macro_rules! syms {
    ($($id:ident = $s:literal),* $(,)?) => { $(const $id: Sym = Sym::inline($s);)* };
}
syms!(
    S_UNION = "union",
    S_INTER = "intersect",
    S_DIFF = "difference",
    S_FILE = "file",
    S_ATTR = "attr",
    S_TAG = "tag",
    S_REACH = "reach",
    S_FIELD = "field",
    S_CHILD = "child",
    S_PARENT = "parent",
    S_SCOPE = "scope",
    S_MAP = "map",
    S_FIND = "find",
    S_MIN_BY = "min_by",
    S_MAX_BY = "max_by",
    S_GROUP = "group",
    S_EDGE = "edge",
    S_EMIT = "emit",
    S_PARSE = "parse",
    S_TEXT = "text",
    S_MATCH = "match",
    S_BY = "by",
    S_KEY = "key",
    S_WITHOUT = "without",
);

fn collect_required_kinds(elem: &PatElem, out: &mut Vec<Sym>) {
    match elem {
        PatElem::Node(heads, items) => {
            if let [PatHead::Kind(kind)] = heads.as_slice()
                && !out.contains(kind)
            {
                out.push(*kind);
            }
            for item in items
                .iter()
                .filter(|item| !item.neg && item.quant == Quant::One)
            {
                collect_required_kinds(&item.elem, out);
            }
        }
        PatElem::Capture {
            test: Some((false, inner)),
            ..
        } => collect_required_kinds(inner, out),
        _ => {}
    }
}

fn slot_of(slots: &[Sym], name: Sym) -> Option<u16> {
    slots
        .iter()
        .rposition(|&sym| sym == name)
        .map(|idx| idx as u16)
}

fn lit_val(expr: &Expr) -> Option<Val> {
    match expr {
        Expr::Lit(vals) if vals.len() == 1 => Some(vals[0]),
        _ => None,
    }
}

fn expr_has(expr: &Expr, defs: &FxHashSet<Sym>, check_none: bool, check_eff: bool) -> bool {
    match expr {
        Expr::None => check_none,
        Expr::Or(alts) => alts
            .iter()
            .any(|alt| expr_has(alt, defs, check_none, check_eff)),
        Expr::If(_, then_e, else_e) => {
            expr_has(then_e, defs, check_none, check_eff)
                || expr_has(else_e, defs, check_none, check_eff)
        }
        Expr::With(_, _, body) => expr_has(body, defs, check_none, check_eff),
        Expr::Call(call) => {
            (check_eff && matches!(call.f, S_EDGE | S_EMIT | S_PARSE))
                || defs.contains(&call.f)
                || (call.f == S_UNION
                    && call
                        .args
                        .iter()
                        .any(|arg| expr_has(arg, defs, check_none, check_eff)))
        }
        _ => false,
    }
}

fn find_defs(fe: &FrontendPlan, check_none: bool, check_eff: bool) -> FxHashSet<Sym> {
    let mut set = FxHashSet::default();
    loop {
        let before = set.len();
        for def in &fe.defines {
            if let Body::Expr(expr) = &def.body
                && expr_has(expr, &set, check_none, check_eff)
            {
                set.insert(def.name_sym);
            }
        }
        if set.len() == before {
            break;
        }
    }
    set
}

fn alloc_slot(slots: &mut Vec<Sym>, name: Sym) -> u16 {
    let slot = slots.len() as u16;
    slots.push(name);
    slot
}

fn emit_jump(ops: &mut Vec<Op>) -> usize {
    let pos = ops.len();
    ops.push(Op::Jump(0));
    pos
}

fn emit_branch(ops: &mut Vec<Op>, empty: bool) -> usize {
    let pos = ops.len();
    ops.push(Op::Branch { empty, target: 0 });
    pos
}

fn emit_match(ops: &mut Vec<Op>, pat: u32) -> usize {
    let pos = ops.len();
    ops.push(Op::Match { pat, fail: 0 });
    pos
}

fn emit_iter(ops: &mut Vec<Op>, iter: u16, elem: u16) -> usize {
    let pos = ops.len();
    ops.push(Op::Iter {
        iter,
        elem,
        done: 0,
    });
    pos
}

fn patch_to(ops: &mut [Op], pos: usize, target: u32) {
    match &mut ops[pos] {
        Op::Jump(t)
        | Op::Branch { target: t, .. }
        | Op::Match { fail: t, .. }
        | Op::Iter { done: t, .. } => {
            *t = target;
        }
        _ => unreachable!("patch non-jump op"),
    }
}

fn patch_here(ops: &mut [Op], pos: usize) {
    patch_to(ops, pos, ops.len() as u32);
}

fn patch_stops(ops: &mut Vec<Op>, stops: Vec<usize>, val: u32) {
    if stops.is_empty() {
        return;
    }
    let j_end = emit_jump(ops);
    let stop_pc = ops.len() as u32;
    for pos in stops {
        patch_to(ops, pos, stop_pc);
    }
    ops.push(Op::Const(val));
    patch_here(ops, j_end);
}

struct Compiler<'a> {
    fe: &'a FrontendPlan,
    prog: Program,
    walk_sets: FxHashSet<Sym>,
    effect_defs: FxHashSet<Sym>,
    none_defs: FxHashSet<Sym>,
    inlining: Vec<(usize, u32)>,
    consts: FxHashMap<Vals, u32>,
    natives: FxHashMap<Sym, u16>,
    compiled_defs: FxHashMap<(usize, u32), u32>,
}

impl<'a> Compiler<'a> {
    fn new(fe: &'a FrontendPlan) -> Self {
        let walk_sets = fe
            .phases
            .iter()
            .flat_map(|p| p.walks.iter().copied())
            .collect();
        let mut compiler = Self {
            fe,
            prog: Program {
                phases: fe.phases.clone(),
                scope_kinds: fe.scope_kinds.clone(),
                scope_sees: fe.scopes.iter().map(|s| s.sees.clone()).collect(),
                scope_names: fe.scope_names.clone(),
                long_strings: fe.long_strings.clone(),
                bits: fe.bits.clone(),
                root: fe.root,
                program_hash: fe.program_hash,
                ..Default::default()
            },
            walk_sets,
            effect_defs: find_defs(fe, false, true),
            none_defs: find_defs(fe, true, false),
            inlining: Vec::new(),
            consts: FxHashMap::default(),
            natives: FxHashMap::default(),
            compiled_defs: FxHashMap::default(),
        };
        compiler.prog.program_hash[0] ^= 6;
        compiler.intern_const(Vals::new());
        compiler
    }

    fn intern_const(&mut self, vals: Vals) -> u32 {
        if let Some(&id) = self.consts.get(&vals) {
            return id;
        }
        let id = self.prog.consts.len() as u32;
        self.prog.consts.push(vals.clone());
        self.consts.insert(vals, id);
        id
    }

    fn intern_native(&mut self, sym: Sym) -> u16 {
        *self.natives.entry(sym).or_insert_with(|| {
            let id = self.prog.native_names.len() as u16;
            self.prog.native_names.push(sym);
            id
        })
    }

    fn push_sym(&mut self, sym: Sym) -> u32 {
        let id = self.prog.syms.len() as u32;
        self.prog.syms.push(sym);
        id
    }

    fn alloc_func(&mut self, name: Sym, memo: bool) -> u32 {
        let id = self.prog.funcs.len() as u32;
        self.prog.funcs.push(FuncMeta {
            name,
            entry: 0,
            len: 0,
            locals: 0,
            const_lit: None,
            memo,
        });
        id
    }

    fn finish_func(&mut self, fid: u32, locals: u16, mut ops: Vec<Op>) {
        let base = self.prog.code.len() as u32;
        for op in &mut ops {
            match op {
                Op::Jump(t)
                | Op::Branch { target: t, .. }
                | Op::Match { fail: t, .. }
                | Op::Iter { done: t, .. } => *t += base,
                _ => {}
            }
        }
        let len = ops.len() as u32;
        self.prog.code.extend(ops);
        let meta = &mut self.prog.funcs[fid as usize];
        meta.entry = base;
        meta.len = len;
        meta.locals = locals;
    }

    fn compile_helper(
        &mut self,
        scope: usize,
        params: &[Sym],
        expr: &Expr,
        pass_case: bool,
    ) -> u32 {
        let fid = self.alloc_func(Sym::EMPTY, false);
        let (mut slots, mut ops, mut stops) = (params.to_vec(), Vec::new(), Vec::new());
        self.emit_expr(scope, expr, &mut slots, &mut ops, Some(&mut stops));
        let stop_val = if pass_case {
            self.intern_const(Val::Int(0).one())
        } else {
            0
        };
        patch_stops(&mut ops, stops, stop_val);
        ops.push(Op::Ret);
        self.finish_func(fid, slots.len() as u16, ops);
        fid
    }

    fn compile_hole(&mut self, scope: usize, expr: &Expr, outer: &[Sym]) -> Hole {
        let mut free = Vec::new();
        free_expr(expr, self.fe.root, &[], outer, &mut free);
        let slots: SmallVec<[u16; 4]> = free.iter().filter_map(|&s| slot_of(outer, s)).collect();
        Hole {
            func: self.compile_helper(scope, &free, expr, false),
            slots,
        }
    }

    fn compile_define(&mut self, scope: usize, def_id: u32) -> u32 {
        if let Some(&fid) = self.compiled_defs.get(&(scope, def_id)) {
            return fid;
        }
        let def = &self.fe.defines[def_id as usize];
        let fid = self.alloc_func(def.name_sym, true);
        self.compiled_defs.insert((scope, def_id), fid);
        if let Body::Expr(Expr::Lit(vals)) = &def.body {
            self.prog.funcs[fid as usize].const_lit = Some(self.intern_const(vals.clone()));
            return fid;
        }
        let (mut slots, mut ops) = (def.params.clone(), Vec::new());
        match &def.body {
            Body::Expr(expr) => {
                let mut stops = Vec::new();
                self.emit_expr(scope, expr, &mut slots, &mut ops, Some(&mut stops));
                patch_stops(&mut ops, stops, 0);
            }
            Body::Cases(cases) => {
                let (arity, mut done_jumps, mut stops) = (def.params.len(), Vec::new(), Vec::new());
                for case in cases {
                    let mut case_slots = slots[..arity].to_vec();
                    let pat = self.compile_pat(scope, &case.term, arity, &mut case_slots, false);
                    ops.push(Op::Load(0));
                    let mpos = emit_match(&mut ops, pat);
                    self.emit_expr(
                        scope,
                        &case.body,
                        &mut case_slots,
                        &mut ops,
                        Some(&mut stops),
                    );
                    if slots.len() < case_slots.len() {
                        slots.resize(case_slots.len(), Sym::EMPTY);
                    }
                    ops.push(Op::Dup);
                    done_jumps.push(emit_branch(&mut ops, false));
                    ops.push(Op::Pop);
                    patch_here(&mut ops, mpos);
                }
                let stop_pc = ops.len() as u32;
                for pos in stops {
                    patch_to(&mut ops, pos, stop_pc);
                }
                ops.push(Op::Const(0));
                let done = ops.len() as u32;
                for pos in done_jumps {
                    patch_to(&mut ops, pos, done);
                }
            }
        }
        if ops
            .iter()
            .any(|op| matches!(op, Op::Emit(EmitOp::Out | EmitOp::Kv { .. })))
        {
            self.prog.funcs[fid as usize].memo = false;
        }
        ops.push(Op::Ret);
        self.finish_func(fid, slots.len() as u16, ops);
        fid
    }

    fn compile_pat(
        &mut self,
        scope: usize,
        elem: &Elem,
        caps: usize,
        slots: &mut Vec<Sym>,
        fresh: bool,
    ) -> u32 {
        let mut captures = Vec::new();
        collect_captures(elem, &mut captures);
        let check_from = if fresh { caps } else { 0 };
        for name in captures {
            if !slots[check_from..].contains(&name) {
                slots.push(name);
            }
        }
        let pat_elem = self.lower_elem(scope, elem, slots, None);
        let (up_depth, expected_kinds) = root_path(elem, self.fe.root, &self.fe.scopes[scope].data);
        let root_slot = slots[check_from..]
            .iter()
            .rposition(|&s| s == self.fe.root)
            .map_or(u16::MAX, |i| (check_from + i) as u16);
        let mut required_kinds = Vec::new();
        collect_required_kinds(&pat_elem, &mut required_kinds);
        let id = self.prog.pats.len() as u32;
        self.prog.pats.push(Pat {
            elem: pat_elem,
            locals: slots.len() as u16,
            caps: caps as u8,
            root_slot,
            up_depth: up_depth as u8,
            required_kinds: required_kinds.into_boxed_slice(),
            expected_kinds: expected_kinds.map(Vec::into_boxed_slice),
        });
        id
    }

    fn lower_hole(
        &mut self,
        scope: usize,
        expr: &Expr,
        slots: &mut Vec<Sym>,
        ops: Option<&mut Vec<Op>>,
    ) -> Result<u16, Hole> {
        match ops {
            Some(build_ops) => Ok(self.eval_to_slot(scope, expr, slots, build_ops)),
            None => match expr {
                Expr::Var(var) if let Some(slot) = slot_of(slots, *var) => Ok(slot),
                _ => Err(self.compile_hole(scope, expr, slots)),
            },
        }
    }

    fn lower_head(
        &mut self,
        scope: usize,
        head: &Head,
        slots: &mut Vec<Sym>,
        mut ops: Option<&mut Vec<Op>>,
        out: &mut Vec<PatHead>,
    ) {
        match head {
            Head::Any => out.push(PatHead::Any),
            Head::Kind(kind) => out.push(PatHead::Kind(*kind)),
            Head::Data(name) => {
                for val in self.fe.scopes[scope].data.get(name).into_iter().flatten() {
                    if let Val::Str(kind) = *val {
                        out.push(PatHead::Kind(kind));
                    }
                }
            }
            Head::Hole(expr) => match self.lower_hole(scope, expr, slots, ops) {
                Ok(slot) => out.push(PatHead::Slot(slot)),
                Err(hole) => out.push(PatHead::Hole(hole)),
            },
            Head::Not(inner) => {
                let mut sub = Vec::new();
                for item in inner {
                    self.lower_head(scope, item, slots, ops.as_deref_mut(), &mut sub);
                }
                out.push(PatHead::Not(sub));
            }
        }
    }

    fn lower_text(
        &mut self,
        scope: usize,
        text: &Text,
        slots: &mut Vec<Sym>,
        ops: Option<&mut Vec<Op>>,
    ) -> PatText {
        match text {
            Text::Lit(sym) => PatText::Lit(*sym),
            Text::Regex(pat) if ops.is_some() => PatText::Lit(*pat),
            Text::Regex(pat) => PatText::Native(self.intern_native(S_TEXT), S_MATCH, *pat),
            Text::Hole(expr) => match self.lower_hole(scope, expr, slots, ops) {
                Ok(slot) => PatText::Slot(slot),
                Err(hole) => PatText::Hole(hole),
            },
        }
    }

    fn lower_items(
        &mut self,
        scope: usize,
        items: &[Item],
        slots: &mut Vec<Sym>,
        mut ops: Option<&mut Vec<Op>>,
    ) -> Vec<PatItem> {
        items
            .iter()
            .map(|item| PatItem {
                neg: item.neg,
                field: item.field,
                has_root: ops.is_none() && root_guard(&item.elem, self.fe.root).is_some(),
                elem: self.lower_elem(scope, &item.elem, slots, ops.as_deref_mut()),
                quant: item.quant,
            })
            .collect()
    }

    fn lower_elem(
        &mut self,
        scope: usize,
        elem: &Elem,
        slots: &mut Vec<Sym>,
        mut ops: Option<&mut Vec<Op>>,
    ) -> PatElem {
        match elem {
            Elem::Any => PatElem::Any,
            Elem::Alt(alts) => PatElem::Alt(
                alts.iter()
                    .map(|alt| self.lower_elem(scope, alt, slots, ops.as_deref_mut()))
                    .collect(),
            ),
            Elem::Node(heads, items) => {
                let mut lowered = Vec::new();
                for head in heads {
                    self.lower_head(scope, head, slots, ops.as_deref_mut(), &mut lowered);
                }
                PatElem::Node(lowered, self.lower_items(scope, items, slots, ops))
            }
            Elem::Capture(name, test, rekind) => PatElem::Capture {
                slot: slot_of(slots, *name).unwrap_or(0),
                test: ops
                    .is_none()
                    .then(|| {
                        test.as_ref().map(|(neg, inner)| {
                            (*neg, Box::new(self.lower_elem(scope, inner, slots, None)))
                        })
                    })
                    .flatten(),
                rekind: *rekind,
            },
            Elem::Hole(expr, rekind) => match self.lower_hole(scope, expr, slots, ops) {
                Ok(slot) => PatElem::Slot(slot, *rekind),
                Err(hole) => PatElem::Hole(hole, *rekind),
            },
            Elem::Extend(name, items) => PatElem::Extend(
                slot_of(slots, *name).unwrap_or(0),
                self.lower_items(scope, items, slots, ops),
            ),
            Elem::Tag(key, text) => PatElem::Tag(
                *key,
                text.as_ref().map(|t| self.lower_text(scope, t, slots, ops)),
            ),
            Elem::Text(text) => PatElem::Text(self.lower_text(scope, text, slots, ops)),
        }
    }

    fn eval_to_slot(
        &mut self,
        scope: usize,
        expr: &Expr,
        slots: &mut Vec<Sym>,
        ops: &mut Vec<Op>,
    ) -> u16 {
        if let Expr::Var(var) = expr
            && let Some(slot) = slot_of(slots, *var)
        {
            return slot;
        }
        self.emit_expr(scope, expr, slots, ops, None);
        let slot = alloc_slot(slots, Sym::EMPTY);
        ops.push(Op::Store(slot));
        slot
    }

    fn emit_stop(&self, ops: &mut Vec<Op>, stop: Option<&mut Vec<usize>>) {
        if let Some(stops) = stop {
            stops.push(emit_jump(ops));
        } else {
            ops.push(Op::Const(0));
        }
    }

    fn emit_iter_loop(
        &mut self,
        slots: &mut Vec<Sym>,
        ops: &mut Vec<Op>,
        param: Sym,
        body: impl FnOnce(&mut Self, &mut Vec<Sym>, &mut Vec<Op>, u16, u32),
    ) {
        let iter = alloc_slot(slots, Sym::EMPTY);
        let elem = alloc_slot(slots, param);
        ops.push(Op::Store(iter));
        let loop_pc = ops.len() as u32;
        let iter_pos = emit_iter(ops, iter, elem);
        body(self, slots, ops, elem, loop_pc);
        slots[elem as usize] = Sym::EMPTY;
        ops.push(Op::Jump(loop_pc));
        patch_here(ops, iter_pos);
    }

    fn emit_keyed(
        &mut self,
        scope: usize,
        xs: &Expr,
        key_arg: &Expr,
        stringify_key: bool,
        slots: &mut Vec<Sym>,
        ops: &mut Vec<Op>,
    ) -> (u16, u16) {
        self.emit_expr(scope, xs, slots, ops, None);
        let vals_acc = alloc_slot(slots, Sym::EMPTY);
        let keys_acc = alloc_slot(slots, Sym::EMPTY);
        let missing = self.intern_const(Val::Str(Sym::EMPTY).one());
        let text_id = stringify_key.then(|| self.intern_native(S_TEXT));
        let param = match key_arg {
            Expr::Lambda(params, _) => params.first().copied().unwrap_or(Sym::EMPTY),
            _ => Sym::EMPTY,
        };
        ops.extend([
            Op::Const(0),
            Op::Store(vals_acc),
            Op::Const(0),
            Op::Store(keys_acc),
        ]);
        self.emit_iter_loop(slots, ops, param, |this, slots, ops, elem, _| {
            ops.extend([
                Op::Load(vals_acc),
                Op::Load(elem),
                Op::Set(SetOp::Extend),
                Op::Store(vals_acc),
            ]);
            match key_arg {
                Expr::Lambda(_, body) => this.emit_expr(scope, body, slots, ops, None),
                other => this.emit_expr(scope, other, slots, ops, None),
            }
            if let Some(tid) = text_id {
                ops.push(Op::Leaf { id: tid, argc: 1 });
            }
            ops.push(Op::Dup);
            let j_ok = emit_branch(ops, false);
            ops.extend([Op::Pop, Op::Const(missing)]);
            patch_here(ops, j_ok);
            let key_iter = alloc_slot(slots, Sym::EMPTY);
            let first_key = alloc_slot(slots, Sym::EMPTY);
            ops.push(Op::Store(key_iter));
            let k_pos = emit_iter(ops, key_iter, first_key);
            ops.extend([
                Op::Load(keys_acc),
                Op::Load(first_key),
                Op::Set(SetOp::Extend),
                Op::Store(keys_acc),
            ]);
            patch_here(ops, k_pos);
        });
        (vals_acc, keys_acc)
    }

    fn emit_expr(
        &mut self,
        scope: usize,
        expr: &Expr,
        slots: &mut Vec<Sym>,
        ops: &mut Vec<Op>,
        mut stop: Option<&mut Vec<usize>>,
    ) {
        match expr {
            Expr::None => self.emit_stop(ops, stop),
            Expr::Lit(vals) => {
                let cid = self.intern_const(vals.clone());
                ops.push(Op::Const(cid));
            }
            Expr::Data(name) => {
                let vals = self.fe.scopes[scope]
                    .data
                    .get(name)
                    .cloned()
                    .unwrap_or_default();
                let cid = self.intern_const(vals);
                ops.push(Op::Const(cid));
            }
            Expr::Var(name) => ops.push(slot_of(slots, *name).map_or(Op::Const(0), Op::Load)),
            Expr::Or(alts) => {
                if alts.is_empty() {
                    return ops.push(Op::Const(0));
                }
                let (mut local_stops, use_outer, mut jumps) =
                    (Vec::new(), stop.is_some(), Vec::new());
                for (idx, alt) in alts.iter().enumerate() {
                    let target = if use_outer {
                        stop.as_deref_mut()
                    } else {
                        Some(&mut local_stops)
                    };
                    self.emit_expr(scope, alt, slots, ops, target);
                    if idx + 1 < alts.len() {
                        ops.push(Op::Dup);
                        jumps.push(emit_branch(ops, false));
                        ops.push(Op::Pop);
                    }
                }
                patch_stops(ops, local_stops, 0);
                let end = ops.len() as u32;
                for pos in jumps {
                    patch_to(ops, pos, end);
                }
            }
            Expr::If(cond, then_e, else_e) => {
                self.emit_expr(scope, cond, slots, ops, None);
                let j_else = emit_branch(ops, true);
                self.emit_expr(scope, then_e, slots, ops, stop.as_deref_mut());
                let j_end = emit_jump(ops);
                patch_here(ops, j_else);
                self.emit_expr(scope, else_e, slots, ops, stop);
                patch_here(ops, j_end);
            }
            Expr::With(val_e, param, body) => {
                self.emit_expr(scope, val_e, slots, ops, None);
                ops.push(Op::Dup);
                let j_end = emit_branch(ops, true);
                if let Some(var) = *param {
                    let slot = alloc_slot(slots, var);
                    ops.push(Op::Store(slot));
                    self.emit_expr(scope, body, slots, ops, stop);
                    slots[slot as usize] = Sym::EMPTY;
                } else {
                    ops.push(Op::Pop);
                    self.emit_expr(scope, body, slots, ops, stop);
                }
                patch_here(ops, j_end);
            }
            Expr::Term(elem) => {
                let pat_elem = self.lower_elem(scope, elem, slots, Some(ops));
                let id = self.prog.pats.len() as u32;
                self.prog.pats.push(Pat {
                    elem: pat_elem,
                    locals: slots.len() as u16,
                    caps: slots.len() as u8,
                    root_slot: u16::MAX,
                    up_depth: 0,
                    required_kinds: Box::new([]),
                    expected_kinds: None,
                });
                ops.push(Op::Build(id));
            }
            Expr::Lambda(..) | Expr::Pat { .. } => ops.push(Op::Const(0)),
            Expr::Call(call) => {
                if let Some(&def_id) = self.fe.scopes[scope].names.get(&call.f) {
                    if stop.is_some()
                        && self.none_defs.contains(&call.f)
                        && !self.inlining.contains(&(scope, def_id))
                        && let Body::Expr(body) = &self.fe.defines[def_id as usize].body
                        && self.fe.defines[def_id as usize].params.len() == call.args.len()
                    {
                        let params = self.fe.defines[def_id as usize].params.clone();
                        let base = slots.len();
                        slots.resize(base + params.len(), Sym::EMPTY);
                        for (idx, arg) in call.args.iter().enumerate() {
                            self.emit_expr(scope, arg, slots, ops, None);
                            ops.push(Op::Store((base + idx) as u16));
                        }
                        let j_empty = (!params.is_empty()).then(|| {
                            ops.push(Op::Load(base as u16));
                            emit_branch(ops, true)
                        });
                        for (idx, &param) in params.iter().enumerate() {
                            slots[base + idx] = param;
                        }
                        self.inlining.push((scope, def_id));
                        self.emit_expr(scope, body, slots, ops, stop);
                        self.inlining.pop();
                        slots[base..base + params.len()].fill(Sym::EMPTY);
                        if let Some(j_empty) = j_empty {
                            let j_done = emit_jump(ops);
                            patch_here(ops, j_empty);
                            ops.push(Op::Const(0));
                            patch_here(ops, j_done);
                        }
                        return;
                    }
                    call.args
                        .iter()
                        .for_each(|arg| self.emit_expr(scope, arg, slots, ops, None));
                    let func = self.compile_define(scope, def_id);
                    ops.push(Op::Call {
                        func,
                        argc: call.args.len() as u8,
                    });
                    if stop.is_some() && self.effect_defs.contains(&call.f) {
                        ops.push(Op::Pop);
                        self.emit_stop(ops, stop);
                    }
                } else if !self.try_emit_builtin(scope, call, slots, ops, stop) {
                    call.args
                        .iter()
                        .for_each(|arg| self.emit_expr(scope, arg, slots, ops, None));
                    let id = self.intern_native(call.f);
                    ops.push(Op::Leaf {
                        id,
                        argc: call.args.len() as u8,
                    });
                }
            }
        }
    }

    fn emit_pat_filter(
        &mut self,
        scope: usize,
        elem: &Elem,
        keep: bool,
        slots: &mut Vec<Sym>,
        ops: &mut Vec<Op>,
    ) {
        let acc = alloc_slot(slots, Sym::EMPTY);
        ops.extend([Op::Const(0), Op::Store(acc)]);
        self.emit_iter_loop(slots, ops, Sym::EMPTY, |this, slots, ops, cand, loop_pc| {
            let mut pat_slots = slots.clone();
            let pat = this.compile_pat(scope, elem, slots.len(), &mut pat_slots, false);
            if slots.len() < pat_slots.len() {
                slots.resize(pat_slots.len(), Sym::EMPTY);
            }
            ops.push(Op::Load(cand));
            let mpos = emit_match(ops, pat);
            if !keep {
                ops.push(Op::Jump(loop_pc));
                patch_here(ops, mpos);
            }
            ops.extend([
                Op::Load(acc),
                Op::Load(cand),
                Op::Set(SetOp::Extend),
                Op::Store(acc),
            ]);
            if keep {
                patch_here(ops, mpos);
            }
        });
        ops.extend([Op::Load(acc), Op::Const(0), Op::Set(SetOp::Union)]);
    }

    fn emit_group(&mut self, scope: usize, args: &[Expr], slots: &mut Vec<Sym>, ops: &mut Vec<Op>) {
        let Some(xs) = args.first() else {
            return ops.push(Op::Const(0));
        };
        let (key_arg, red_arg) = (args.get(1), args.get(2));
        let emit_red = |this: &mut Self, slots: &mut Vec<Sym>, ops: &mut Vec<Op>| {
            if let Some(Expr::Lambda(params, body)) = red_arg {
                let slot = alloc_slot(slots, params.first().copied().unwrap_or(Sym::EMPTY));
                ops.push(Op::Store(slot));
                this.emit_expr(scope, body, slots, ops, None);
                slots[slot as usize] = Sym::EMPTY;
            }
        };
        let const_non_empty = match key_arg {
            Some(Expr::Lambda(_, body)) => matches!(**body, Expr::Lit(ref vs) if !vs.is_empty()),
            Some(Expr::Lit(vs)) => !vs.is_empty(),
            _ => false,
        };
        if const_non_empty {
            self.emit_expr(scope, xs, slots, ops, None);
            ops.extend([Op::Const(0), Op::Set(SetOp::Union), Op::Dup]);
            let j_end = emit_branch(ops, true);
            emit_red(self, slots, ops);
            patch_here(ops, j_end);
            return;
        }
        let Some(key_expr) = key_arg else {
            return ops.push(Op::Const(0));
        };
        let (vals_slot, keys_slot) = self.emit_keyed(scope, xs, key_expr, true, slots, ops);
        let slice_id = self.intern_native(Sym::inline("__group_slice"));
        let empty_str = self.intern_const(Val::Str(Sym::EMPTY).one());
        let out_slot = alloc_slot(slots, Sym::EMPTY);
        ops.extend([
            Op::Const(0),
            Op::Store(out_slot),
            Op::Load(keys_slot),
            Op::Const(empty_str),
            Op::Set(SetOp::Difference),
        ]);
        self.emit_iter_loop(slots, ops, Sym::EMPTY, |this, slots, ops, key_cur, _| {
            ops.extend([
                Op::Load(vals_slot),
                Op::Load(keys_slot),
                Op::Load(key_cur),
                Op::Leaf {
                    id: slice_id,
                    argc: 3,
                },
            ]);
            emit_red(this, slots, ops);
            ops.extend([
                Op::Load(out_slot),
                Op::Set(SetOp::Extend),
                Op::Store(out_slot),
            ]);
        });
        ops.extend([Op::Load(out_slot), Op::Const(0), Op::Set(SetOp::Union)]);
    }

    fn emit_edge(
        &mut self,
        scope: usize,
        args: &[Expr],
        slots: &mut Vec<Sym>,
        ops: &mut Vec<Op>,
        stop: Option<&mut Vec<usize>>,
    ) {
        let Some(Val::Int(kind)) = args.first().and_then(lit_val) else {
            return self.emit_stop(ops, stop);
        };
        let kind = kind as u16;
        let from_slot = self.eval_to_slot(scope, &args[1], slots, ops);
        ops.push(Op::Load(from_slot));
        let j1 = emit_branch(ops, true);
        let to_slot = self.eval_to_slot(scope, &args[2], slots, ops);
        ops.push(Op::Load(to_slot));
        let j2 = emit_branch(ops, true);
        let attr_args = &args[3..];
        let argc = (2 + attr_args.len()) as u8;
        if !attr_args.iter().any(|a| matches!(a, Expr::Lambda(..))) {
            ops.extend([Op::Load(from_slot), Op::Load(to_slot)]);
            attr_args
                .iter()
                .for_each(|arg| self.emit_expr(scope, arg, slots, ops, None));
            ops.push(Op::Emit(EmitOp::Edge { kind, argc }));
        } else {
            let hoisted: Vec<Option<u16>> = attr_args
                .iter()
                .map(|arg| {
                    (!matches!(arg, Expr::Lambda(..)))
                        .then(|| self.eval_to_slot(scope, arg, slots, ops))
                })
                .collect();
            ops.push(Op::Load(to_slot));
            self.emit_iter_loop(slots, ops, Sym::EMPTY, |this, slots, ops, elem, _| {
                ops.extend([Op::Load(from_slot), Op::Load(elem)]);
                for (arg, slot) in attr_args.iter().zip(&hoisted) {
                    match (arg, slot) {
                        (_, Some(hoisted_slot)) => ops.push(Op::Load(*hoisted_slot)),
                        (Expr::Lambda(params, body), None) => {
                            let param_slot =
                                alloc_slot(slots, params.first().copied().unwrap_or(Sym::EMPTY));
                            ops.extend([Op::Load(elem), Op::Store(param_slot)]);
                            this.emit_expr(scope, body, slots, ops, None);
                            slots[param_slot as usize] = Sym::EMPTY;
                        }
                        _ => unreachable!(),
                    }
                }
                ops.push(Op::Emit(EmitOp::Edge { kind, argc }));
            });
        }
        let done = ops.len() as u32;
        patch_to(ops, j1, done);
        patch_to(ops, j2, done);
        self.emit_stop(ops, stop);
    }

    fn emit_reach(&mut self, scope: usize, call: &Call, slots: &mut Vec<Sym>, ops: &mut Vec<Op>) {
        let (args, named) = (call.args.as_slice(), call.named.as_slice());
        let find_named = |key: Sym| named.iter().find(|(k, _)| *k == key).map(|(_, e)| e);
        if let Some(Expr::Pat { elem, .. }) = args.get(1) {
            let (mut stop_pat, mut stop_kinds) = (None, SmallVec::<[Sym; 2]>::new());
            for arg in args.iter().skip(2) {
                match arg {
                    Expr::Pat { elem: se, .. } => stop_pat = Some(se.clone()),
                    Expr::Lit(v) if v.first() == Some(&Val::Int(1)) => {
                        stop_kinds.extend(self.fe.scope_kinds.iter().copied());
                    }
                    _ => {}
                }
            }
            let (by_expr, key_expr) = (find_named(S_BY), find_named(S_KEY));
            let static_set = match args.first().and_then(lit_val) {
                Some(Val::Str(sym)) if self.walk_sets.contains(&sym) => Some(sym),
                _ => None,
            };
            let (mut free, mut pat_bound) = (Vec::new(), vec![self.fe.root]);
            collect_captures(elem, &mut pat_bound);
            free_elem(elem, self.fe.root, &pat_bound, slots, &mut free);
            if let Some(by) = by_expr {
                free_expr(by, self.fe.root, &pat_bound, slots, &mut free);
            }
            if let Some(sp) = &stop_pat {
                free_elem(sp, self.fe.root, &[], slots, &mut free);
            }
            let pat_caps = if free.is_empty() { 0 } else { slots.len() };
            let mut pat_slots = if pat_caps > 0 {
                slots.clone()
            } else {
                Vec::new()
            };
            pat_slots.push(self.fe.root);
            let pat = self.compile_pat(scope, elem, pat_caps, &mut pat_slots, true);
            let by_func = by_expr.map(|by| match by {
                Expr::Lambda(_, body) => self.compile_helper(scope, &pat_slots, body, false),
                other => self.compile_helper(scope, &pat_slots, other, false),
            });
            let stop_id = stop_pat.as_ref().map(|sp| {
                let mut sp_slots = if pat_caps > 0 {
                    slots.clone()
                } else {
                    Vec::new()
                };
                self.compile_pat(scope, sp, pat_caps, &mut sp_slots, false)
            });
            let index = self.prog.indexes.len() as u16;
            let set = (pat_caps == 0).then_some(static_set).flatten();
            self.prog.indexes.push(IndexSpec {
                set,
                scope: scope as u32,
                pat,
                by: by_func,
                stop: stop_id,
                stop_kinds,
                keyed: key_expr.is_some(),
            });
            if set.is_none() {
                self.emit_expr(scope, &args[0], slots, ops, None);
            }
            if let Some(ke) = key_expr {
                self.emit_expr(scope, ke, slots, ops, None);
            }
            ops.push(Op::Query {
                index,
                keyed: key_expr.is_some(),
            });
            return;
        }

        let without = find_named(S_WITHOUT)
            .and_then(lit_val)
            .and_then(|val| match val {
                Val::Int(n) => Some(n as u8),
                _ => None,
            })
            .unwrap_or(u8::MAX);
        let nav = match args.get(1).and_then(lit_val) {
            Some(Val::Str(S_PARENT)) => NavOp::Parent,
            Some(Val::Str(S_CHILD)) => NavOp::Children,
            Some(Val::Str(S_SCOPE)) => NavOp::Scope,
            Some(Val::Int(packed)) => NavOp::Edge {
                kind: (packed >> 8) as u16,
                slot: (packed & 0xff) as u8,
                without,
            },
            _ => return ops.push(Op::Const(0)),
        };
        let (mut depth, mut stop_pat, mut lambda) = (None, None, None);
        for arg in args.iter().skip(2) {
            match arg {
                Expr::Lit(v) if let Some(Val::Int(n)) = v.first() => depth = Some(*n as u16),
                Expr::Pat { elem, .. } => stop_pat = Some(elem.clone()),
                Expr::Lambda(params, body) => lambda = Some((params.clone(), body.clone())),
                _ => {}
            }
        }
        self.emit_expr(scope, &args[0], slots, ops, None);
        if depth == Some(1) && stop_pat.is_none() && lambda.is_none() {
            ops.push(Op::Nav(nav));
            return;
        }
        let stop_id = stop_pat.as_ref().map(|sp| {
            let mut sp_slots = slots.clone();
            let id = self.compile_pat(scope, sp, slots.len(), &mut sp_slots, false);
            if slots.len() < sp_slots.len() {
                slots.resize(sp_slots.len(), Sym::EMPTY);
            }
            id
        });
        let Some((params, body)) = lambda else {
            let spec_id = self.prog.reaches.len() as u16;
            self.prog.reaches.push(ReachSpec {
                nav,
                depth,
                stop: stop_id,
            });
            ops.push(Op::Nav(NavOp::Reach(spec_id)));
            return;
        };

        let acyclic = matches!(nav, NavOp::Parent | NavOp::Scope | NavOp::Children);
        let level = alloc_slot(slots, Sym::EMPTY);
        let seen = alloc_slot(slots, Sym::EMPTY);
        let first_hop = alloc_slot(slots, Sym::EMPTY);
        let hops_slot = alloc_slot(slots, Sym::EMPTY);
        let hop_elem = alloc_slot(slots, Sym::EMPTY);
        let true_cid = self.intern_const(Val::Int(1).one());
        ops.extend([
            Op::Store(level),
            Op::Const(0),
            Op::Store(seen),
            Op::Const(true_cid),
            Op::Store(first_hop),
        ]);
        if let Some(d) = depth {
            let cid = self.intern_const(std::iter::repeat_n(Val::Int(0), d as usize).collect());
            ops.extend([Op::Const(cid), Op::Store(hops_slot)]);
        }
        let loop_pc = ops.len() as u32;
        let hop_iter_pos = depth.map(|_| emit_iter(ops, hops_slot, hop_elem));
        ops.push(Op::Load(level));
        let j_done1 = emit_branch(ops, true);
        if let Some(sp) = stop_id {
            let next = alloc_slot(slots, Sym::EMPTY);
            ops.extend([Op::Const(0), Op::Store(next), Op::Load(level)]);
            self.emit_iter_loop(slots, ops, Sym::EMPTY, |_, _, ops, loc, inner_pc| {
                ops.push(Op::Load(first_hop));
                let j_step = emit_branch(ops, false);
                ops.push(Op::Load(loc));
                let mpos = emit_match(ops, sp);
                ops.push(Op::Jump(inner_pc));
                let step_pc = ops.len() as u32;
                patch_to(ops, j_step, step_pc);
                patch_to(ops, mpos, step_pc);
                ops.extend([
                    Op::Load(next),
                    Op::Load(loc),
                    Op::Nav(nav),
                    Op::Set(SetOp::Extend),
                    Op::Store(next),
                ]);
            });
            ops.extend([
                Op::Const(0),
                Op::Store(first_hop),
                Op::Load(next),
                Op::Const(0),
                Op::Set(SetOp::Union),
            ]);
        } else {
            ops.extend([Op::Load(level), Op::Nav(nav)]);
        }
        if !acyclic {
            ops.extend([Op::Load(seen), Op::Set(SetOp::Difference)]);
        }
        ops.extend([Op::Dup, Op::Store(level)]);
        let j_done2 = emit_branch(ops, true);
        if !acyclic {
            ops.extend([
                Op::Load(seen),
                Op::Load(level),
                Op::Set(SetOp::Extend),
                Op::Store(seen),
            ]);
        }
        let param_slot = alloc_slot(slots, params.first().copied().unwrap_or(Sym::EMPTY));
        ops.extend([Op::Load(level), Op::Store(param_slot)]);
        self.emit_expr(scope, &body, slots, ops, None);
        slots[param_slot as usize] = Sym::EMPTY;
        ops.push(Op::Dup);
        let j_found = emit_branch(ops, false);
        ops.extend([Op::Pop, Op::Jump(loop_pc)]);
        let done_pc = ops.len() as u32;
        if let Some(pos) = hop_iter_pos {
            patch_to(ops, pos, done_pc);
        }
        patch_to(ops, j_done1, done_pc);
        patch_to(ops, j_done2, done_pc);
        ops.push(Op::Const(0));
        patch_here(ops, j_found);
    }

    fn try_emit_builtin(
        &mut self,
        scope: usize,
        call: &Call,
        slots: &mut Vec<Sym>,
        ops: &mut Vec<Op>,
        stop: Option<&mut Vec<usize>>,
    ) -> bool {
        let (func, args, named) = (call.f, call.args.as_slice(), call.named.as_slice());
        match func {
            S_EDGE => self.emit_edge(scope, args, slots, ops, stop),
            S_EMIT => {
                if !named.is_empty() {
                    named
                        .iter()
                        .for_each(|(_, val)| self.emit_expr(scope, val, slots, ops, None));
                    let keys_start = self.prog.syms.len() as u32;
                    named.iter().for_each(|(key, _)| self.prog.syms.push(*key));
                    ops.push(Op::Emit(EmitOp::Kv {
                        keys_start,
                        count: named.len() as u8,
                    }));
                } else if let Some(first) = args.first() {
                    self.emit_expr(scope, first, slots, ops, None);
                    ops.push(Op::Emit(EmitOp::Out));
                }
                self.emit_stop(ops, stop);
            }
            S_PARSE => {
                args.iter()
                    .for_each(|arg| self.emit_expr(scope, arg, slots, ops, None));
                let id = self.intern_native(func);
                ops.extend([
                    Op::Leaf {
                        id,
                        argc: args.len() as u8,
                    },
                    Op::Pop,
                ]);
                self.emit_stop(ops, stop);
            }
            S_UNION if named.is_empty() => {
                if args.is_empty() {
                    ops.push(Op::Const(0));
                } else if let Some(outer_stops) = stop
                    && args
                        .iter()
                        .any(|a| expr_has(a, &self.effect_defs, true, true))
                {
                    let flag = alloc_slot(slots, Sym::EMPTY);
                    let marker = self.intern_const(Val::Int(1).one());
                    ops.extend([Op::Const(0), Op::Store(flag)]);
                    for (idx, arg) in args.iter().enumerate() {
                        let mut arg_stops = Vec::new();
                        self.emit_expr(scope, arg, slots, ops, Some(&mut arg_stops));
                        if !arg_stops.is_empty() {
                            let j_ok = emit_jump(ops);
                            let sp = ops.len() as u32;
                            for pos in arg_stops {
                                patch_to(ops, pos, sp);
                            }
                            ops.extend([Op::Const(marker), Op::Store(flag), Op::Const(0)]);
                            patch_here(ops, j_ok);
                        }
                        if idx > 0 {
                            ops.push(Op::Set(SetOp::Extend));
                        }
                    }
                    ops.extend([Op::Const(0), Op::Set(SetOp::Union), Op::Dup]);
                    let j_non_empty = emit_branch(ops, false);
                    ops.push(Op::Load(flag));
                    let j_no_stop = emit_branch(ops, true);
                    ops.push(Op::Pop);
                    outer_stops.push(emit_jump(ops));
                    let done = ops.len() as u32;
                    patch_to(ops, j_non_empty, done);
                    patch_to(ops, j_no_stop, done);
                } else {
                    for (idx, arg) in args.iter().enumerate() {
                        self.emit_expr(scope, arg, slots, ops, None);
                        if idx > 0 {
                            ops.push(Op::Set(SetOp::Extend));
                        }
                    }
                    ops.extend([Op::Const(0), Op::Set(SetOp::Union)]);
                }
            }
            S_INTER | S_DIFF if named.is_empty() => {
                let keep = func == S_INTER;
                if args.is_empty() {
                    ops.push(Op::Const(0));
                    return true;
                }
                self.emit_expr(scope, &args[0], slots, ops, None);
                for other in &args[1..] {
                    match other {
                        Expr::Pat { elem, .. } => {
                            self.emit_pat_filter(scope, elem, keep, slots, ops)
                        }
                        _ => {
                            self.emit_expr(scope, other, slots, ops, None);
                            ops.push(Op::Set(if keep {
                                SetOp::Intersect
                            } else {
                                SetOp::Difference
                            }));
                        }
                    }
                }
            }
            S_MAP | S_FIND
                if named.is_empty()
                    && args.len() == 2
                    && let Expr::Lambda(params, body) = &args[1]
                    && params.len() <= 1 =>
            {
                self.emit_expr(scope, &args[0], slots, ops, None);
                let param = params.first().copied().unwrap_or(Sym::EMPTY);
                if func == S_MAP {
                    let acc = alloc_slot(slots, Sym::EMPTY);
                    ops.extend([Op::Const(0), Op::Store(acc)]);
                    self.emit_iter_loop(slots, ops, param, |this, slots, ops, _, _| {
                        ops.push(Op::Load(acc));
                        this.emit_expr(scope, body, slots, ops, None);
                        ops.extend([Op::Set(SetOp::Extend), Op::Store(acc)]);
                    });
                    ops.extend([Op::Load(acc), Op::Const(0), Op::Set(SetOp::Union)]);
                } else {
                    let mut j_found = 0;
                    self.emit_iter_loop(slots, ops, param, |this, slots, ops, _, _| {
                        this.emit_expr(scope, body, slots, ops, None);
                        ops.push(Op::Dup);
                        j_found = emit_branch(ops, false);
                        ops.push(Op::Pop);
                    });
                    ops.push(Op::Const(0));
                    patch_here(ops, j_found);
                }
            }
            S_MIN_BY | S_MAX_BY if named.is_empty() && args.len() == 2 => {
                let (vals_slot, keys_slot) =
                    self.emit_keyed(scope, &args[0], &args[1], false, slots, ops);
                let name = if func == S_MAX_BY {
                    "__pick_max"
                } else {
                    "__pick_min"
                };
                let pick_id = self.intern_native(Sym::inline(name));
                ops.extend([
                    Op::Load(vals_slot),
                    Op::Load(keys_slot),
                    Op::Leaf {
                        id: pick_id,
                        argc: 2,
                    },
                ]);
            }
            S_GROUP if named.is_empty() => self.emit_group(scope, args, slots, ops),
            S_FILE if args.len() == 1 && named.is_empty() => {
                self.emit_expr(scope, &args[0], slots, ops, None);
                ops.push(Op::Nav(NavOp::Root));
            }
            S_ATTR
                if args.len() == 1
                    && let [(S_TAG, val)] = named
                    && let Some(Val::Str(tag)) = lit_val(val) =>
            {
                self.emit_expr(scope, &args[0], slots, ops, None);
                ops.push(Op::Nav(NavOp::Tag(self.push_sym(tag))));
            }
            S_REACH
                if let [(S_FIELD, val)] = named
                    && let Some(Val::Str(fld)) = lit_val(val)
                    && !fld.is_empty()
                    && (args.len() == 1
                        || (lit_val(&args[1]) == Some(Val::Str(S_CHILD))
                            && (args.len() == 2
                                || (args.len() == 3
                                    && lit_val(&args[2]) == Some(Val::Int(1)))))) =>
            {
                self.emit_expr(scope, &args[0], slots, ops, None);
                ops.push(Op::Nav(NavOp::Child(self.push_sym(fld))));
            }
            S_REACH => self.emit_reach(scope, call, slots, ops),
            _ => return false,
        }
        true
    }

    fn compile_pass(&mut self, scope_idx: usize, raw: &crate::ir::RawPass) -> Pass {
        let groups = raw
            .groups
            .iter()
            .map(|group| {
                group
                    .iter()
                    .map(|case| {
                        let mut case_slots = vec![self.fe.root];
                        let pat =
                            self.compile_pat(scope_idx, &case.term, 1, &mut case_slots, false);
                        let body = self.compile_helper(scope_idx, &case_slots, &case.body, true);
                        PassCase { pat, body }
                    })
                    .collect()
            })
            .collect();
        Pass {
            name: raw.name.clone(),
            repeat: raw.repeat,
            mounted: raw.mounted,
            bottom_up: raw.bottom_up,
            stage: 0,
            groups,
            by_kind: raw.by_kind.clone(),
            any_kind: raw.any_kind.clone(),
            kind_mask: raw.kind_mask,
        }
    }

    fn compile_all(mut self) -> (Program, CompiledVariants) {
        self.prog.passes = self
            .fe
            .passes
            .iter()
            .enumerate()
            .map(|(scope_idx, scope_passes)| {
                scope_passes
                    .iter()
                    .map(|phase_passes| {
                        phase_passes
                            .iter()
                            .map(|raw| self.compile_pass(scope_idx, raw))
                            .collect()
                    })
                    .collect()
            })
            .collect();
        merge_local_prefix(&mut self.prog);
        compute_phase_indexes(&mut self.prog);
        let variants = self
            .fe
            .variants
            .iter()
            .map(|(&base, conds)| {
                let compiled = conds
                    .iter()
                    .map(|terms| {
                        terms
                            .iter()
                            .map(|term| {
                                self.compile_pat(base as usize, term, 0, &mut Vec::new(), false)
                            })
                            .collect()
                    })
                    .collect();
                (base, compiled)
            })
            .collect();
        (self.prog, variants)
    }
}

pub fn compile(fe: &FrontendPlan) -> (Program, CompiledVariants) {
    Compiler::new(fe).compile_all()
}

const IMPURE_NATIVES: &[&str] = &[
    "ssa_lookup",
    "ssa_phi_prev",
    "ssa_before",
    "elsewhere",
    "in_files",
    "instances",
    "prefix_patterns",
];

fn walk_heads(heads: &[PatHead], push: &mut impl FnMut(u32)) {
    for head in heads {
        match head {
            PatHead::Hole(hole) => push(hole.func),
            PatHead::Not(inner) => walk_heads(inner, push),
            _ => {}
        }
    }
}

fn walk_pat(
    elem: &PatElem,
    on_native: &mut impl FnMut(u16) -> bool,
    push: &mut impl FnMut(u32),
) -> bool {
    match elem {
        PatElem::Node(heads, items) => {
            walk_heads(heads, push);
            items
                .iter()
                .all(|item| walk_pat(&item.elem, on_native, push))
        }
        PatElem::Alt(alts) => alts.iter().all(|alt| walk_pat(alt, on_native, push)),
        PatElem::Capture {
            test: Some((_, inner)),
            ..
        } => walk_pat(inner, on_native, push),
        PatElem::Hole(hole, _) => {
            push(hole.func);
            true
        }
        PatElem::Extend(_, items) => items
            .iter()
            .all(|item| walk_pat(&item.elem, on_native, push)),
        PatElem::Tag(_, Some(text)) | PatElem::Text(text) => match text {
            PatText::Hole(hole) => {
                push(hole.func);
                true
            }
            PatText::Native(id, _, _) => on_native(*id),
            PatText::Lit(_) | PatText::Slot(_) => true,
        },
        _ => true,
    }
}

fn walk_phase(
    prog: &Program,
    phase_idx: usize,
    mut on_const: impl FnMut(u32) -> bool,
    mut on_native: impl FnMut(u16) -> bool,
    mut on_op: impl FnMut(Op) -> bool,
) -> bool {
    let (mut seen_funcs, mut seen_pats) = (FxHashSet::default(), FxHashSet::default());
    let (mut func_work, mut pat_work) = (Vec::new(), Vec::new());
    let add_func = |fid, seen: &mut FxHashSet<u32>, work: &mut Vec<u32>| {
        if seen.insert(fid) {
            work.push(fid);
        }
    };
    let add_pat = |pid, seen: &mut FxHashSet<u32>, work: &mut Vec<u32>| {
        if seen.insert(pid) {
            work.push(pid);
        }
    };
    for case in prog
        .passes
        .iter()
        .flat_map(|sp| &sp[phase_idx])
        .flat_map(|pass| &pass.groups)
        .flatten()
    {
        add_pat(case.pat, &mut seen_pats, &mut pat_work);
        add_func(case.body, &mut seen_funcs, &mut func_work);
    }
    while !pat_work.is_empty() || !func_work.is_empty() {
        while let Some(pid) = pat_work.pop() {
            if !walk_pat(&prog.pats[pid as usize].elem, &mut on_native, &mut |fid| {
                add_func(fid, &mut seen_funcs, &mut func_work);
            }) {
                return false;
            }
        }
        while let Some(fid) = func_work.pop() {
            let meta = &prog.funcs[fid as usize];
            if let Some(cid) = meta.const_lit {
                if !on_const(cid) {
                    return false;
                }
                continue;
            }
            for &op in &prog.code[meta.entry as usize..(meta.entry + meta.len) as usize] {
                if !on_op(op) {
                    return false;
                }
                match op {
                    Op::Call { func, .. } => add_func(func, &mut seen_funcs, &mut func_work),
                    Op::Match { pat, .. } | Op::Build(pat) => {
                        add_pat(pat, &mut seen_pats, &mut pat_work)
                    }
                    Op::Nav(NavOp::Reach(spec_id)) => {
                        if let Some(stop) = prog.reaches[spec_id as usize].stop {
                            add_pat(stop, &mut seen_pats, &mut pat_work);
                        }
                    }
                    Op::Query { index, .. } => {
                        let spec = &prog.indexes[index as usize];
                        add_pat(spec.pat, &mut seen_pats, &mut pat_work);
                        if let Some(by) = spec.by {
                            add_func(by, &mut seen_funcs, &mut func_work);
                        }
                        if let Some(stop) = spec.stop {
                            add_pat(stop, &mut seen_pats, &mut pat_work);
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    true
}

fn merge_local_prefix(prog: &mut Program) {
    if prog.phases.is_empty() {
        return;
    }
    let walk_sets: FxHashSet<Sym> = prog
        .phases
        .iter()
        .flat_map(|p| p.walks.iter().copied())
        .collect();
    let impure = |id: u16| {
        IMPURE_NATIVES
            .iter()
            .any(|name| Sym::from_str(name) == prog.native_names[id as usize])
    };
    let ok_const = |cid: u32| {
        !prog.consts[cid as usize]
            .iter()
            .any(|v| matches!(v, Val::Str(s) if walk_sets.contains(s)))
    };
    let count = (0..prog.phases.len())
        .take_while(|&idx| {
            let phase = &prog.phases[idx];
            phase.exclusive
                && phase.walks.len() == 1
                && phase.walks == prog.phases[0].walks
                && walk_phase(
                    prog,
                    idx,
                    ok_const,
                    |id| !impure(id),
                    |op| match op {
                        Op::Const(cid) => ok_const(cid),
                        Op::Leaf { id, .. } => !impure(id),
                        Op::Emit(_) | Op::Nav(NavOp::Edge { .. }) => false,
                        Op::Nav(NavOp::Reach(spec_id)) => {
                            !matches!(prog.reaches[spec_id as usize].nav, NavOp::Edge { .. })
                        }
                        Op::Query { index, .. } => prog.indexes[index as usize].set.is_none(),
                        _ => true,
                    },
                )
        })
        .count();
    if count == 0 {
        return;
    }
    prog.phases[0].local = true;
    if count == 1 {
        return;
    }
    prog.phases[0].name = prog.phases[..count]
        .iter()
        .map(|phase| phase.name.as_str())
        .collect::<Vec<_>>()
        .join("+");
    for scope_passes in &mut prog.passes {
        let mut merged = Vec::new();
        for (stage, passes) in scope_passes.drain(0..count).enumerate() {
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
        .map(|pass| pass.stage)
        .max()
        .unwrap_or(0);
    prog.phases.drain(1..count);
}

fn compute_phase_indexes(prog: &mut Program) {
    prog.phase_indexes = (0..prog.phases.len())
        .map(|phase_idx| {
            let mut seen = FxHashSet::default();
            walk_phase(
                prog,
                phase_idx,
                |_| true,
                |_| true,
                |op| {
                    if let Op::Query { index, .. } = op
                        && prog.indexes[index as usize].set.is_some()
                    {
                        seen.insert(index);
                    }
                    true
                },
            );
            let mut ids: Vec<u16> = seen.into_iter().collect();
            ids.sort_unstable();
            ids
        })
        .collect();
}
