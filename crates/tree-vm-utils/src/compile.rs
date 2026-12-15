use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::{Val, Vals};
use tree_vm_next::program::{
    FuncMeta, Hole, Op, Pass, PassCase, Pat, PatElem, PatHead, PatItem, PatText, Program,
};

use crate::ir::{
    Body, Elem, Expr, FrontendPlan, Head, Text, collect_captures, free_elem, free_expr, root_guard,
    root_path,
};

pub type CompiledVariants = FxHashMap<u32, Vec<Vec<u32>>>;

fn slot_of(slots: &[Sym], name: Sym) -> Option<u16> {
    slots.iter().rposition(|&s| s == name).map(|i| i as u16)
}

struct Compiler<'a> {
    fe: &'a FrontendPlan,
    prog: Program,
    consts: FxHashMap<Vals, u32>,
    natives: FxHashMap<Sym, u16>,
    compiled_defs: FxHashMap<(usize, u32), u32>,
}

impl<'a> Compiler<'a> {
    fn new(fe: &'a FrontendPlan) -> Self {
        let mut c = Self {
            fe,
            prog: Program {
                phases: fe.phases.clone(),
                scope_sees: fe.scopes.iter().map(|s| s.sees.clone()).collect(),
                scope_names: fe.scope_names.clone(),
                long_strings: fe.long_strings.clone(),
                bits: fe.bits.clone(),
                root: fe.root,
                program_hash: fe.program_hash,
                ..Default::default()
            },
            consts: FxHashMap::default(),
            natives: FxHashMap::default(),
            compiled_defs: FxHashMap::default(),
        };
        c.intern_const(Vals::new());
        c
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

    fn alloc_func(&mut self, name: Sym, arity: u8, memo: bool) -> u32 {
        let id = self.prog.funcs.len() as u32;
        self.prog.funcs.push(FuncMeta {
            name,
            entry: 0,
            arity,
            locals: arity as u16,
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
                | Op::JumpIfEmpty(t)
                | Op::JumpIfNonEmpty(t)
                | Op::Match { fail: t, .. } => *t += base,
                _ => {}
            }
        }
        self.prog.code.extend(ops);
        let f = &mut self.prog.funcs[fid as usize];
        f.entry = base;
        f.locals = locals;
    }

    fn compile_helper(&mut self, scope: usize, params: &[Sym], expr: &Expr) -> u32 {
        let fid = self.alloc_func(Sym::EMPTY, params.len() as u8, false);
        let (mut slots, mut ops) = (params.to_vec(), Vec::new());
        self.emit_expr(scope, expr, &mut slots, &mut ops);
        ops.push(Op::Ret);
        self.finish_func(fid, slots.len() as u16, ops);
        fid
    }

    fn compile_hole(&mut self, scope: usize, expr: &Expr, outer: &[Sym]) -> Hole {
        let mut free = Vec::new();
        free_expr(expr, self.fe.root, &[], outer, &mut free);
        let slots: SmallVec<[u16; 4]> = free.iter().filter_map(|&s| slot_of(outer, s)).collect();
        Hole {
            func: self.compile_helper(scope, &free, expr),
            slots,
        }
    }

    fn compile_define(&mut self, scope: usize, def_id: u32) -> u32 {
        if let Some(&fid) = self.compiled_defs.get(&(scope, def_id)) {
            return fid;
        }
        let def = &self.fe.defines[def_id as usize];
        let fid = self.alloc_func(def.name_sym, def.params.len() as u8, true);
        self.compiled_defs.insert((scope, def_id), fid);
        if let Body::Expr(Expr::Lit(vals)) = &def.body {
            self.prog.funcs[fid as usize].const_lit = Some(self.intern_const(vals.clone()));
            return fid;
        }
        let (mut slots, mut ops) = (def.params.clone(), Vec::new());
        match &def.body {
            Body::Expr(expr) => self.emit_expr(scope, expr, &mut slots, &mut ops),
            Body::Cases(cases) => {
                let (mut done_jumps, arity) = (Vec::new(), def.params.len());
                for case in cases {
                    let mut cs = slots[..arity].to_vec();
                    let pat = self.compile_pat(scope, &case.term, arity, &mut cs);
                    ops.push(Op::Load(0));
                    let mpos = ops.len();
                    ops.push(Op::Match { pat, fail: 0 });
                    self.emit_expr(scope, &case.body, &mut cs, &mut ops);
                    if slots.len() < cs.len() {
                        slots.resize(cs.len(), Sym::EMPTY);
                    }
                    ops.push(Op::Dup);
                    done_jumps.push(ops.len());
                    ops.extend([Op::JumpIfNonEmpty(0), Op::Pop]);
                    ops[mpos] = Op::Match {
                        pat,
                        fail: ops.len() as u32,
                    };
                }
                ops.push(Op::Const(0));
                let done = ops.len() as u32;
                done_jumps
                    .into_iter()
                    .for_each(|p| ops[p] = Op::JumpIfNonEmpty(done));
                ops.push(Op::Live);
            }
        }
        ops.push(Op::Ret);
        self.finish_func(fid, slots.len() as u16, ops);
        fid
    }

    fn compile_pat(&mut self, scope: usize, elem: &Elem, caps: usize, slots: &mut Vec<Sym>) -> u32 {
        let mut captures = Vec::new();
        collect_captures(elem, &mut captures);
        for name in captures {
            if !slots.contains(&name) {
                slots.push(name);
            }
        }
        let pat_elem = self.lower_elem(scope, elem, slots);
        let (up_depth, expected_kinds) = root_path(elem, self.fe.root, &self.fe.scopes[scope].data);
        let root_slot = slot_of(slots, self.fe.root).unwrap_or(u16::MAX);
        let id = self.prog.pats.len() as u32;
        self.prog.pats.push(Pat {
            elem: pat_elem,
            locals: slots.len() as u16,
            caps: caps as u8,
            root_slot,
            up_depth: up_depth as u8,
            expected_kinds: expected_kinds.map(Vec::into_boxed_slice),
        });
        id
    }

    fn lower_head(&mut self, scope: usize, head: &Head, slots: &[Sym], out: &mut Vec<PatHead>) {
        match head {
            Head::Any => out.push(PatHead::Any),
            Head::Kind(k) => out.push(PatHead::Kind(*k)),
            Head::Data(name) => {
                for v in self.fe.scopes[scope].data.get(name).into_iter().flatten() {
                    if let Val::Str(k) = *v {
                        out.push(PatHead::Kind(k));
                    }
                }
            }
            Head::Hole(e) => out.push(PatHead::Hole(self.compile_hole(scope, e, slots))),
            Head::Not(inner) => {
                let mut sub = Vec::new();
                inner
                    .iter()
                    .for_each(|h| self.lower_head(scope, h, slots, &mut sub));
                out.push(PatHead::Not(sub));
            }
        }
    }

    fn lower_text(&mut self, scope: usize, text: &Text, slots: &[Sym]) -> PatText {
        match text {
            Text::Lit(s) => PatText::Lit(*s),
            Text::Regex(p) => PatText::Native(
                self.intern_native(Sym::inline("text")),
                Sym::inline("match"),
                *p,
            ),
            Text::Hole(e) => PatText::Hole(self.compile_hole(scope, e, slots)),
        }
    }

    fn lower_elem(&mut self, scope: usize, elem: &Elem, slots: &[Sym]) -> PatElem {
        let lower_items = |this: &mut Self, items: &[crate::ir::Item]| -> Vec<PatItem> {
            items
                .iter()
                .map(|i| PatItem {
                    neg: i.neg,
                    field: i.field,
                    has_root: root_guard(&i.elem, this.fe.root).is_some(),
                    elem: this.lower_elem(scope, &i.elem, slots),
                    quant: i.quant,
                })
                .collect()
        };
        match elem {
            Elem::Any => PatElem::Any,
            Elem::Alt(alts) => PatElem::Alt(
                alts.iter()
                    .map(|a| self.lower_elem(scope, a, slots))
                    .collect(),
            ),
            Elem::Node(heads, items) => {
                let mut ph = Vec::new();
                heads
                    .iter()
                    .for_each(|h| self.lower_head(scope, h, slots, &mut ph));
                PatElem::Node(ph, lower_items(self, items))
            }
            Elem::Capture(name, test, rekind) => PatElem::Capture {
                slot: slot_of(slots, *name).unwrap_or(0),
                test: test
                    .as_ref()
                    .map(|(neg, inner)| (*neg, Box::new(self.lower_elem(scope, inner, slots)))),
                rekind: *rekind,
            },
            Elem::Hole(e, rekind) => PatElem::Hole(self.compile_hole(scope, e, slots), *rekind),
            Elem::Extend(name, items) => {
                PatElem::Extend(slot_of(slots, *name).unwrap_or(0), lower_items(self, items))
            }
            Elem::Tag(k, t) => {
                PatElem::Tag(*k, t.as_ref().map(|t| self.lower_text(scope, t, slots)))
            }
            Elem::Text(t) => PatElem::Text(self.lower_text(scope, t, slots)),
        }
    }

    fn emit_expr(&mut self, scope: usize, expr: &Expr, slots: &mut Vec<Sym>, ops: &mut Vec<Op>) {
        match expr {
            Expr::Lit(vals) => {
                let cid = self.intern_const(vals.clone());
                ops.push(Op::Const(cid));
            }
            Expr::Data(name) => {
                let cid = self.intern_const(
                    self.fe.scopes[scope]
                        .data
                        .get(name)
                        .cloned()
                        .unwrap_or_default(),
                );
                ops.push(Op::Const(cid));
            }
            Expr::Var(name) => ops.push(slot_of(slots, *name).map_or(Op::Const(0), Op::Load)),
            Expr::Or(alts) => {
                if alts.is_empty() {
                    return ops.push(Op::Const(0));
                }
                let mut jumps = Vec::new();
                for (idx, alt) in alts.iter().enumerate() {
                    self.emit_expr(scope, alt, slots, ops);
                    if idx + 1 < alts.len() {
                        ops.push(Op::Dup);
                        jumps.push(ops.len());
                        ops.extend([Op::JumpIfNonEmpty(0), Op::Pop]);
                    }
                }
                let end = ops.len() as u32;
                jumps
                    .into_iter()
                    .for_each(|p| ops[p] = Op::JumpIfNonEmpty(end));
            }
            Expr::If(c, t, e) => {
                self.emit_expr(scope, c, slots, ops);
                ops.push(Op::Live);
                let j_else = ops.len();
                ops.push(Op::JumpIfEmpty(0));
                self.emit_expr(scope, t, slots, ops);
                let j_end = ops.len();
                ops.push(Op::Jump(0));
                ops[j_else] = Op::JumpIfEmpty(ops.len() as u32);
                self.emit_expr(scope, e, slots, ops);
                ops[j_end] = Op::Jump(ops.len() as u32);
            }
            Expr::With(v, param, b) => {
                self.emit_expr(scope, v, slots, ops);
                ops.extend([Op::Live, Op::Dup]);
                let j_end = ops.len();
                ops.push(Op::JumpIfEmpty(0));
                if let Some(var) = *param {
                    let s = slots.len();
                    slots.push(var);
                    ops.push(Op::Store(s as u16));
                    self.emit_expr(scope, b, slots, ops);
                    slots[s] = Sym::EMPTY;
                } else {
                    ops.push(Op::Pop);
                    self.emit_expr(scope, b, slots, ops);
                }
                ops[j_end] = Op::JumpIfEmpty(ops.len() as u32);
            }
            Expr::Lambda(params, body) => {
                let mut free = Vec::new();
                free_expr(body, self.fe.root, params, slots, &mut free);
                free.iter()
                    .for_each(|&v| ops.push(Op::Load(slot_of(slots, v).expect("free"))));
                let mut full = free.clone();
                full.extend_from_slice(params);
                let func = self.compile_helper(scope, &full, body);
                ops.push(Op::Closure {
                    func,
                    caps: free.len() as u8,
                });
            }
            Expr::Term(elem) => {
                let pat = self.compile_pat(scope, elem, slots.len(), slots);
                ops.push(Op::Build(pat));
            }
            Expr::Pat { elem, bind_root } => {
                let mut bound = Vec::new();
                if *bind_root {
                    bound.push(self.fe.root);
                    collect_captures(elem, &mut bound);
                }
                let mut free = Vec::new();
                free_elem(elem, self.fe.root, &bound, slots, &mut free);
                free.iter()
                    .for_each(|&v| ops.push(Op::Load(slot_of(slots, v).expect("free"))));
                let caps = free.len();
                free.extend_from_slice(&bound);
                let pat = self.compile_pat(scope, elem, caps, &mut free);
                ops.push(Op::BindPat {
                    pat,
                    caps: caps as u8,
                });
            }
            Expr::Call(call) => {
                call.args
                    .iter()
                    .for_each(|a| self.emit_expr(scope, a, slots, ops));
                if let Some(&def_id) = self.fe.scopes[scope].names.get(&call.f) {
                    let func = self.compile_define(scope, def_id);
                    ops.push(Op::Call {
                        func,
                        argc: call.args.len() as u8,
                    });
                } else {
                    call.named
                        .iter()
                        .for_each(|(_, v)| self.emit_expr(scope, v, slots, ops));
                    let names = self.prog.syms.len() as u32;
                    call.named.iter().for_each(|(n, _)| self.prog.syms.push(*n));
                    let id = self.intern_native(call.f);
                    ops.push(Op::Native {
                        id,
                        pos: call.args.len() as u8,
                        named: call.named.len() as u8,
                        names,
                    });
                }
            }
        }
    }

    fn compile_all(mut self) -> (Program, CompiledVariants) {
        let mut all_passes = Vec::with_capacity(self.fe.passes.len());
        for (si, sp) in self.fe.passes.iter().enumerate() {
            let mut per_phase = Vec::with_capacity(sp.len());
            for pp in sp {
                let mut out = Vec::with_capacity(pp.len());
                for raw in pp {
                    let mut groups = Vec::with_capacity(raw.groups.len());
                    for g in &raw.groups {
                        let cases = g
                            .iter()
                            .map(|c| {
                                let mut cs = vec![self.fe.root];
                                let pat = self.compile_pat(si, &c.term, 1, &mut cs);
                                let body = self.compile_helper(si, &cs, &c.body);
                                PassCase { pat, body }
                            })
                            .collect();
                        groups.push(cases);
                    }
                    out.push(Pass {
                        name: raw.name.clone(),
                        repeat: raw.repeat,
                        mounted: raw.mounted,
                        groups,
                        by_kind: raw.by_kind.clone(),
                        any_kind: raw.any_kind.clone(),
                        kind_mask: raw.kind_mask,
                    });
                }
                per_phase.push(out);
            }
            all_passes.push(per_phase);
        }
        self.prog.passes = all_passes;
        let mut variants = CompiledVariants::default();
        for (&base, conds) in &self.fe.variants {
            let compiled = conds
                .iter()
                .map(|ts| {
                    ts.iter()
                        .map(|t| self.compile_pat(base as usize, t, 0, &mut Vec::new()))
                        .collect()
                })
                .collect();
            variants.insert(base, compiled);
        }
        (self.prog, variants)
    }
}

pub fn compile(fe: &FrontendPlan) -> (Program, CompiledVariants) {
    Compiler::new(fe).compile_all()
}
