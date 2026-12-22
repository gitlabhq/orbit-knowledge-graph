use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Loc, TRUE, Val, Vals, live};
use crate::program::{Hole, PatElem, PatHead, PatItem, PatText, Quant};
use crate::tree::{NAMED_FLAG, NONE, SYNTH};
use crate::vm::cx::{Args, Cx, Stage};

#[derive(Clone, Copy)]
pub(crate) struct PatState {
    pub bp: usize,
    pub root: u16,
    pub bound: u128,
}

impl PatState {
    #[inline]
    pub fn new(bp: usize, root: u16, caps: usize) -> Self {
        let bound = if caps >= 128 {
            u128::MAX
        } else {
            (1u128 << caps) - 1
        };
        Self { bp, root, bound }
    }

    #[inline]
    pub(crate) fn has(self, slot: u16) -> bool {
        (self.bound >> slot) & 1 != 0
    }

    #[inline]
    fn set(&mut self, slots: &mut [Vals], slot: u16, val: Vals) {
        slots[self.bp + slot as usize] = val;
        self.bound |= 1u128 << slot;
    }

    #[inline]
    fn rollback(&mut self, slots: &mut [Vals], saved: u128) {
        let mut diff = self.bound & !saved;
        while diff != 0 {
            let s = diff.trailing_zeros() as usize;
            slots[self.bp + s].clear();
            diff &= diff - 1;
        }
        self.bound = saved;
    }
}

fn is_flat(item: &PatItem) -> bool {
    matches!(item.elem, PatElem::Tag(..) | PatElem::Text(_))
}

fn item_heads(elem: &PatElem) -> Option<&[PatHead]> {
    match elem {
        PatElem::Node(heads, _) => Some(heads),
        PatElem::Capture {
            test: Some((false, inner)),
            ..
        } => item_heads(inner),
        _ => None,
    }
}

#[inline]
fn heads_static(heads: &[PatHead], kind: Sym) -> Option<bool> {
    match heads {
        [PatHead::Kind(k)] => Some(kind == *k),
        [PatHead::Any] => Some(true),
        _ => heads_static_any(heads, kind),
    }
}

#[inline]
fn heads_static_any(heads: &[PatHead], kind: Sym) -> Option<bool> {
    for h in heads {
        match h {
            PatHead::Any => return Some(true),
            PatHead::Kind(k) if kind == *k => return Some(true),
            PatHead::Not(inner) if !heads_static_any(inner, kind)? => return Some(true),
            PatHead::Hole(_) => return None,
            PatHead::Kind(_) | PatHead::Not(_) => {}
        }
    }
    Some(false)
}

impl<'a> Cx<'a> {
    fn eval_hole(&mut self, hole: &Hole, bp: usize) -> Vals {
        let args: SmallVec<[Vals; 4]> = hole
            .slots
            .iter()
            .map(|&s| self.s.stack[bp + s as usize].clone())
            .collect();
        self.call_closure_raw(hole.func, &[], &args)
    }

    fn text_ok(&mut self, pat: &PatText, val: Val, bp: usize) -> bool {
        match pat {
            PatText::Lit(lit) => self.val_text_eq(val, *lit),
            PatText::Native(id, a, b) => {
                let pos = [val.one(), Val::Str(*a).one(), Val::Str(*b).one()];
                let native = self.plan.natives[*id as usize];
                !native(
                    self,
                    &Args {
                        pos: &pos,
                        named_keys: &[],
                        named_vals: &[],
                    },
                )
                .is_empty()
            }
            PatText::Hole(h) => {
                let target = self.symbol(val);
                self.eval_hole(h, bp)
                    .iter()
                    .any(|&c| self.symbol(c) == target)
            }
        }
    }

    #[cold]
    fn head_ok_hole(&mut self, heads: &[PatHead], kind: Sym, bp: usize) -> bool {
        heads.iter().any(|h| match h {
            PatHead::Any => true,
            PatHead::Kind(k) => kind == *k,
            PatHead::Hole(hole) => self.eval_hole(hole, bp).contains(&Val::Str(kind)),
            PatHead::Not(inner) => !self.head_ok_hole(inner, kind, bp),
        })
    }

    pub(crate) fn match_elem(&mut self, elem: &PatElem, at: Loc, st: &mut PatState) -> bool {
        match elem {
            PatElem::Any => true,
            PatElem::Alt(alts) => alts.iter().any(|a| self.match_elem(a, at, st)),
            PatElem::Capture { slot, test, .. } => {
                let bound = st.has(*slot);
                if bound && !self.s.stack[st.bp + *slot as usize].contains(&Val::Node(at)) {
                    return false;
                }
                if let Some((neg, inner)) = test {
                    let saved = st.bound;
                    let ok = self.match_elem(inner, at, st);
                    if *neg || !ok {
                        st.rollback(&mut self.s.stack, saved);
                    }
                    if ok == *neg {
                        return false;
                    }
                }
                if !bound {
                    st.set(&mut self.s.stack, *slot, Val::Node(at).one());
                }
                true
            }
            PatElem::Node(heads, items) => {
                let kind = self.node_kind(at);
                if !heads_static(heads, kind)
                    .unwrap_or_else(|| self.head_ok_hole(heads, kind, st.bp))
                {
                    return false;
                }
                self.match_node_items(items, at, st)
            }
            PatElem::Text(p) => self.text_ok(p, Val::Node(at), st.bp),
            PatElem::Tag(k, p) => match (self.node_tag(at, *k), p) {
                (None, _) => false,
                (Some(_), None) => true,
                (Some(v), Some(pat)) => self.text_ok(pat, v, st.bp),
            },
            PatElem::Hole(h, _) => self.eval_hole(h, st.bp).contains(&Val::Node(at)),
            PatElem::Extend(..) => false,
        }
    }

    fn scan_kid(
        &mut self,
        item: &PatItem,
        at: Loc,
        from: u32,
        end: u32,
        st: &mut PatState,
        keep: bool,
    ) -> (u32, Vals) {
        let (mut kid, stop_at) = if item.quant != Quant::Star
            && item.has_root
            && st.root != u16::MAX
            && st.has(st.root)
            && let [Val::Node(loc)] = self.s.stack[st.bp + st.root as usize].as_slice()
            && loc.tree == at.tree
        {
            let target = loc.node;
            let tree = self.tree(at.tree);
            let Some(direct) = tree
                .ancestors(target)
                .find(|&a| tree.nodes[a as usize].parent == at.node)
                .filter(|&c| {
                    from != NONE
                        && (from == tree.first_kid(at.node)
                            || if tree.is_frozen() {
                                c >= from
                            } else {
                                tree.kids(at.node)
                                    .skip_while(|&s| s != from)
                                    .any(|s| s == c)
                            })
                })
            else {
                return (NONE, Vals::new());
            };
            (direct, tree.next_sibling(direct))
        } else {
            (from, end)
        };
        let saved = st.bound;
        let mut collected = Vals::new();
        let heads = item_heads(&item.elem);
        while kid != NONE && kid != stop_at {
            let tree = self.tree(at.tree);
            let mut skipped = 0u64;
            while kid != NONE
                && kid != stop_at
                && !(item.field.is_none_or(|f| f == tree.field(kid))
                    && heads.is_none_or(|hs| heads_static(hs, tree.kind(kid)) != Some(false)))
            {
                skipped += 1;
                kid = tree.next_sibling(kid);
            }
            let done = kid == NONE || kid == stop_at;
            let next = if done { NONE } else { tree.next_sibling(kid) };
            if !self.tick(skipped + u64::from(!done)) {
                return (NONE, Vals::new());
            }
            if done {
                break;
            }
            let loc = Loc::new(at.tree, kid);
            let ok = match &item.elem {
                PatElem::Node(hs, items)
                    if !hs
                        .iter()
                        .any(|h| matches!(h, PatHead::Hole(_) | PatHead::Not(_))) =>
                {
                    self.match_node_items(items, loc, st)
                }
                _ => self.match_elem(&item.elem, loc, st),
            };
            if !keep || !ok || item.quant == Quant::Star {
                st.rollback(&mut self.s.stack, saved);
            }
            if ok {
                if item.quant != Quant::Star {
                    return (kid, collected);
                }
                collected.push(Val::Node(loc));
            }
            kid = next;
        }
        (NONE, collected)
    }

    #[inline]
    fn match_node_items(&mut self, items: &[PatItem], at: Loc, st: &mut PatState) -> bool {
        if items.is_empty() {
            return true;
        }
        let saved = st.bound;
        let (mut ok, mut has_seq) = (true, false);
        for i in items {
            if is_flat(i) {
                if self.match_elem(&i.elem, at, st) == i.neg {
                    ok = false;
                    break;
                }
            } else {
                has_seq = true;
            }
        }
        ok = ok && (!has_seq || self.sequence(items, at, st));
        if !ok {
            st.rollback(&mut self.s.stack, saved);
        }
        ok
    }

    fn sequence(&mut self, items: &[PatItem], at: Loc, st: &mut PatState) -> bool {
        let first = self.tree(at.tree).first_kid(at.node);
        if first == NONE {
            for item in items.iter().filter(|i| !is_flat(i) && !i.neg) {
                if item.quant == Quant::One {
                    return false;
                }
                if let PatElem::Capture { slot, .. } = item.elem {
                    st.set(&mut self.s.stack, slot, Vals::new());
                }
            }
            return true;
        }
        let mut pos = first;
        for (idx, item) in items.iter().enumerate().filter(|(_, i)| !is_flat(i)) {
            if !self.tick(1) {
                return false;
            }
            if item.neg {
                if self.scan_kid(item, at, first, NONE, st, false).0 != NONE {
                    return false;
                }
            } else if item.quant == Quant::Star {
                let end = items[idx + 1..]
                    .iter()
                    .find(|n| !is_flat(n) && !n.neg && n.quant != Quant::Star)
                    .map_or(NONE, |n| self.scan_kid(n, at, pos, NONE, st, false).0);
                let got = self.scan_kid(item, at, pos, end, st, false).1;
                if let PatElem::Capture { slot, .. } = item.elem {
                    st.set(&mut self.s.stack, slot, got);
                }
                pos = end;
            } else {
                match self.scan_kid(item, at, pos, NONE, st, true).0 {
                    NONE if item.quant == Quant::Opt => {
                        if let PatElem::Capture { slot, .. } = item.elem {
                            st.set(&mut self.s.stack, slot, Vals::new());
                        }
                    }
                    NONE => return false,
                    matched => pos = self.tree(at.tree).next_sibling(matched),
                }
            }
        }
        true
    }

    pub(crate) fn match_pat_slots(
        &mut self,
        pat_id: u32,
        bp: usize,
        caps: usize,
        at: Loc,
        bind_root: Option<Loc>,
        use_up: bool,
    ) -> Option<PatState> {
        let pat = &self.plan.program.pats[pat_id as usize];
        let anc = if use_up {
            self.up(at, pat.up_depth as usize)?
        } else {
            at
        };
        let end = bp + pat.locals as usize;
        if self.s.stack.len() < end {
            self.s.stack.resize_with(end, Vals::new);
        } else {
            self.s.stack[bp + caps..end]
                .iter_mut()
                .for_each(Vals::clear);
        }
        let mut st = PatState::new(bp, pat.root_slot, caps);
        if let Some(root) = bind_root
            && pat.root_slot != u16::MAX
        {
            st.set(&mut self.s.stack, pat.root_slot, Val::Node(root).one());
        }
        self.match_elem(&pat.elem, anc, &mut st).then_some(st)
    }

    pub(crate) fn match_pat_raw(&mut self, pat_id: u32, bp: usize, caps: usize, at: Loc) -> bool {
        let ok = self
            .match_pat_slots(pat_id, bp, caps, at, None, false)
            .is_some();
        self.s.stack.truncate(bp);
        ok
    }

    pub(crate) fn match_pat_in_frame(&mut self, pat_id: u32, cand: Option<Val>, bp: usize) -> bool {
        let pat = &self.plan.program.pats[pat_id as usize];
        match cand.and_then(Val::loc) {
            Some(loc) => self
                .match_pat_slots(pat_id, bp, pat.caps as usize, loc, None, true)
                .is_some(),
            None => matches!(pat.elem, PatElem::Any),
        }
    }

    pub(crate) fn build_pat_in_frame(&mut self, pat_id: u32, bp: usize) -> Vals {
        let anchor = self.s.anchor;
        let mut built = Vec::new();
        self.build_elem(
            anchor,
            &self.plan.program.pats[pat_id as usize].elem,
            bp,
            &mut built,
        );
        built
            .into_iter()
            .map(|id| Val::Node(Loc::new(anchor.tree, id)))
            .collect()
    }

    fn build_elem(&mut self, anchor: Loc, elem: &PatElem, bp: usize, out: &mut Vec<u32>) {
        match elem {
            PatElem::Node(heads, items) => {
                let kind = match heads.first() {
                    Some(PatHead::Kind(k)) => *k,
                    Some(PatHead::Hole(h)) => self
                        .eval_hole(h, bp)
                        .first()
                        .copied()
                        .map_or(Sym::EMPTY, |v| self.symbol(v)),
                    _ => Sym::EMPTY,
                };
                let id = self.synth(anchor, kind, Sym::EMPTY, NAMED_FLAG | SYNTH);
                self.fill(anchor, Ok(id), items, bp);
                out.push(id);
            }
            PatElem::Alt(alts) => {
                if let Some(first) = alts.first() {
                    self.build_elem(anchor, first, bp, out);
                }
            }
            PatElem::Capture { slot, rekind, .. } => {
                for v in self.s.stack[bp + *slot as usize].clone() {
                    self.place(anchor, v, *rekind, out);
                }
            }
            PatElem::Hole(h, rekind) => {
                for v in self.eval_hole(h, bp) {
                    self.place(anchor, v, *rekind, out);
                }
            }
            PatElem::Extend(slot, items) => {
                for v in self.s.stack[bp + *slot as usize].clone() {
                    if let Some(loc) = v.loc().filter(|l| l.tree == anchor.tree) {
                        self.fill(anchor, Err(loc), items, bp);
                        out.push(loc.node);
                    }
                }
            }
            PatElem::Text(PatText::Lit(s)) => out.push(self.synth(anchor, *s, *s, SYNTH)),
            _ => {}
        }
    }

    fn synth(&mut self, anchor: Loc, kind: Sym, sym: Sym, flags: u32) -> u32 {
        let tree = self.local_tree_mut(anchor.tree);
        let span = tree.span(anchor.node);
        tree.add(NONE, kind, Sym::EMPTY, sym, flags, span)
    }

    fn place(&mut self, anchor: Loc, val: Val, rekind: Option<Sym>, out: &mut Vec<u32>) {
        let id = match val {
            Val::Node(loc) if loc.tree == anchor.tree => {
                let tree = self.local_tree_mut(anchor.tree);
                let detached =
                    tree.nodes[loc.node as usize].parent == NONE && loc.node != tree.root;
                if detached || tree.ancestors(loc.node).skip(1).any(|a| a == anchor.node) {
                    loc.node
                } else {
                    tree.copy(None, loc.node, NONE, 0)
                }
            }
            Val::Stop | Val::Code(_) | Val::Pat(_) => return,
            other => {
                let sym = self.symbol(other);
                let flag = self.tree(anchor.tree).nodes[anchor.node as usize].flags & NAMED_FLAG;
                self.synth(anchor, sym, sym, flag | SYNTH)
            }
        };
        if let Some(nk) = rekind {
            let sym = self.symbol(Val::Node(Loc::new(anchor.tree, id)));
            let tree = self.local_tree_mut(anchor.tree);
            tree.set_kind(id, nk);
            tree.set_sym(id, sym);
            self.mark_mutated();
        }
        out.push(id);
    }

    fn fill(&mut self, anchor: Loc, target: Result<u32, Loc>, items: &[PatItem], bp: usize) {
        for item in items {
            match &item.elem {
                PatElem::Text(pat) => {
                    let Ok(id) = target else { continue };
                    let sym = match pat {
                        PatText::Lit(s) => *s,
                        PatText::Hole(h) => {
                            let mut buf = String::new();
                            for v in live(self.eval_hole(h, bp)) {
                                buf.push_str(&self.text(v));
                            }
                            self.session.intern(&buf)
                        }
                        PatText::Native(..) => continue,
                    };
                    let tree = self.local_tree_mut(anchor.tree);
                    tree.set_sym(id, sym);
                    tree.nodes[id as usize].flags |= SYNTH;
                }
                PatElem::Tag(key, pat) => {
                    let val = match pat {
                        None => Some(TRUE),
                        Some(PatText::Lit(s)) => Some(Val::Str(*s)),
                        Some(PatText::Hole(h)) => self
                            .eval_hole(h, bp)
                            .first()
                            .copied()
                            .filter(|&v| v != Val::Stop),
                        Some(PatText::Native(..)) => None,
                    };
                    if let Some(v) = val {
                        match target {
                            Ok(id) => self.local_tree_mut(anchor.tree).set_tag(id, *key, v),
                            Err(at) => self.s.staged.push(Stage::Tag(at, *key, v)),
                        }
                    }
                }
                elem => {
                    let mut kids = Vec::new();
                    self.build_elem(anchor, elem, bp, &mut kids);
                    if item.quant == Quant::Opt
                        && !kids.is_empty()
                        && matches!(elem, PatElem::Node(_, inner) if {
                            let has_non_flat = inner.iter().any(|i| !is_flat(i));
                            let has_text_hole = inner
                                .iter()
                                .any(|i| matches!(&i.elem, PatElem::Text(PatText::Hole(_))));
                            let tree = self.tree(anchor.tree);
                            (has_non_flat && kids.iter().all(|&k| !tree.has_kids(k)))
                                || (!has_non_flat
                                    && has_text_hole
                                    && kids
                                        .iter()
                                        .all(|&k| !tree.has_kids(k) && tree.sym(k) == Sym::EMPTY))
                        })
                    {
                        continue;
                    }
                    let self_id = target.unwrap_or(NONE);
                    for kid in kids.into_iter().filter(|&k| k != self_id) {
                        if let Some(f) = item.field {
                            self.local_tree_mut(anchor.tree).set_field(kid, f);
                        }
                        match target {
                            Ok(id) => self.local_tree_mut(anchor.tree).splice(kid, id, NONE),
                            Err(at) => self.s.staged.push(Stage::Kid(at, kid)),
                        }
                    }
                }
            }
        }
    }
}
