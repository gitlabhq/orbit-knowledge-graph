use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Loc, TRUE, Val, Vals};
use crate::program::{Hole, PatElem, PatHead, PatItem, PatText, Quant};
use crate::tree::{NAMED_FLAG, NONE, SYNTH};
use crate::vm::view::{Args, Stage, View, Writes};

pub(crate) type EvalFn<'a> = &'a mut dyn FnMut(&mut Writes, u32, &[Vals]) -> Vals;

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
    pub fn has(self, slot: u16) -> bool {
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
            slots[self.bp + diff.trailing_zeros() as usize].clear();
            diff &= diff - 1;
        }
        self.bound = saved;
    }
}

#[inline]
fn is_flat(item: &PatItem) -> bool {
    matches!(item.elem, PatElem::Tag(..) | PatElem::Text(_))
}

fn static_node_items(elem: &PatElem) -> Option<&[PatItem]> {
    match elem {
        PatElem::Node(hs, items)
            if !hs
                .iter()
                .any(|h| matches!(h, PatHead::Hole(_) | PatHead::Not(_))) =>
        {
            Some(items)
        }
        _ => None,
    }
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

fn eval_hole(
    writes: &mut Writes,
    stack: &[Vals],
    bp: usize,
    hole: &Hole,
    eval: EvalFn<'_>,
) -> Vals {
    let args: SmallVec<[Vals; 4]> = hole
        .slots
        .iter()
        .map(|&s| stack[bp + s as usize].clone())
        .collect();
    eval(writes, hole.func, &args)
}

#[inline]
fn head_static(heads: &[PatHead], kind: Sym, stack: &[Vals], bp: usize) -> Option<bool> {
    if let [PatHead::Kind(k)] = heads {
        return Some(kind == *k);
    }
    for head in heads {
        match head {
            PatHead::Any => return Some(true),
            PatHead::Kind(k) if kind == *k => return Some(true),
            PatHead::Slot(s) if stack[bp + *s as usize].contains(&Val::Str(kind)) => {
                return Some(true);
            }
            PatHead::Not(inner) if !head_static(inner, kind, stack, bp)? => return Some(true),
            PatHead::Hole(_) => return None,
            _ => {}
        }
    }
    Some(false)
}

fn head_ok(
    writes: &mut Writes,
    stack: &[Vals],
    heads: &[PatHead],
    kind: Sym,
    bp: usize,
    eval: EvalFn<'_>,
) -> bool {
    head_static(heads, kind, stack, bp).unwrap_or_else(|| {
        heads.iter().any(|head| match head {
            PatHead::Any => true,
            PatHead::Kind(k) => kind == *k,
            PatHead::Slot(s) => stack[bp + *s as usize].contains(&Val::Str(kind)),
            PatHead::Hole(hole) => {
                eval_hole(writes, stack, bp, hole, eval).contains(&Val::Str(kind))
            }
            PatHead::Not(inner) => !head_ok(writes, stack, inner, kind, bp, eval),
        })
    })
}

fn text_ok(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &[Vals],
    pat: &PatText,
    val: Val,
    bp: usize,
    eval: EvalFn<'_>,
) -> bool {
    match pat {
        PatText::Lit(lit) => view.val_text_eq(writes, val, *lit),
        PatText::Native(id, a, b) => {
            let pos = [val.one(), Val::Str(*a).one(), Val::Str(*b).one()];
            !(view.plan.natives[*id as usize])(view, writes, &Args(&pos)).is_empty()
        }
        PatText::Slot(slot) => {
            let target = view.symbol(writes, val);
            stack[bp + *slot as usize]
                .iter()
                .any(|&c| view.symbol(writes, c) == target)
        }
        PatText::Hole(hole) => {
            let target = view.symbol(writes, val);
            eval_hole(writes, stack, bp, hole, eval)
                .iter()
                .any(|&c| view.symbol(writes, c) == target)
        }
    }
}

fn match_elem(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &mut [Vals],
    elem: &PatElem,
    at: Loc,
    state: &mut PatState,
    eval: EvalFn<'_>,
) -> bool {
    match elem {
        PatElem::Any => true,
        PatElem::Alt(alts) => alts
            .iter()
            .any(|alt| match_elem(view, writes, stack, alt, at, state, eval)),
        PatElem::Capture { slot, test, .. } => {
            let bound = state.has(*slot);
            if bound && !stack[state.bp + *slot as usize].contains(&Val::Node(at)) {
                return false;
            }
            if let Some((neg, inner)) = test {
                let saved = state.bound;
                let ok = match_elem(view, writes, stack, inner, at, state, eval);
                if *neg || !ok {
                    state.rollback(stack, saved);
                }
                if ok == *neg {
                    return false;
                }
            }
            if !bound {
                state.set(stack, *slot, Val::Node(at).one());
            }
            true
        }
        PatElem::Node(heads, items) => {
            let kind = view.node_kind(writes, at);
            head_ok(writes, stack, heads, kind, state.bp, eval)
                && match_node_items(view, writes, stack, items, at, state, eval)
        }
        PatElem::Text(pat) => text_ok(view, writes, stack, pat, Val::Node(at), state.bp, eval),
        PatElem::Tag(key, pat) => match (view.node_tag(writes, at, *key), pat) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(val), Some(pat)) => text_ok(view, writes, stack, pat, val, state.bp, eval),
        },
        PatElem::Slot(slot, _) => stack[state.bp + *slot as usize].contains(&Val::Node(at)),
        PatElem::Hole(hole, _) => {
            eval_hole(writes, stack, state.bp, hole, eval).contains(&Val::Node(at))
        }
        PatElem::Extend(..) => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_kid(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &mut [Vals],
    item: &PatItem,
    at: Loc,
    from: u32,
    end: u32,
    state: &mut PatState,
    keep: bool,
    eval: EvalFn<'_>,
) -> (u32, Vals) {
    let (mut kid, stop_at) = if item.quant != Quant::Star
        && item.has_root
        && state.root != u16::MAX
        && state.has(state.root)
        && let [Val::Node(loc)] = stack[state.bp + state.root as usize].as_slice()
        && loc.tree == at.tree
    {
        let tree = view.tree(writes, at.tree);
        let Some(direct) = tree
            .ancestors(loc.node)
            .find(|&anc| tree.nodes[anc as usize].parent == at.node)
            .filter(|&child| {
                from != NONE
                    && (from == tree.first_kid(at.node)
                        || if !tree.has_links() {
                            child >= from
                        } else {
                            tree.kids(at.node)
                                .skip_while(|&s| s != from)
                                .any(|s| s == child)
                        })
            })
        else {
            return (NONE, Vals::new());
        };
        (direct, tree.next_sibling(direct))
    } else {
        (from, end)
    };
    let saved = state.bound;
    let mut collected = Vals::new();
    let heads = item_heads(&item.elem);
    while kid != NONE && kid != stop_at {
        let tree = view.tree(writes, at.tree);
        let mut skipped = 0u64;
        while kid != NONE
            && kid != stop_at
            && !(item.field.is_none_or(|f| f == tree.field(kid))
                && heads.is_none_or(|hs| {
                    head_static(hs, tree.kind(kid), stack, state.bp) != Some(false)
                }))
        {
            skipped += 1;
            kid = tree.next_sibling(kid);
        }
        let done = kid == NONE || kid == stop_at;
        let next = if done { NONE } else { tree.next_sibling(kid) };
        if !writes.tick(skipped + u64::from(!done)) || done {
            break;
        }
        let loc = Loc::new(at.tree, kid);
        let ok = if let Some(items) = static_node_items(&item.elem) {
            match_node_items(view, writes, stack, items, loc, state, eval)
        } else if let PatElem::Capture {
            slot,
            test: Some((false, inner)),
            ..
        } = &item.elem
            && !state.has(*slot)
            && let Some(items) = static_node_items(inner)
        {
            let matched = match_node_items(view, writes, stack, items, loc, state, eval);
            if matched {
                state.set(stack, *slot, Val::Node(loc).one());
            }
            matched
        } else {
            match_elem(view, writes, stack, &item.elem, loc, state, eval)
        };
        if !keep || !ok || item.quant == Quant::Star {
            state.rollback(stack, saved);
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
fn match_node_items(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &mut [Vals],
    items: &[PatItem],
    at: Loc,
    state: &mut PatState,
    eval: EvalFn<'_>,
) -> bool {
    if items.is_empty() {
        return true;
    }
    let saved = state.bound;
    let (mut ok, mut has_seq) = (true, false);
    for item in items {
        if is_flat(item) {
            if match_elem(view, writes, stack, &item.elem, at, state, eval) == item.neg {
                ok = false;
                break;
            }
        } else {
            has_seq = true;
        }
    }
    ok = ok && (!has_seq || sequence(view, writes, stack, items, at, state, eval));
    if !ok {
        state.rollback(stack, saved);
    }
    ok
}

fn sequence(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &mut [Vals],
    items: &[PatItem],
    at: Loc,
    state: &mut PatState,
    eval: EvalFn<'_>,
) -> bool {
    let first = view.tree(writes, at.tree).first_kid(at.node);
    if first == NONE {
        for item in items.iter().filter(|i| !is_flat(i) && !i.neg) {
            if item.quant == Quant::One {
                return false;
            }
            if let PatElem::Capture { slot, .. } = item.elem {
                state.set(stack, slot, Vals::new());
            }
        }
        return true;
    }
    let mut pos = first;
    for (idx, item) in items.iter().enumerate().filter(|(_, i)| !is_flat(i)) {
        if !writes.tick(1) {
            return false;
        }
        if item.neg {
            if scan_kid(
                view, writes, stack, item, at, first, NONE, state, false, eval,
            )
            .0 != NONE
            {
                return false;
            }
        } else if item.quant == Quant::Star {
            let end = items[idx + 1..]
                .iter()
                .find(|n| !is_flat(n) && !n.neg && n.quant != Quant::Star)
                .map_or(NONE, |n| {
                    scan_kid(view, writes, stack, n, at, pos, NONE, state, false, eval).0
                });
            let got = scan_kid(view, writes, stack, item, at, pos, end, state, false, eval).1;
            if let PatElem::Capture { slot, .. } = item.elem {
                state.set(stack, slot, got);
            }
            pos = end;
        } else {
            match scan_kid(view, writes, stack, item, at, pos, NONE, state, true, eval).0 {
                NONE if item.quant == Quant::Opt => {
                    if let PatElem::Capture { slot, .. } = item.elem {
                        state.set(stack, slot, Vals::new());
                    }
                }
                NONE => return false,
                matched => pos = view.tree(writes, at.tree).next_sibling(matched),
            }
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn match_pat(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &mut Vec<Vals>,
    pat_id: u32,
    bp: usize,
    caps: usize,
    at: Loc,
    bind_root: Option<Loc>,
    use_up: bool,
    eval: EvalFn<'_>,
) -> Option<PatState> {
    let pat = &view.plan.program.pats[pat_id as usize];
    let anc = if use_up {
        view.up(writes, at, pat.up_depth as usize)?
    } else {
        at
    };
    let end = bp + pat.locals as usize;
    if stack.len() < end {
        stack.resize_with(end, Vals::new);
    } else {
        stack[bp + caps..end].iter_mut().for_each(Vals::clear);
    }
    let mut state = PatState::new(bp, pat.root_slot, caps);
    if let Some(root) = bind_root
        && pat.root_slot != u16::MAX
    {
        state.set(stack, pat.root_slot, Val::Node(root).one());
    }
    match_elem(view, writes, stack, &pat.elem, anc, &mut state, eval).then_some(state)
}

pub(crate) fn build_pat(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &[Vals],
    pat_id: u32,
    bp: usize,
) -> Vals {
    let anchor = writes.anchor;
    let mut built = Vec::new();
    build_elem(
        view,
        writes,
        stack,
        anchor,
        &view.plan.program.pats[pat_id as usize].elem,
        bp,
        &mut built,
    );
    built
        .into_iter()
        .map(|id| Val::Node(Loc::new(anchor.tree, id)))
        .collect()
}

fn synth(
    view: &View<'_>,
    writes: &mut Writes,
    anchor: Loc,
    kind: Sym,
    sym: Sym,
    flags: u32,
) -> u32 {
    let tree = writes.local_tree_mut(view.session, anchor.tree);
    let span = tree.span(anchor.node);
    tree.add(NONE, kind, Sym::EMPTY, sym, flags, span)
}

fn place(
    view: &View<'_>,
    writes: &mut Writes,
    anchor: Loc,
    val: Val,
    rekind: Option<Sym>,
    out: &mut Vec<u32>,
) {
    let id = match val {
        Val::Node(loc) | Val::Marked(loc) if loc.tree == anchor.tree => {
            let tree = writes.local_tree_mut(view.session, anchor.tree);
            let detached = tree.nodes[loc.node as usize].parent == NONE && loc.node != tree.root;
            if detached || tree.ancestors(loc.node).skip(1).any(|a| a == anchor.node) {
                loc.node
            } else {
                tree.copy(None, loc.node, NONE, 0)
            }
        }
        other => {
            let sym = view.symbol(writes, other);
            let flag =
                view.tree(writes, anchor.tree).nodes[anchor.node as usize].flags & NAMED_FLAG;
            synth(view, writes, anchor, sym, sym, flag | SYNTH)
        }
    };
    if let Some(new_kind) = rekind {
        let sym = view.symbol(writes, Val::Node(Loc::new(anchor.tree, id)));
        let tree = writes.local_tree_mut(view.session, anchor.tree);
        tree.set_kind(id, new_kind);
        tree.set_sym(id, sym);
        writes.mutated = true;
    }
    out.push(id);
}

fn build_elem(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &[Vals],
    anchor: Loc,
    elem: &PatElem,
    bp: usize,
    out: &mut Vec<u32>,
) {
    match elem {
        PatElem::Node(heads, items) => {
            let kind = match heads.first() {
                Some(PatHead::Kind(kind)) => *kind,
                Some(PatHead::Slot(slot)) => stack[bp + *slot as usize]
                    .first()
                    .copied()
                    .map_or(Sym::EMPTY, |v| view.symbol(writes, v)),
                _ => Sym::EMPTY,
            };
            let id = synth(view, writes, anchor, kind, Sym::EMPTY, NAMED_FLAG | SYNTH);
            fill(view, writes, stack, anchor, Ok(id), items, bp);
            out.push(id);
        }
        PatElem::Alt(alts) => {
            if let Some(first) = alts.first() {
                build_elem(view, writes, stack, anchor, first, bp, out);
            }
        }
        PatElem::Capture { slot, rekind, .. } | PatElem::Slot(slot, rekind) => {
            for &val in &stack[bp + *slot as usize] {
                place(view, writes, anchor, val, *rekind, out);
            }
        }
        PatElem::Extend(slot, items) => {
            for &val in &stack[bp + *slot as usize] {
                if let Some(loc) = val.loc().filter(|l| l.tree == anchor.tree) {
                    fill(view, writes, stack, anchor, Err(loc), items, bp);
                    out.push(loc.node);
                }
            }
        }
        PatElem::Text(PatText::Lit(sym)) => {
            out.push(synth(view, writes, anchor, *sym, *sym, SYNTH))
        }
        _ => {}
    }
}

fn fill(
    view: &View<'_>,
    writes: &mut Writes,
    stack: &[Vals],
    anchor: Loc,
    target: Result<u32, Loc>,
    items: &[PatItem],
    bp: usize,
) {
    for item in items {
        match &item.elem {
            PatElem::Text(pat) => {
                let Ok(id) = target else { continue };
                let sym = match pat {
                    PatText::Lit(sym) => *sym,
                    PatText::Slot(slot) => {
                        let mut buf = String::new();
                        for &val in &stack[bp + *slot as usize] {
                            buf.push_str(&view.text(writes, val));
                        }
                        view.session.intern(&buf)
                    }
                    _ => continue,
                };
                let tree = writes.local_tree_mut(view.session, anchor.tree);
                tree.set_sym(id, sym);
                tree.nodes[id as usize].flags |= SYNTH;
            }
            PatElem::Tag(key, pat) => {
                let val = match pat {
                    None => Some(TRUE),
                    Some(PatText::Lit(sym)) => Some(Val::Str(*sym)),
                    Some(PatText::Slot(slot)) => stack[bp + *slot as usize].first().copied(),
                    _ => None,
                };
                if let Some(val) = val {
                    match target {
                        Ok(id) => writes
                            .local_tree_mut(view.session, anchor.tree)
                            .set_tag(id, *key, val),
                        Err(at) => writes.staged.push(Stage::Tag(at, *key, val)),
                    }
                }
            }
            elem => {
                let mut kids = Vec::new();
                build_elem(view, writes, stack, anchor, elem, bp, &mut kids);
                if item.quant == Quant::Opt
                    && !kids.is_empty()
                    && matches!(elem, PatElem::Node(_, inner) if {
                        let has_non_flat = inner.iter().any(|i| !is_flat(i));
                        let has_text_hole = inner.iter().any(|i| matches!(&i.elem, PatElem::Text(PatText::Slot(_) | PatText::Hole(_))));
                        let tree = view.tree(writes, anchor.tree);
                        (has_non_flat && kids.iter().all(|&k| !tree.has_kids(k)))
                            || (!has_non_flat && has_text_hole && kids.iter().all(|&k| !tree.has_kids(k) && tree.sym(k) == Sym::EMPTY))
                    })
                {
                    continue;
                }
                let self_id = target.unwrap_or(NONE);
                for kid in kids.into_iter().filter(|&k| k != self_id) {
                    if let Some(field) = item.field {
                        writes
                            .local_tree_mut(view.session, anchor.tree)
                            .set_field(kid, field);
                    }
                    match target {
                        Ok(id) => writes
                            .local_tree_mut(view.session, anchor.tree)
                            .splice(kid, id, NONE),
                        Err(at) => writes.staged.push(Stage::Kid(at, kid)),
                    }
                }
            }
        }
    }
}
