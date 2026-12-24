use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val, Vals, kind_bit};
use crate::program::{IndexSpec, Pat};
use crate::session::DepKey;
use crate::tree::Tree;
use crate::vm::pat::{EvalFn, match_pat};
use crate::vm::view::{View, Writes};

#[inline]
fn vocab_ok(tree: &Tree, pat: &Pat) -> bool {
    pat.required_kinds.iter().all(|k| tree.vocab.contains(k))
        && pat
            .expected_kinds
            .as_deref()
            .is_none_or(|kinds| kinds.iter().any(|k| tree.vocab.contains(k)))
}

fn scan_subtree_candidates(
    view: &View<'_>,
    writes: &mut Writes,
    spec: &IndexSpec,
    root_loc: Loc,
    caps: &[Vals],
    eval: EvalFn<'_>,
) -> Vec<Loc> {
    let pat = &view.plan.program.pats[spec.pat as usize];
    let expected = pat.expected_kinds.as_deref();
    let mask = expected.map_or(0, |kinds| {
        kinds.iter().fold(0u32, |acc, &k| acc | kind_bit(k))
    });
    writes.read_key(DepKey::Tree(root_loc.tree));
    let mut out = Vec::new();
    {
        let tree = view.tree(writes, root_loc.tree);
        if !vocab_ok(tree, pat) || !tree.might_match_id(root_loc.node, mask) {
            return out;
        }
        if spec.stop.is_none() && !tree.has_links() && !tree.nodes.is_empty() {
            let (mut cur, end, mut steps) =
                (root_loc.node, tree.nodes[root_loc.node as usize].end, 0u64);
            while cur < end {
                steps += 1;
                if !tree.might_match_id(cur, mask) {
                    cur = tree.nodes[cur as usize].end;
                    continue;
                }
                let loc = Loc::new(root_loc.tree, cur);
                let kind = tree.kind(cur);
                cur = if loc != root_loc && spec.stop_kinds.contains(&kind) {
                    tree.nodes[cur as usize].end
                } else {
                    cur + 1
                };
                if expected.is_none_or(|kinds| kinds.contains(&kind)) {
                    out.push(loc);
                }
            }
            writes.tick(steps);
            return out;
        }
    }
    let mut scratch = Vec::new();
    let mut stack = vec![root_loc];
    while let Some(loc) = stack.pop() {
        if !writes.tick(1) {
            break;
        }
        let kind = view.tree(writes, loc.tree).kind(loc.node);
        let halted = loc != root_loc
            && (spec.stop_kinds.contains(&kind)
                || spec.stop.is_some_and(|stop_pat| {
                    let stop_caps = view.plan.program.pats[stop_pat as usize].caps as usize;
                    scratch.clear();
                    scratch.extend_from_slice(&caps[..stop_caps]);
                    match_pat(
                        view,
                        writes,
                        &mut scratch,
                        stop_pat,
                        0,
                        stop_caps,
                        loc,
                        None,
                        false,
                        eval,
                    )
                    .is_some()
                }));
        if !halted {
            let mark = stack.len();
            let tree = view.tree(writes, loc.tree);
            stack.extend(
                tree.kids(loc.node)
                    .filter(|&kid| tree.might_match_id(kid, mask))
                    .map(|kid| Loc::new(loc.tree, kid)),
            );
            stack[mark..].reverse();
        }
        if expected.is_none_or(|kinds| kinds.contains(&kind)) {
            out.push(loc);
        }
    }
    out
}

pub(crate) fn index_subtree(
    view: &View<'_>,
    writes: &mut Writes,
    spec: &IndexSpec,
    root_loc: Loc,
    caps: &[Vals],
    eval: EvalFn<'_>,
) -> FxHashMap<Sym, Vec<Loc>> {
    let candidates = scan_subtree_candidates(view, writes, spec, root_loc, caps, eval);
    if candidates.is_empty() {
        return FxHashMap::default();
    }
    let pat = &view.plan.program.pats[spec.pat as usize];
    let locals = pat.locals as usize;
    let cap_len = pat.caps as usize;
    let mut stack = Vec::new();
    let mut buckets: FxHashMap<Sym, Vec<Loc>> = FxHashMap::default();
    for loc in candidates {
        if view.session.aborted() || writes.is_cut() {
            break;
        }
        stack.clear();
        stack.extend_from_slice(&caps[..cap_len]);
        let Some(state) = match_pat(
            view,
            writes,
            &mut stack,
            spec.pat,
            0,
            cap_len,
            loc,
            (pat.up_depth > 0).then_some(loc),
            true,
            eval,
        ) else {
            continue;
        };
        if !spec.keyed {
            buckets.entry(Sym::EMPTY).or_default().push(loc);
            continue;
        }
        if pat.root_slot != u16::MAX && !state.has(pat.root_slot) {
            stack[pat.root_slot as usize] = Val::Node(loc).one();
        }
        let key_vals = match spec.by {
            Some(by_func) => {
                let cap_args: SmallVec<[Vals; 4]> = stack[..locals].into();
                eval(writes, by_func, &cap_args)
            }
            None => (cap_len..locals)
                .rev()
                .find(|&slot| slot != pat.root_slot as usize && !stack[slot].is_empty())
                .map_or_else(|| Val::Node(loc).one(), |slot| stack[slot].clone()),
        };
        for key_val in key_vals {
            let bucket = buckets.entry(view.symbol(writes, key_val)).or_default();
            if bucket.last() != Some(&loc) {
                bucket.push(loc);
            }
        }
    }
    buckets
}
