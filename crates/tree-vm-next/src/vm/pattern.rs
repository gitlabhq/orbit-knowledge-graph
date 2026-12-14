use smallvec::SmallVec;

use crate::base::val::{Loc, TRUE, Val, Vals, kind_bit, live};
use crate::ir::{Elem, Env, Head, Item, Quant, Text, env_get, root_guard};
use crate::tree::{NAMED_FLAG, NONE, NodeSpec, SYNTH};
use crate::vm::cx::{Cx, Stage};

fn is_flat(item: &Item) -> bool {
    matches!(item.elem, Elem::Tag(..) | Elem::Text(_))
}

impl<'a> Cx<'a> {
    fn text_ok(&mut self, text_pat: &Text, val: Val, env: &mut Env) -> bool {
        match text_pat {
            Text::Lit(lit_sym) => self.session.symbols.resolve(*lit_sym) == self.text(val),
            Text::Pred(pred_id) => {
                let matcher = &self.plan.ir.matchers[*pred_id as usize];
                let text = self.text(val);
                matcher(&text)
            }
            Text::Hole(expr) => {
                let target_sym = self.symbol(val);
                self.eval(expr, env)
                    .iter()
                    .any(|&cand| self.symbol(cand) == target_sym)
            }
        }
    }

    fn head_ok(&mut self, heads: &[Head], kind: u32, env: &mut Env) -> bool {
        heads.iter().any(|head| match head {
            Head::Any => true,
            Head::Kind(expected) => kind == *expected,
            Head::Hole(expr) => self.eval(expr, env).contains(&Val::Sym(kind)),
            Head::Data(name) => self.plan.ir.scopes[self.scope]
                .data
                .get(name)
                .is_some_and(|vals| vals.contains(&Val::Sym(kind))),
            Head::Not(inner) => !self.head_ok(inner, kind, env),
        })
    }

    pub fn matches(&mut self, elem: &Elem, at: Loc, env: &mut Env) -> bool {
        match elem {
            Elem::Any => true,
            Elem::Alt(alts) => alts.iter().any(|alt| self.matches(alt, at, env)),
            Elem::Capture(name, test, _) => {
                let bound = env_get(env, *name).map(|vals| vals.contains(&Val::Node(at)));
                if bound == Some(false) {
                    return false;
                }
                if let Some((neg, inner)) = test {
                    let mark = env.len();
                    let ok = self.matches(inner, at, env);
                    if *neg {
                        env.truncate(mark);
                    }
                    if ok == *neg {
                        return false;
                    }
                }
                if bound.is_none() {
                    env.push((*name, Val::Node(at).one()));
                }
                true
            }
            Elem::Node(heads, items) => {
                let kind = self.node(at).kind();
                if !self.head_ok(heads, kind, env) {
                    return false;
                }
                let mark = env.len();
                let ok = items
                    .iter()
                    .filter(|item| is_flat(item))
                    .all(|item| self.matches(&item.elem, at, env) != item.neg)
                    && self.sequence(items, at, env);
                if !ok {
                    env.truncate(mark);
                }
                ok
            }
            Elem::Text(text_pat) => self.text_ok(text_pat, Val::Node(at), env),
            Elem::Tag(tag_key, text_pat) => match (self.node_tag(at, *tag_key), text_pat) {
                (None, _) => false,
                (Some(_), None) => true,
                (Some(val), Some(pat)) => self.text_ok(pat, val, env),
            },
            Elem::Hole(expr, _) => self.eval(expr, env).contains(&Val::Node(at)),
            Elem::Extend(..) => false,
        }
    }

    fn scan_kid(
        &mut self,
        item: &Item,
        at: Loc,
        from: u32,
        end: u32,
        env: &mut Env,
        keep: bool,
    ) -> (u32, Vals) {
        let root = self.plan.ir.root;
        let (mut kid, stop_at) = match env_get(env, root).map(SmallVec::as_slice) {
            Some([Val::Node(loc)])
                if item.quant != Quant::Star
                    && loc.tree == at.tree
                    && root_guard(&item.elem, root).is_some() =>
            {
                let tree = self.tree(at.tree);
                let Some(direct_kid) = tree
                    .ancestors(loc.node)
                    .find(|&anc| tree.nodes[anc as usize].parent == at.node)
                    .filter(|&cur| {
                        tree.kids(at.node)
                            .skip_while(|&sibling| sibling != from)
                            .any(|sibling| sibling == cur)
                    })
                else {
                    return (NONE, Vals::new());
                };
                (direct_kid, tree.nodes[direct_kid as usize].next)
            }
            _ => (from, end),
        };
        let mark = env.len();
        let mut collected = Vals::new();
        while kid != stop_at {
            let loc = Loc::new(at.tree, kid);
            let field_ok = item
                .field
                .is_none_or(|field| field == self.tree(at.tree).nodes[kid as usize].spec.field);
            let ok = field_ok && self.matches(&item.elem, loc, env);
            if !keep || !ok || item.quant == Quant::Star {
                env.truncate(mark);
            }
            if ok {
                if item.quant != Quant::Star {
                    return (kid, collected);
                }
                collected.push(Val::Node(loc));
            }
            kid = self.tree(at.tree).nodes[kid as usize].next;
        }
        (NONE, collected)
    }

    fn sequence(&mut self, items: &[Item], at: Loc, env: &mut Env) -> bool {
        let first = self.tree(at.tree).nodes[at.node as usize].first;
        let mut pos = first;
        for (idx, item) in items.iter().enumerate().filter(|(_, item)| !is_flat(item)) {
            if item.neg {
                if self.scan_kid(item, at, first, NONE, env, false).0 != NONE {
                    return false;
                }
            } else if item.quant == Quant::Star {
                let end = items[idx + 1..]
                    .iter()
                    .find(|next_item| {
                        !is_flat(next_item) && !next_item.neg && next_item.quant != Quant::Star
                    })
                    .map_or(NONE, |next_item| {
                        self.scan_kid(next_item, at, pos, NONE, env, false).0
                    });
                let got = self.scan_kid(item, at, pos, end, env, false).1;
                if let Elem::Capture(name, ..) = item.elem {
                    env.push((name, got));
                }
                pos = end;
            } else {
                match self.scan_kid(item, at, pos, NONE, env, true).0 {
                    NONE if item.quant == Quant::Opt => {
                        if let Elem::Capture(name, ..) = item.elem {
                            env.push((name, Vals::new()));
                        }
                    }
                    NONE => return false,
                    matched_kid => pos = self.tree(at.tree).nodes[matched_kid as usize].next,
                }
            }
        }
        true
    }

    pub fn build(&mut self, anchor: Loc, elem: &Elem, env: &mut Env, out: &mut Vec<u32>) {
        match elem {
            Elem::Node(heads, items) => {
                let kind = match heads.first() {
                    Some(Head::Kind(kind)) => *kind,
                    Some(Head::Hole(expr)) => self
                        .eval(expr, env)
                        .first()
                        .copied()
                        .map_or(0, |val| self.symbol(val)),
                    _ => 0,
                };
                let id = self.synth(anchor, kind, 0, NAMED_FLAG | SYNTH);
                self.fill(anchor, Ok(id), items, env);
                out.push(id);
            }
            Elem::Alt(alts) => {
                if let Some(first) = alts.first() {
                    self.build(anchor, first, env, out);
                }
            }
            Elem::Capture(name, _, rekind) => {
                for val in env_get(env, *name).cloned().unwrap_or_default() {
                    self.place(anchor, val, *rekind, out);
                }
            }
            Elem::Hole(expr, rekind) => {
                for val in self.eval(expr, env) {
                    self.place(anchor, val, *rekind, out);
                }
            }
            Elem::Extend(name, items) => {
                for val in env_get(env, *name).cloned().unwrap_or_default() {
                    if let Some(loc) = val.loc().filter(|loc| loc.tree == anchor.tree) {
                        self.fill(anchor, Err(loc), items, env);
                        out.push(loc.node);
                    }
                }
            }
            Elem::Text(Text::Lit(sym)) => out.push(self.synth(anchor, *sym, *sym, SYNTH)),
            _ => {}
        }
    }

    fn synth(&mut self, anchor: Loc, kind: u32, sym: u32, flags: u32) -> u32 {
        let tree = self.local_tree_mut(anchor.tree);
        let base = tree.nodes[anchor.node as usize].spec;
        tree.add(
            NONE,
            NodeSpec {
                kind,
                sym,
                flags,
                field: 0,
                ..base
            },
        )
    }

    fn place(&mut self, anchor: Loc, val: Val, rekind: Option<u32>, out: &mut Vec<u32>) {
        let id = match val {
            Val::Node(loc) if loc.tree == anchor.tree => {
                let tree = self.local_tree_mut(anchor.tree);
                let is_detached =
                    tree.nodes[loc.node as usize].parent == NONE && loc.node != tree.root;
                if is_detached
                    || tree
                        .ancestors(loc.node)
                        .skip(1)
                        .any(|anc| anc == anchor.node)
                {
                    loc.node
                } else {
                    tree.copy(None, loc.node, NONE, 0)
                }
            }
            Val::Stop => return,
            other => {
                let sym = self.symbol(other);
                let named_flag = self.tree(anchor.tree).nodes[anchor.node as usize]
                    .spec
                    .flags
                    & NAMED_FLAG;
                self.synth(anchor, sym, sym, named_flag | SYNTH)
            }
        };
        if let Some(new_kind) = rekind {
            let sym = self.symbol(Val::Node(Loc::new(anchor.tree, id)));
            let tree = self.local_tree_mut(anchor.tree);
            tree.invalidate_cache();
            tree.kind_mask |= kind_bit(new_kind);
            tree.nodes[id as usize].spec.kind = new_kind;
            tree.nodes[id as usize].spec.sym = sym;
            self.mark_mutated();
        }
        out.push(id);
    }

    fn fill(&mut self, anchor: Loc, target: Result<u32, Loc>, items: &[Item], env: &mut Env) {
        for item in items {
            match &item.elem {
                Elem::Text(text_pat) => {
                    let Ok(node_id) = target else { continue };
                    let sym = match text_pat {
                        Text::Lit(sym) => *sym,
                        Text::Hole(expr) => {
                            let mut combined = String::new();
                            for val in live(self.eval(expr, env)) {
                                combined.push_str(&self.text(val));
                            }
                            self.session.symbols.intern(&combined)
                        }
                        Text::Pred(_) => continue,
                    };
                    let spec = &mut self.local_tree_mut(anchor.tree).nodes[node_id as usize].spec;
                    spec.sym = sym;
                    spec.flags |= SYNTH;
                }
                Elem::Tag(tag_key, text_pat) => {
                    let tag_val = match text_pat {
                        None => Some(TRUE),
                        Some(Text::Lit(sym)) => Some(Val::Sym(*sym)),
                        Some(Text::Hole(expr)) => self
                            .eval(expr, env)
                            .first()
                            .copied()
                            .filter(|&val| val != Val::Stop),
                        Some(Text::Pred(_)) => None,
                    };
                    if let Some(val) = tag_val {
                        match target {
                            Ok(node_id) => {
                                self.local_tree_mut(anchor.tree)
                                    .set_tag(node_id, *tag_key, val);
                            }
                            Err(at) => self.s.staged.push(Stage::Tag(at, *tag_key, val)),
                        }
                    }
                }
                elem => {
                    let mut kids = Vec::new();
                    self.build(anchor, elem, env, &mut kids);
                    let empty_opt = item.quant == Quant::Opt
                        && matches!(elem, Elem::Node(_, inner) if inner.iter().any(|inner_item| !is_flat(inner_item)))
                        && !kids.is_empty()
                        && kids
                            .iter()
                            .all(|&kid| self.tree(anchor.tree).nodes[kid as usize].first == NONE);
                    if empty_opt {
                        continue;
                    }
                    let self_id = target.unwrap_or(NONE);
                    for kid in kids.into_iter().filter(|&kid| kid != self_id) {
                        if let Some(field) = item.field {
                            self.local_tree_mut(anchor.tree).nodes[kid as usize]
                                .spec
                                .field = field;
                        }
                        match target {
                            Ok(node_id) => {
                                self.local_tree_mut(anchor.tree).splice(kid, node_id, NONE);
                            }
                            Err(at) => self.s.staged.push(Stage::Kid(at, kid)),
                        }
                    }
                }
            }
        }
    }
}
