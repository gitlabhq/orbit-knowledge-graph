use u32;

use super::{Cap, Tpl, TplText};
use crate::intern::Lang;
use crate::tree::{Node, Tree};

pub fn build<T>(
    tree: &mut Tree,
    lang: &Lang,
    parent: u32,
    tpl: &Tpl<T>,
    caps: &[Cap],
    mv: Option<u32>,
    text: &mut dyn FnMut(usize, &T) -> u32,
) -> Vec<u32> {
    let span = caps
        .first()
        .and_then(|root| root.first())
        .map_or_else(Node::default, |&root| *tree.node(root));
    let movable = mv.map_or_else(Vec::new, |target| movable(tree, tpl, caps, target));
    let last = tree.last_child(parent);
    let mut b = Builder {
        tree,
        lang,
        caps,
        text,
        span,
        movable,
    };
    b.tpl(tpl, parent);
    let tree = &*b.tree;
    let first = match last {
        Some(last) => tree.next_sibling(last),
        None => tree.first_child(parent),
    };
    std::iter::successors(first, |&id| tree.next_sibling(id)).collect()
}

struct Builder<'a, T> {
    tree: &'a mut Tree,
    lang: &'a Lang,
    caps: &'a [Cap],
    text: &'a mut dyn FnMut(usize, &T) -> u32,
    span: Node,
    movable: Vec<u32>,
}

impl<T> Builder<'_, T> {
    fn tpl(&mut self, tpl: &Tpl<T>, parent: u32) {
        let caps = self.caps;
        match tpl {
            Tpl::Cap {
                slot,
                field,
                rekind,
            } => {
                let Some(&src) = caps[*slot as usize].first() else {
                    return;
                };
                let at = self.place(src, parent);
                if *field != 0 {
                    self.tree.node_mut(at).field = *field;
                }
                if let Some(kind) = rekind {
                    self.rekind(at, *kind);
                    self.tree.node_mut(at).field = 0;
                }
            }
            Tpl::Var {
                slot,
                test,
                rekind,
                leaf,
            } => {
                for &src in &caps[*slot as usize] {
                    let n = *self.tree.node(src);
                    if !test.admits(&n) {
                        continue;
                    }
                    if *leaf {
                        let sym = self.tree.sym_of(src, self.lang);
                        if sym != 0 {
                            self.tree.append(
                                parent,
                                Node {
                                    kind: rekind.unwrap_or(n.kind),
                                    field: 0,
                                    named: true,
                                    synth: true,
                                    sym,
                                    ..n
                                },
                            );
                        }
                        continue;
                    }
                    let at = self.place(src, parent);
                    if let Some(kind) = rekind {
                        self.rekind(at, *kind);
                    }
                }
            }
            Tpl::Spread { slot, kids } => {
                let Some(&src) = caps[*slot as usize].first() else {
                    return;
                };
                let at = self.place(src, parent);
                for kid in kids {
                    self.tpl(kid, at);
                }
            }
            Tpl::Node {
                kind,
                field,
                text,
                kids,
                optional,
                labelled,
            } => {
                let empty = |slot: &u16| caps[*slot as usize].is_empty();
                if *optional {
                    let kids_empty = kids.iter().all(|kid| match kid {
                        Tpl::Cap { slot, .. } | Tpl::Var { slot, .. } => empty(slot),
                        _ => false,
                    });
                    match text {
                        TplText::Expr { slot, .. } if empty(slot) => return,
                        TplText::None if kids_empty => return,
                        _ => {}
                    }
                }
                let sym = match text {
                    TplText::None => 0,
                    TplText::Lit(sym) => *sym,
                    TplText::Expr { slot, .. } if empty(slot) => return,
                    TplText::Expr { index, expr, .. } => (self.text)(*index, expr),
                };
                let s = self.span;
                let at = self.tree.append(
                    parent,
                    Node {
                        kind: *kind,
                        field: *field,
                        named: true,
                        synth: true,
                        sym,
                        lifted: false,
                        labelled: *labelled,
                        ..s
                    },
                );
                for kid in kids {
                    self.tpl(kid, at);
                }
            }
        }
    }

    fn rekind(&mut self, id: u32, kind: u16) {
        let sym = self.tree.sym_of(id, self.lang);
        let n = self.tree.node_mut(id);
        n.kind = kind;
        n.sym = sym;
    }

    fn place(&mut self, src: u32, parent: u32) -> u32 {
        if self.movable.binary_search(&src).is_err() {
            return copy(self.tree, src, parent);
        }
        self.tree.detach(src);
        self.tree.attach(parent, src);
        src
    }
}

/// Moving a capture that holds, or sits inside, another used capture would tear that one apart.
fn movable<T>(tree: &Tree, tpl: &Tpl<T>, caps: &[Cap], target: u32) -> Vec<u32> {
    let mut used = Vec::new();
    uses(tree, tpl, caps, &mut used);
    used.sort_unstable();
    let mut blocked = vec![false; used.len()];
    for i in 1..used.len() {
        if used[i] == used[i - 1] {
            blocked[i] = true;
            blocked[i - 1] = true;
        }
    }
    for i in 0..used.len() {
        let mut inside = false;
        let mut up = tree.parent(used[i]);
        while let Some(a) = up {
            if let Ok(j) = used.binary_search(&a) {
                blocked[i] = true;
                blocked[j] = true;
            }
            if a == target {
                inside = true;
                break;
            }
            up = tree.parent(a);
        }
        blocked[i] |= !inside;
    }
    used.into_iter()
        .zip(blocked)
        .filter_map(|(id, blocked)| (!blocked).then_some(id))
        .collect()
}

fn uses<T>(tree: &Tree, tpl: &Tpl<T>, caps: &[Cap], out: &mut Vec<u32>) {
    match tpl {
        Tpl::Cap { slot, .. } => out.extend(caps[*slot as usize].first()),
        Tpl::Var {
            slot,
            test,
            leaf: false,
            ..
        } => out.extend(
            caps[*slot as usize]
                .iter()
                .filter(|&&id| test.admits(tree.node(id))),
        ),
        Tpl::Var { .. } => {}
        Tpl::Spread { slot, kids } => {
            out.extend(caps[*slot as usize].first());
            kids.iter().for_each(|kid| uses(tree, kid, caps, out));
        }
        Tpl::Node { kids, .. } => kids.iter().for_each(|kid| uses(tree, kid, caps, out)),
    }
}

fn copy(tree: &mut Tree, src: u32, parent: u32) -> u32 {
    let root = tree.append(parent, *tree.node(src));
    copy_tags(tree, src, root);
    let mut pending = vec![(src, root)];
    while let Some((from, to)) = pending.pop() {
        let mut child = tree.first_child(from);
        while let Some(c) = child {
            child = tree.next_sibling(c);
            if c == root {
                continue;
            }
            let copy = tree.append(to, *tree.node(c));
            copy_tags(tree, c, copy);
            pending.push((c, copy));
        }
    }
    root
}

fn copy_tags(tree: &mut Tree, from: u32, to: u32) {
    if let Some(tags) = tree.tags.get(&from) {
        let tags = tags.clone();
        tree.tags.insert(to, tags);
    }
}
