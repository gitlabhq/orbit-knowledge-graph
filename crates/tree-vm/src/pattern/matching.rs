use super::{Cap, DataSet, KindFilter, Pat, Text};
use crate::tree::symbols::Symbols;
use crate::tree::value::Loc;
use crate::tree::{Node, NodeSpec};

pub fn matches(
    at: Node<'_>,
    symbols: &Symbols,
    data: &[DataSet],
    anchor: Option<Node<'_>>,
    p: &Pat,
    caps: &mut [Cap],
    bound: &[(u16, u16)],
) -> bool {
    caps.iter_mut().for_each(Cap::clear);
    let root = anchor.unwrap_or(at);
    let mut path = smallvec::SmallVec::new();
    if anchor.is_some() {
        let mut up = Some(root);
        while let Some(node) = up.filter(|n| n.loc() != at.loc()) {
            path.push(node);
            up = node.parent();
        }
    }
    let m = Matcher {
        symbols,
        data,
        root: root.into(),
        path,
        bound,
    };
    if !m.at(at, p, caps) {
        return false;
    }
    caps[0].clear();
    caps[0].push(root.into());
    true
}

pub fn anchor(p: &Pat) -> Option<(u8, u16)> {
    let (depth, kinds) = anchor_kinds(p)?;
    Some((depth, kinds.single()?))
}

pub fn anchor_kinds(p: &Pat) -> Option<(u8, &KindFilter)> {
    fn root(p: &Pat, depth: u8) -> Option<(u8, &KindFilter)> {
        match p {
            Pat::Cap {
                slot: 0,
                test,
                guard,
                ..
            } => Some((depth, own(guard.as_deref()).unwrap_or(&test.kinds))),
            Pat::Cap { guard: Some(g), .. } => root(g, depth),
            Pat::NodeSpec { kids, .. } => kids.iter().find_map(|kid| root(kid, depth + 1)),
            _ => None,
        }
    }
    fn own(p: Option<&Pat>) -> Option<&KindFilter> {
        match p? {
            Pat::NodeSpec { kind, .. } => Some(kind),
            Pat::Cap { test, guard, .. } => own(guard.as_deref()).or(Some(&test.kinds)),
            _ => None,
        }
    }
    root(p, 0).or_else(|| Some((0, own(Some(p))?)))
}

struct Matcher<'a, 't> {
    symbols: &'a Symbols,
    data: &'a [DataSet],
    root: Loc,
    path: smallvec::SmallVec<[Node<'t>; 8]>,
    bound: &'a [(u16, u16)],
}

impl<'t> Matcher<'_, 't> {
    fn at(&self, c: Node<'t>, p: &Pat, caps: &mut [Cap]) -> bool {
        let n = c.node();
        match p {
            Pat::NodeSpec {
                kind,
                param,
                field,
                text,
                tags,
                flags,
                unflags,
                kids,
                ..
            } => {
                let tree = c.tree();
                let root = c.index() == tree.root;
                let set = [
                    n.lifted,
                    n.labelled,
                    n.named,
                    n.synth,
                    root && tree.mount.is_none(),
                    root && tree.mount.is_some(),
                ];
                let flagged = (0..set.len()).all(|bit| {
                    (*flags & (1 << bit) == 0 || set[bit])
                        && (*unflags & (1 << bit) == 0 || !set[bit])
                });
                flagged
                    && kind.admits(n.kind, self.data)
                    && param.is_none_or(|slot| self.bound.contains(&(slot, n.kind)))
                    && (*field == 0 || *field == n.field)
                    && self.text(c, n, text)
                    && tagged(c, tags)
                    && self.kids(c, kids, caps)
            }
            Pat::Cap {
                slot,
                field,
                test,
                guard,
                ..
            } => {
                if (*slot == 0 && Loc::from(c) != self.root)
                    || (*field != 0 && *field != n.field)
                    || !test.admits(n, self.data)
                    || guard.as_ref().is_some_and(|g| !self.at(c, g, caps))
                {
                    return false;
                }
                let cap = &mut caps[*slot as usize];
                cap.clear();
                cap.push(c.into());
                true
            }
            Pat::Var { .. } | Pat::Not(_) | Pat::Desc(..) => false,
        }
    }

    fn text(&self, c: Node<'t>, n: &NodeSpec, text: &Text) -> bool {
        let syms = &self.symbols.syms;
        let own = || c.tree().text(c.index(), self.symbols);
        match text {
            Text::Any => true,
            Text::Syms(set) if n.sym != 0 => set.contains(&n.sym),
            Text::Syms(set) => set.contains(&syms.get(own())),
            Text::Data(d, _) if n.sym != 0 => self.data[usize::from(*d)].syms.contains(&n.sym),
            Text::Data(d, _) => self.data[usize::from(*d)].syms.contains(&syms.get(own())),
            Text::Prefix(prefix) => own().starts_with(&**prefix),
            Text::Regex(re) => re.is_match(own()),
        }
    }

    fn kids(&self, c: Node<'t>, kids: &[Pat], caps: &mut [Cap]) -> bool {
        let mut next = c.first_child();
        for (k, kid) in kids.iter().enumerate() {
            match kid {
                Pat::Var { slot, field, test } => {
                    let stop = kids[k + 1..]
                        .iter()
                        .find(|p| matches!(p, Pat::NodeSpec { .. } | Pat::Cap { .. }));
                    caps[*slot as usize].clear();
                    while let Some(child) = next {
                        if stop.is_some_and(|s| self.at(child, s, caps)) {
                            break;
                        }
                        let n = child.node();
                        if (*field == 0 || *field == n.field) && test.admits(n, self.data) {
                            caps[*slot as usize].push(child.into());
                        }
                        next = child.next_sibling();
                    }
                }
                Pat::Not(inner) => {
                    let mut child = c.first_child();
                    while let Some(kid) = child {
                        if self.at(kid, inner, caps) {
                            return false;
                        }
                        child = kid.next_sibling();
                    }
                    clear(inner, caps);
                }
                Pat::Desc(inner, stop) => {
                    let (kinds, negate): (Vec<u16>, _) =
                        (stop.named(self.data).collect(), stop.negate);
                    let mut walk =
                        c.descendants_pruned(move |d| kinds.contains(&d.kind()) != negate);
                    if !walk.any(|d| self.at(d, inner, caps)) {
                        return false;
                    }
                }
                Pat::NodeSpec { optional, .. } | Pat::Cap { optional, .. }
                    if !self.path.is_empty() && holds_root(kid) =>
                {
                    let pinned = self
                        .path
                        .iter()
                        .copied()
                        .find(|p| p.parent().is_some_and(|up| up.loc() == c.loc()))
                        .filter(|&p| self.at(p, kid, caps) && reaches(c, next, p));
                    match pinned {
                        Some(p) => next = p.next_sibling(),
                        None if *optional => clear(kid, caps),
                        None => return false,
                    }
                }
                Pat::NodeSpec { optional, .. } | Pat::Cap { optional, .. } => {
                    let from = next;
                    let mut found = false;
                    if kinds_of(kid)
                        .is_some_and(|f| !f.negate && f.named(self.data).all(|k| c.tree().lacks(k)))
                    {
                        next = None;
                    }
                    while let Some(child) = next {
                        next = child.next_sibling();
                        if self.at(child, kid, caps) {
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        if !optional {
                            return false;
                        }
                        clear(kid, caps);
                        next = from;
                    }
                }
            }
        }
        true
    }
}

fn tagged(c: Node<'_>, tags: &[(u32, bool)]) -> bool {
    if tags.is_empty() {
        return true;
    }
    tags.iter().all(|&(key, present)| c.has_tag(key) == present)
}

fn reaches(parent: Node<'_>, mut from: Option<Node<'_>>, to: Node<'_>) -> bool {
    if from.map(Node::loc) == parent.first_child().map(Node::loc) {
        return true;
    }
    while let Some(n) = from {
        if n.loc() == to.loc() {
            return true;
        }
        from = n.next_sibling();
    }
    false
}

fn kinds_of(p: &Pat) -> Option<&KindFilter> {
    match p {
        Pat::NodeSpec { kind, .. } => Some(kind),
        Pat::Cap { test, .. } => Some(&test.kinds),
        _ => None,
    }
}

fn holds_root(p: &Pat) -> bool {
    match p {
        Pat::Cap { slot: 0, .. } => true,
        Pat::Cap { guard, .. } => guard.as_deref().is_some_and(holds_root),
        Pat::NodeSpec { kids, .. } => kids.iter().any(holds_root),
        Pat::Not(inner) | Pat::Desc(inner, _) => holds_root(inner),
        Pat::Var { .. } => false,
    }
}

fn clear(p: &Pat, caps: &mut [Cap]) {
    match p {
        Pat::Cap { slot, guard, .. } => {
            caps[*slot as usize].clear();
            if let Some(g) = guard {
                clear(g, caps);
            }
        }
        Pat::Var { slot, .. } => caps[*slot as usize].clear(),
        Pat::NodeSpec { kids, .. } => kids.iter().for_each(|kid| clear(kid, caps)),
        Pat::Not(inner) | Pat::Desc(inner, _) => clear(inner, caps),
    }
}
