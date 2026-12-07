use std::sync::Arc;

use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::{Content, Engine, Input};
use crate::observe::Event;
use crate::pattern::{self, Cap, Nodes};
use crate::plan::Case;
use crate::program::Template;
use crate::sentinel::Meter;
use crate::tree::edit::Edit;
use crate::tree::view::SLOT_SHIFT;
use crate::tree::{Mount, NodeSpec, Tree};

const MAX_MOUNT_DEPTH: usize = 8;

/// Applies one node's edits, tags, builds and mounts, to tree `k` of a group. Returns whether they
/// changed structure, and whether a build replaced nodes.
pub(crate) fn apply(
    group: &mut Vec<Tree>,
    k: usize,
    engine: &Engine,
    rules: usize,
    meter: &Meter,
    edits: Vec<(Arc<Case>, Edit)>,
) -> (bool, bool) {
    let symbols = &engine.image.symbols;
    // Captures are taken before any BUILD runs, as a replacing BUILD moves the nodes later ones name.
    let mut caps: Vec<Vec<Nodes>> = Vec::new();
    for (case, edit) in edits.iter().rev() {
        if let Edit::Build { at, .. } = edit {
            let mut found: Vec<Cap> = Vec::new();
            if let Some(m) = &case.pattern {
                m.capture(
                    symbols,
                    &engine.image.runtime.sets[rules],
                    group[k].cursor(*at),
                    &mut found,
                    &[],
                );
            }
            let mut nodes: Vec<Nodes> = found
                .iter()
                .map(|c| c.iter().map(|l| l.node).collect())
                .collect();
            match nodes.first_mut() {
                Some(root) => *root = SmallVec::from_elem(*at, 1),
                None => nodes.push(SmallVec::from_elem(*at, 1)),
            }
            caps.push(nodes);
        }
    }
    let mut shape = false;
    for (case, edit) in edits {
        match edit {
            Edit::Tag(t) => {
                let at = kind_under(&group[k], t.at, t.on);
                group[k].set_tag(at, t.key, t.val);
            }
            Edit::Parse { at, frontend } => {
                mount(group, k, engine, at, frontend, meter);
                shape = true;
            }
            Edit::Build {
                template,
                at,
                syms,
                nodes,
            } => {
                shape = true;
                let t = &case.templates[usize::from(template)];
                let (base, texts) = t.lists;
                let mut caps = caps.pop().unwrap_or_default();
                caps.resize(base, Nodes::new());
                let lists = nodes.into_iter().skip(t.tags.len() + texts);
                caps.extend(lists.map(Nodes::from_vec));
                if instantiate(&mut group[k], engine, t, at, &caps, &syms) {
                    return (shape, true);
                }
            }
        }
    }
    (shape, false)
}

/// The node a tag lands on: `at` itself, or the first node of kind `on` under it.
fn kind_under(tree: &Tree, at: Id<NodeSpec>, on: u16) -> Id<NodeSpec> {
    match on {
        0 => at,
        on => tree
            .cursor(at)
            .subtree()
            .find(|n| n.kind() == on)
            .map_or(at, |n| n.index()),
    }
}

/// MOUNT: the node's text becomes a child input with the grammar the rule names, built and grafted after the group.
fn mount(
    group: &mut Vec<Tree>,
    k: usize,
    engine: &Engine,
    at: Id<NodeSpec>,
    grammar: u32,
    meter: &Meter,
) {
    let key = engine.image.symbols.syms.name(grammar);
    let depth = std::iter::successors(group[k].mount, |m| group[m.host as usize].mount).count();
    let host = &group[k];
    let point = *host.node(at);
    let name = format!("{}#{}-{}", host.name, point.start, point.end);
    let input = Input {
        name: &name,
        grammar: Some(key),
        print: Default::default(),
        bytes: u64::from(point.end - point.start),
        content: Content::Text(&host.source[point.start as usize..point.end as usize]),
    };
    let built = match (depth < MAX_MOUNT_DEPTH, group.len() < 1 << SLOT_SHIFT) {
        (true, true) => engine
            .build(key, input, meter)
            .map_err(|stop| stop.label.to_string())
            .and_then(
                |built| match engine.routing.embeds(&host.grammar, &built.0.grammar) {
                    true => Ok(built),
                    false => Err("not_embedded".to_string()),
                },
            ),
        (false, _) => Err("too_deep".to_string()),
        (_, false) => Err("too_many".to_string()),
    };
    let sub = match built {
        Ok((sub, _)) => sub,
        Err(reason) => {
            return engine.on(Event::Unmounted {
                tree: &host.name,
                frontend: key,
                reason: &reason,
            });
        }
    };
    let seat = NodeSpec {
        kind: engine.image.runtime.mount,
        named: true,
        sym: 0,
        ..point
    };
    let mut child = Tree::new(seat);
    child.name = host.name.clone();
    child.grammar = sub.grammar.clone();
    child.source = host.source.clone();
    child.guards = host.guards.clone();
    let root = child.root().index();
    child.graft(root, Some(&sub), sub.root, |tree, into, _, node| {
        tree.append(into, offset(node, &point))
    });
    let pos = group.len() as u32;
    child.mount = Some(Mount {
        pos,
        host: k as u32,
        frontend: grammar,
    });
    let slot = group[k].append(at, seat);
    group[k].mounts.insert(slot, pos);
    group.push(child);
}

/// Moves a child's positions from its own text into the host's.
fn offset(mut node: NodeSpec, at: &NodeSpec) -> NodeSpec {
    if node.start_row == 0 {
        node.start_col += at.start_col;
    }
    if node.end_row == 0 {
        node.end_col += at.start_col;
    }
    (node.start, node.end) = (node.start + at.start, node.end + at.start);
    (node.start_row, node.end_row) = (node.start_row + at.start_row, node.end_row + at.start_row);
    node
}

/// BUILD: grows the template under `at`, or replaces `at` with it; a unique template yields to a sibling that already holds it.
fn instantiate(
    tree: &mut Tree,
    engine: &Engine,
    t: &Template,
    at: Id<NodeSpec>,
    caps: &[Nodes],
    syms: &[Option<u32>],
) -> bool {
    let symbols = &engine.image.symbols;
    let texts: Vec<u32> = syms[t.tags.len()..]
        .iter()
        .map(|s| s.unwrap_or(0))
        .collect();
    if !t.replace {
        pattern::build(tree, symbols, at, &t.tpl, caps, None, &mut |i, _| texts[i]);
        return false;
    }
    let holder = tree.new_node(NodeSpec::default());
    let moved = t.unique.is_none().then_some(at);
    let built = pattern::build(tree, symbols, holder, &t.tpl, caps, moved, &mut |i, _| {
        texts[i]
    });
    built.iter().for_each(|&n| tree.detach(n));
    tree.remove_subtree(holder);
    if built
        .first()
        .is_some_and(|&first| held_by_sibling(tree, engine, t, at, first))
    {
        built.into_iter().for_each(|n| tree.remove_subtree(n));
        return false;
    }
    let first = built.first().copied();
    tree.replace(at, built);
    if let Some(first) = first {
        let root = kind_under(tree, first, t.tag_on.unwrap_or(0));
        for (&key, val) in t.tags.iter().zip(syms) {
            if let Some(val) = val {
                tree.set_tag(root, key, *val);
            }
        }
    }
    true
}

/// A sibling holds the built node if, at the unique key's depth and kind, it has a node with the same text that the pattern matches.
fn held_by_sibling(
    tree: &Tree,
    engine: &Engine,
    t: &Template,
    at: Id<NodeSpec>,
    built: Id<NodeSpec>,
) -> bool {
    let Some((pat, depth, kind, slots)) = &t.unique else {
        return false;
    };
    let keys = |from: Id<NodeSpec>| {
        let mut level = vec![tree.cursor(from)];
        for _ in 0..*depth {
            level = level.into_iter().flat_map(|n| n.children()).collect();
        }
        level
            .into_iter()
            .filter(|n| n.kind() == *kind)
            .collect::<Vec<_>>()
    };
    let wanted: Vec<_> = keys(built).iter().map(|n| n.sym_opt()).collect();
    let Some(parent) = tree.parent(at) else {
        return false;
    };
    let mut caps: Vec<Cap> = vec![SmallVec::new(); *slots];
    let symbols = &engine.image.symbols;
    let mut siblings = tree.cursor(parent).children().filter(|c| c.index() != at);
    siblings.any(|c| {
        keys(c.index()).into_iter().any(|key| {
            wanted.contains(&key.sym_opt())
                && pattern::matches(c, symbols, &[], Some(key), pat, &mut caps, &[])
        })
    })
}
