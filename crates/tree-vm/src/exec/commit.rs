use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::store::Dirt;
use crate::exec::{Engine, Input, Route};
use crate::observe::Event;
use crate::pattern::{self, Cap, Nodes, Pat};
use crate::plan::Scan;
use crate::program::Template;
use crate::sentinel::Meter;
use crate::tree::edit::{Edit, Tag};
use crate::tree::symbols::Symbols;
use crate::tree::{Building, Frozen, Mount, NodeSpec, Tree, TreeBuilder, TreeData};

pub(crate) struct Committed {
    pub(crate) replaced: bool,
    pub(crate) dirt: Dirt,
}

const MAX_MOUNT_DEPTH: usize = 8;

/// Applies one op's edits at once; a replacing build ends the batch, as its later edits name moved nodes.
pub(crate) fn building(
    group: &mut Vec<Tree<Building>>,
    k: usize,
    scan: &Scan,
    engine: &Engine,
    budget: &Meter,
    edits: Vec<Edit>,
) -> Committed {
    let symbols = &engine.image.symbols;
    let mut dirt = Dirt::default();
    let mut caps: Vec<Vec<Nodes>> = (edits.iter())
        .filter_map(|w| match w {
            Edit::Build { template, at, .. } => {
                let (t, m) = &scan.templates[usize::from(*template)];
                Some(captures(&group[k], symbols, t, m.as_deref(), *at))
            }
            _ => None,
        })
        .collect();
    caps.reverse();
    for edit in edits {
        match edit {
            Edit::Tag(t) => {
                let at = first_of_kind(&group[k], t.at, t.on);
                group[k].set_tag(at, t.key, t.val);
                dirt.add(engine.dirts.tag);
            }
            Edit::Parse { at, frontend } => {
                mount(group, k, engine, at, frontend, budget);
                dirt.add(engine.dirts.structure);
            }
            Edit::Build { template, at, syms } => {
                let (t, _) = &scan.templates[usize::from(template)];
                let caps = caps.pop().unwrap_or_default();
                dirt.add(engine.dirts.structure);
                if build(&mut group[k], symbols, t, at, &caps, &syms) {
                    return Committed {
                        replaced: true,
                        dirt,
                    };
                }
            }
        }
    }
    Committed {
        replaced: false,
        dirt,
    }
}

/// Frozen trees take tags only.
pub(crate) fn frozen(tree: &mut Tree<Frozen>, engine: &Engine, edits: Vec<Edit>) -> Committed {
    let mut dirt = Dirt::default();
    for edit in edits {
        if let Edit::Tag(Tag { at, key, on, val }) = edit {
            let at = first_of_kind(tree, at, on);
            crate::tree::tag(tree, at, key, val);
            dirt.add(engine.dirts.tag);
        }
    }
    Committed {
        replaced: false,
        dirt,
    }
}

fn mount(
    group: &mut Vec<Tree<Building>>,
    k: usize,
    engine: &Engine,
    at: Id<NodeSpec>,
    name: u32,
    budget: &Meter,
) {
    let frontend = engine.image.symbols.syms.name(name);
    let unmounted = |reason: &str| {
        engine.on(Event::Unmounted {
            tree: &group[k].label,
            frontend,
            reason,
        })
    };
    let depth = std::iter::successors(group[k].mount, |m| group[m.host as usize].mount).count();
    let Some(route) = engine.frontend.named(frontend) else {
        return unmounted("unknown_frontend");
    };
    if depth >= MAX_MOUNT_DEPTH {
        return unmounted("too_deep");
    }
    let host = &group[k];
    let base = *host.node(at);
    let point = NodeSpec {
        kind: engine.image.pipeline.mount,
        named: true,
        sym: 0,
        ..base
    };
    let input = Input {
        label: &host.label,
        text: Some(&host.source[base.start as usize..base.end as usize]),
    };
    let built = engine.frontend.build(
        Route::Input(route),
        &[input],
        engine.vocab(),
        &engine.image.config,
        budget,
    );
    let TreeBuilder(sub) = match built {
        Ok((tree, _)) => tree,
        Err(stop) => return unmounted(&stop.label),
    };
    let mut tree = Tree::new(point);
    tree.label = host.label.clone();
    tree.source = host.source.clone();
    tree.guards = host.guards.clone();
    let root = tree.root().index();
    tree.graft(root, Some(&sub), sub.root, |tree, into, _, node| {
        tree.append(into, shifted(node, &base))
    });
    let pos = group.len() as u32;
    tree.mount = Some(Mount {
        pos,
        host: k as u32,
        frontend: name,
    });
    let slot = group[k].append(at, point);
    group[k].mounts.insert(slot, pos);
    group.push(tree);
}

fn shifted(mut node: NodeSpec, base: &NodeSpec) -> NodeSpec {
    if node.start_row == 0 {
        node.start_col += base.start_col;
    }
    if node.end_row == 0 {
        node.end_col += base.start_col;
    }
    node.start += base.start;
    node.end += base.start;
    node.start_row += base.start_row;
    node.end_row += base.start_row;
    node
}

fn captures(
    tree: &TreeData,
    symbols: &Symbols,
    t: &Template,
    m: Option<&crate::program::Match>,
    at: Id<NodeSpec>,
) -> Vec<Nodes> {
    let _ = t;
    let mut caps: Vec<Cap> = Vec::new();
    if let Some(m) = m {
        m.capture(symbols, tree.cursor(at), &mut caps, &[]);
    }
    let mut nodes: Vec<Nodes> = (caps.iter())
        .map(|cap| cap.iter().map(|l| l.node).collect())
        .collect();
    if nodes.is_empty() {
        nodes.push(SmallVec::new());
    }
    nodes[0] = SmallVec::from_elem(at, 1);
    nodes
}

fn build(
    tree: &mut Tree<Building>,
    symbols: &Symbols,
    t: &Template,
    at: Id<NodeSpec>,
    caps: &[Nodes],
    syms: &[Option<u32>],
) -> bool {
    let texts: Vec<u32> = syms[t.tags.len()..]
        .iter()
        .map(|s| s.unwrap_or(0))
        .collect();
    if !t.replace {
        pattern::build(tree, symbols, at, &t.tpl, caps, None, &mut |i, _| texts[i]);
        return false;
    }
    let mv = t.unique.is_none().then_some(at);
    let holder = tree.new_node(NodeSpec::default());
    let built = pattern::build(tree, symbols, holder, &t.tpl, caps, mv, &mut |i, _| {
        texts[i]
    });
    for &n in &built {
        tree.detach(n);
    }
    tree.remove_subtree(holder);
    if let Some(unique) = &t.unique
        && taken(tree, symbols, at, built.first().copied(), unique)
    {
        built.into_iter().for_each(|n| tree.remove_subtree(n));
        return false;
    }
    let first = built.first().copied();
    tree.replace(at, built);
    if let Some(root) = first {
        let root = first_of_kind(tree, root, t.tag_on.unwrap_or(0));
        for (&key, val) in t.tags.iter().zip(syms) {
            if let Some(val) = val {
                tree.set_tag(root, key, *val);
            }
        }
    }
    true
}

fn first_of_kind(tree: &TreeData, at: Id<NodeSpec>, kind: u16) -> Id<NodeSpec> {
    if kind == 0 {
        return at;
    }
    (tree.cursor(at).subtree())
        .find(|n| n.kind() == kind)
        .map_or(at, |n| n.index())
}

fn taken(
    tree: &TreeData,
    symbols: &Symbols,
    target: Id<NodeSpec>,
    built: Option<Id<NodeSpec>>,
    unique: &(Pat, u8, u16, usize),
) -> bool {
    let (pat, depth, kind, slots) = unique;
    let Some(built) = built else {
        return false;
    };
    let key = |at: Id<NodeSpec>| {
        let mut keyed = Vec::new();
        keyed_under(tree, at, *depth, *kind, &mut keyed);
        keyed
    };
    let wanted: Vec<_> = (key(built).into_iter())
        .map(|k| tree.cursor(k).sym_opt())
        .collect();
    let mut caps: Vec<Cap> = vec![SmallVec::new(); *slots];
    tree.parent(target).is_some_and(|parent| {
        (tree.cursor(parent).children())
            .map(|c| c.index())
            .filter(|&c| c != target)
            .any(|c| {
                key(c).into_iter().any(|k| {
                    wanted.contains(&tree.cursor(k).sym_opt())
                        && pattern::matches(
                            tree.cursor(c),
                            symbols,
                            Some(tree.cursor(k)),
                            pat,
                            &mut caps,
                            &[],
                        )
                })
            })
    })
}

fn keyed_under(
    tree: &TreeData,
    at: Id<NodeSpec>,
    depth: u8,
    kind: u16,
    out: &mut Vec<Id<NodeSpec>>,
) {
    if depth == 0 {
        if tree.cursor(at).kind() == kind {
            out.push(at);
        }
        return;
    }
    for kid in tree.cursor(at).children() {
        keyed_under(tree, kid.index(), depth - 1, kind, out);
    }
}
