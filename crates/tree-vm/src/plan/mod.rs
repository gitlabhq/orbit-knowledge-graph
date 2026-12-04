mod dump;

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::base::id::Id;
use crate::pattern::{Pat, Text};
use crate::program::expr::Expr;
use crate::program::host::Entry;
use crate::program::{Cache, Match, Template, TreeSets};

use crate::tree::symbols::Symbols;

pub(crate) type At = u32;

/// A resource: the scheduler keys epochs, deltas and fan-out by it, and never looks inside.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Res {
    /// The trees of these sets; `shape` when a write may move nodes, not only tag them.
    Trees {
        sets: TreeSets,
        shape: bool,
    },
    Edges,
    /// The client's inputs.
    Inputs,
    Texts,
    Parsed,
    Failures,
    Rows,
}

impl Res {
    pub(crate) fn overlaps(self, other: Res) -> bool {
        match (self, other) {
            (Res::Trees { sets: a, .. }, Res::Trees { sets: b, .. }) => a.0 & b.0 != 0,
            (a, b) => a == b,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OpId {
    Read,
    Parse,
    Sets,
    Walk(u16),
}

#[derive(Debug)]
pub(crate) struct Node {
    pub(crate) name: String,
    pub(crate) op: OpId,
    pub(crate) reads: Vec<Res>,
    pub(crate) writes: Vec<Res>,
    /// The kinds one of which a partition of the resource holds for the node to do anything.
    pub(crate) needs: Option<(Res, Box<[u16]>)>,
    pub(crate) fan_out: Option<Res>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Link {
    Then,
    LoopBack { watch: Res, cap: usize },
}

#[derive(Debug)]
pub(crate) struct Edge {
    pub(crate) from: At,
    pub(crate) kind: Link,
    pub(crate) to: At,
}

/// A meter a region's nodes run under, named by the budget that set it.
#[derive(Clone, Debug)]
pub(crate) struct Limit {
    pub(crate) label: &'static str,
    pub(crate) tree: Option<u64>,
    pub(crate) scope: Option<u64>,
    pub(crate) reason: Option<String>,
}

#[derive(Debug)]
pub(crate) enum RegionKind {
    Limit(Limit),
    Loop(String),
}

#[derive(Debug)]
pub(crate) struct Region {
    pub(crate) nodes: Range<At>,
    pub(crate) kind: RegionKind,
}

#[derive(Debug)]
pub(crate) struct Case {
    pub(crate) group: u16,
    pub(crate) pattern: Option<Arc<Match>>,
    pub(crate) guard: Option<Expr>,
    pub(crate) body: Expr,
    /// The scratch slots the pattern, guard and body bind.
    pub(crate) slots: usize,
    /// Firing it replaces the node, so no later case runs there.
    pub(crate) stop: bool,
    pub(crate) templates: Box<[Arc<Template>]>,
}

/// Case dispatch: by node kind, the cases that can fire there in rule order, wildcards included.
#[derive(Debug, Default)]
pub(crate) struct Cases {
    pub(crate) by_kind: FxHashMap<u16, Box<[Arc<Case>]>>,
    pub(crate) wildcard: Box<[Arc<Case>]>,
    inner: Option<Box<Cases>>,
    keyed: FxHashMap<u16, Keyed>,
    by_owner: Option<Box<(FxHashMap<u8, Cases>, Cases)>>,
}

#[derive(Debug, Default)]
struct Keyed {
    field: u16,
    by_sym: FxHashMap<u32, Box<[Arc<Case>]>>,
    rest: Box<[Arc<Case>]>,
}

impl Cases {
    pub(crate) fn new(cases: Vec<Case>) -> Self {
        let cases: Vec<Arc<Case>> = cases.into_iter().map(Arc::new).collect();
        let owner = |c: &Arc<Case>| c.pattern.as_ref().and_then(|m| m.owner);
        let mut owners: Vec<u8> = cases.iter().filter_map(owner).collect();
        owners.sort_unstable();
        owners.dedup();
        let only = |o: Option<u8>| {
            let fits = |c: &&Arc<Case>| owner(c).is_none_or(|had| Some(had) == o);
            Self::table(cases.iter().filter(fits).cloned().collect())
        };
        let by_owner = (!owners.is_empty()).then(|| {
            let each = owners.iter().map(|&o| (o, only(Some(o)))).collect();
            Box::new((each, only(None)))
        });
        Cases {
            by_owner,
            ..Self::table(cases)
        }
    }

    fn table(cases: Vec<Arc<Case>>) -> Self {
        let kinds = |c: &Case| {
            c.pattern
                .as_ref()
                .map_or(&[0][..], |m| &m.kinds[..])
                .to_vec()
        };
        let wild = |c: &Case| kinds(c).contains(&0);
        let mut by_kind: FxHashMap<u16, Box<[Arc<Case>]>> = FxHashMap::default();
        for kind in cases.iter().flat_map(|c| kinds(c)).filter(|&k| k != 0) {
            by_kind.entry(kind).or_insert_with(|| {
                let fits = |c: &&Arc<Case>| wild(c) || kinds(c).contains(&kind);
                cases.iter().filter(fits).cloned().collect()
            });
        }
        let wildcard = cases.iter().filter(|c| wild(c)).cloned().collect();
        let rooted = |c: &Arc<Case>| {
            c.pattern
                .as_ref()
                .is_some_and(|m| m.depth == 0 && m.pat.rooted())
        };
        let inner = (cases.iter().any(rooted)).then(|| {
            Box::new(Self::table(
                cases.iter().filter(|c| !rooted(c)).cloned().collect(),
            ))
        });
        let keyed = (by_kind.iter())
            .filter_map(|(&kind, list)| Some((kind, Keyed::new(list)?)))
            .collect();
        Cases {
            by_kind,
            wildcard,
            inner,
            keyed,
            by_owner: None,
        }
    }

    pub(crate) fn at(
        &self,
        c: crate::tree::Node<'_>,
        symbols: &Symbols,
        rules: usize,
    ) -> &[Arc<Case>] {
        if let Some(by_owner) = &self.by_owner {
            let (each, rest) = &**by_owner;
            let table = u8::try_from(rules).ok().and_then(|r| each.get(&r));
            return table.unwrap_or(rest).at(c, symbols, rules);
        }
        if let (false, Some(inner)) = (c.index() == c.tree().root, &self.inner) {
            return inner.at(c, symbols, rules);
        }
        let full = self.of(Some(c.kind()), true);
        let Some(keyed) = self.keyed.get(&c.kind()) else {
            return full;
        };
        let mut sym = None;
        let kids = std::iter::successors(c.first_child(), |k| k.next_sibling());
        for kid in kids.filter(|k| k.field() == keyed.field) {
            let s = match kid.node().sym {
                0 => symbols.syms.get(kid.tree().text(kid.index(), symbols)),
                s => s,
            };
            if sym.is_some_and(|had| had != s) {
                return full;
            }
            sym = Some(s);
        }
        sym.and_then(|s| keyed.by_sym.get(&s))
            .unwrap_or(&keyed.rest)
    }

    pub(crate) fn of(&self, kind: Option<u16>, root: bool) -> &[Arc<Case>] {
        if let (false, Some(inner)) = (root, &self.inner) {
            return inner.of(kind, root);
        }
        kind.and_then(|k| self.by_kind.get(&k))
            .unwrap_or(&self.wildcard)
    }

    /// The kinds a node must have for any case to fire; none when a wildcard fires anywhere.
    pub(crate) fn needs(&self) -> Option<impl Iterator<Item = u16> + '_> {
        self.wildcard
            .is_empty()
            .then(|| self.by_kind.keys().copied())
    }
}

impl Keyed {
    fn new(list: &[Arc<Case>]) -> Option<Self> {
        let mut counts: FxHashMap<u16, usize> = FxHashMap::default();
        for (field, _) in list.iter().flat_map(|c| literals(c)) {
            *counts.entry(field).or_default() += 1;
        }
        let field = (counts.into_iter())
            .max_by_key(|&(f, n)| (n, std::cmp::Reverse(f)))?
            .0;
        fn pinned(c: &Case, field: u16) -> Option<&[u32]> {
            literals(c).find(|&(f, _)| f == field).map(|(_, syms)| syms)
        }
        let rest = list
            .iter()
            .filter(|c| pinned(c, field).is_none())
            .cloned()
            .collect();
        let mut by_sym = FxHashMap::default();
        for &sym in list.iter().filter_map(|c| pinned(c, field)).flatten() {
            by_sym.entry(sym).or_insert_with(|| {
                let fits = |c: &&Arc<Case>| pinned(c, field).is_none_or(|syms| syms.contains(&sym));
                list.iter().filter(fits).cloned().collect()
            });
        }
        Some(Keyed {
            field,
            by_sym,
            rest,
        })
    }
}

fn literals(c: &Case) -> impl Iterator<Item = (u16, &[u32])> {
    let kids = match c.pattern.as_deref() {
        Some(Match {
            depth: 0,
            pat: Pat::NodeSpec { kids, .. },
            ..
        }) => &kids[..],
        _ => &[],
    };
    kids.iter().filter_map(|kid| match kid {
        Pat::NodeSpec {
            field,
            text: Text::Syms(syms),
            optional: false,
            ..
        } if *field != 0 => Some((*field, &syms[..])),
        _ => None,
    })
}

#[derive(Debug)]
pub(crate) struct Def {
    pub(crate) name: String,
    pub(crate) cache: Cache,
    pub(crate) cases: Cases,
}

#[derive(Debug)]
pub(crate) struct Walk {
    pub(crate) post: bool,
    pub(crate) repeat: bool,
    pub(crate) cases: Cases,
}

/// The program a walk node runs over each tree: the walks of each rule set, plain and mounted, and the
/// definitions each rule set rebinds.
#[derive(Debug, Default)]
pub(crate) struct Program {
    /// The passes a repeat walk or a memo cycle may take.
    pub(crate) cap: usize,
    pub(crate) walks: Vec<Walk>,
    pub(crate) by_rules: BTreeMap<(usize, bool), Vec<usize>>,
    pub(crate) shadows: Vec<std::collections::HashMap<Id<Entry>, Id<Entry>>>,
}

impl Program {
    pub(crate) fn shadow(&self, rules: usize, id: Id<Entry>) -> Id<Entry> {
        (self.shadows.get(rules))
            .and_then(|m| m.get(&id))
            .copied()
            .unwrap_or(id)
    }

    pub(crate) fn walks(&self, rules: usize, mounted: bool) -> impl Iterator<Item = &Walk> {
        let at = self
            .by_rules
            .get(&(rules, mounted))
            .map_or(&[][..], Vec::as_slice);
        at.iter().map(|&w| &self.walks[w])
    }
}

#[derive(Debug)]
pub(crate) struct IndexRule {
    pub(crate) pattern: Match,
    pub(crate) key: Expr,
}

#[derive(Default)]
pub(crate) struct Plan {
    pub(crate) nodes: Vec<Node>,
    pub(crate) edges: Vec<Edge>,
    pub(crate) regions: Vec<Region>,
    pub(crate) programs: Vec<Program>,
    pub(crate) defs: Vec<Def>,
    pub(crate) indexes: Vec<Vec<IndexRule>>,
}

impl Plan {
    pub(crate) fn then(&self, at: At) -> Option<At> {
        (self.edges.iter())
            .find(|e| e.from == at && e.kind == Link::Then)
            .map(|e| e.to)
    }

    /// The loop that starts at `at`, outermost first: its last node and its back edge.
    pub(crate) fn loop_at(&self, at: At) -> Option<(At, Res, usize, &str)> {
        let back = (self.edges.iter())
            .filter(|e| e.to == at)
            .filter_map(|e| match e.kind {
                Link::LoopBack { watch, cap } => Some((e.from, watch, cap)),
                Link::Then => None,
            })
            .max_by_key(|&(last, ..)| last)?;
        let name = (self.regions.iter())
            .find_map(|r| match &r.kind {
                RegionKind::Loop(name) if r.nodes == (at..back.0 + 1) => Some(name.as_str()),
                _ => None,
            })
            .unwrap_or("");
        Some((back.0, back.1, back.2, name))
    }

    pub(crate) fn limit(&self, at: At) -> Option<&Limit> {
        self.regions.iter().find_map(|r| match &r.kind {
            RegionKind::Limit(limit) if r.nodes.contains(&at) => Some(limit),
            _ => None,
        })
    }

    pub(crate) fn program(&self, at: At) -> Option<&Program> {
        match self.nodes[at as usize].op {
            OpId::Walk(p) => Some(&self.programs[usize::from(p)]),
            _ => None,
        }
    }

    pub(crate) fn add(&mut self, node: Node) -> At {
        let at = self.nodes.len() as At;
        if let Some(prev) = at.checked_sub(1) {
            self.edges.push(Edge {
                from: prev,
                kind: Link::Then,
                to: at,
            });
        }
        self.nodes.push(node);
        at
    }
}
