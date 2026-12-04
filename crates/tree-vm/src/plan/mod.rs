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

/// A resource: the scheduler keys deltas and fan-out by it, and never looks inside.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Res {
    /// The trees of these sets; `shape` when a write may move nodes, not only tag them.
    Trees {
        sets: TreeSets,
        shape: bool,
    },
    /// The edges of these kinds, one bit per kind.
    Edges(u64),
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
            (Res::Edges(a), Res::Edges(b)) => a & b != 0,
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
    pub(crate) needs: Option<Box<[u16]>>,
    pub(crate) fan_out: Option<Res>,
    pub(crate) limit: Option<Limit>,
    /// The indexes its rules select, by tree region: a set's, or each slot's.
    pub(crate) selects: Box<[(u32, u32)]>,
    /// The earlier nodes that write what it reads, and whether it waits only for the same
    /// partition's item of each.
    pub(crate) waits: Box<[(At, bool)]>,
    /// What it reads that no later node reads, let go when it closes.
    pub(crate) last: Box<[Res]>,
}

/// A meter a node runs under, named by the budget that set it.
#[derive(Clone, Debug)]
pub(crate) struct Limit {
    pub(crate) label: &'static str,
    pub(crate) tree: Option<u64>,
    pub(crate) scope: Option<u64>,
    pub(crate) reason: Option<String>,
}

/// A strongly connected run of nodes: a later node writes edges an earlier one reads.
#[derive(Debug)]
pub(crate) struct Scc {
    pub(crate) nodes: Range<At>,
    pub(crate) cyclic: bool,
}

#[derive(Debug)]
pub(crate) struct Case {
    pub(crate) group: u16,
    /// The rule set the case belongs to; none when every set runs it.
    pub(crate) owner: Option<u8>,
    pub(crate) pattern: Option<Arc<Match>>,
    pub(crate) guard: Option<Expr>,
    pub(crate) body: Expr,
    /// The scratch slots the pattern, guard and body bind.
    pub(crate) slots: usize,
    /// Firing it replaces the node, so no later case runs there.
    pub(crate) stop: bool,
    pub(crate) templates: Box<[Arc<Template>]>,
}

impl Case {
    /// Whether it runs under a rule set, at a root or not.
    pub(crate) fn runs(&self, rules: usize, root: bool) -> bool {
        self.owner.is_none_or(|o| usize::from(o) == rules)
            && (self.pattern.as_deref()).is_none_or(|m| root || m.depth != 0 || !m.pat.rooted())
    }
}

type Picks = Box<[u32]>;

/// Case dispatch: per rule set and root or not, one table of the cases that run there.
#[derive(Debug, Default)]
pub(crate) struct Cases {
    pub(crate) list: Box<[Arc<Case>]>,
    tables: Box<[Table]>,
    kinds: Option<Box<[u16]>>,
}

/// Per node kind the cases that can fire there in rule order, wildcards included; a kind whose cases
/// pin a field to literal symbols narrows them by the symbol there.
#[derive(Debug, Default)]
struct Table {
    by_kind: FxHashMap<u16, Picks>,
    wildcard: Picks,
    keyed: FxHashMap<u16, (u16, FxHashMap<u32, Picks>, Picks)>,
}

impl Cases {
    pub(crate) fn new(cases: Vec<Case>, sets: usize) -> Self {
        let list: Box<[Arc<Case>]> = cases.into_iter().map(Arc::new).collect();
        let kinds =
            |i: u32| (list[i as usize].pattern.as_ref()).map_or(vec![0], |m| m.kinds.to_vec());
        let tables = (0..sets.max(1) * 2)
            .map(|t| {
                let all: Vec<u32> = (0..list.len() as u32)
                    .filter(|&i| list[i as usize].runs(t / 2, t % 2 == 1))
                    .collect();
                Table::new(&list, &all, &kinds)
            })
            .collect();
        let all: Vec<u32> = (0..list.len() as u32).collect();
        let whole = Table::new(&list, &all, &kinds);
        let kinds = (whole.wildcard.is_empty()).then(|| whole.by_kind.keys().copied().collect());
        Cases {
            list,
            tables,
            kinds,
        }
    }

    /// The cases that can fire at a node under a rule set, in rule order: by its kind, and by the
    /// symbol at the kind's pinned field when every child there has the same one.
    pub(crate) fn at(
        &self,
        rules: usize,
        at: Option<crate::tree::Node<'_>>,
        symbols: &Symbols,
    ) -> &[u32] {
        let root = at.is_some_and(|c| c.index() == c.tree().root);
        let table = &self.tables[rules * 2 + usize::from(root)];
        let Some(c) = at else {
            return &table.wildcard;
        };
        let full = table.by_kind.get(&c.kind()).unwrap_or(&table.wildcard);
        let Some((field, by_sym, rest)) = table.keyed.get(&c.kind()) else {
            return full;
        };
        let mut sym = None;
        let kids = std::iter::successors(c.first_child(), |k| k.next_sibling());
        for kid in kids.filter(|k| k.field() == *field) {
            let s = match kid.node().sym {
                0 => symbols.syms.get(kid.tree().text(kid.index(), symbols)),
                s => s,
            };
            if sym.is_some_and(|had| had != s) {
                return full;
            }
            sym = Some(s);
        }
        sym.and_then(|s| by_sym.get(&s)).unwrap_or(rest)
    }

    /// The kinds a node must have for any case to fire; none when a wildcard fires anywhere.
    pub(crate) fn needs(&self) -> Option<&[u16]> {
        self.kinds.as_deref()
    }
}

impl Table {
    fn new(list: &[Arc<Case>], all: &[u32], kinds: &dyn Fn(u32) -> Vec<u16>) -> Self {
        let wild = |i: &u32| kinds(*i).contains(&0);
        let mut by_kind: FxHashMap<u16, Picks> = FxHashMap::default();
        for kind in all.iter().flat_map(|&i| kinds(i)).filter(|&k| k != 0) {
            by_kind.entry(kind).or_insert_with(|| {
                let fits = |i: &u32| wild(i) || kinds(*i).contains(&kind);
                all.iter().copied().filter(fits).collect()
            });
        }
        let pin = |i: u32, field: u16| {
            literals(&list[i as usize])
                .find(|&(f, _)| f == field)
                .map(|(_, syms)| syms)
        };
        let mut keyed = FxHashMap::default();
        for (&kind, picks) in &by_kind {
            let mut counts: BTreeMap<u16, usize> = BTreeMap::new();
            for (field, _) in picks.iter().flat_map(|&i| literals(&list[i as usize])) {
                *counts.entry(field).or_default() += 1;
            }
            let Some((field, _)) = counts
                .into_iter()
                .max_by_key(|&(f, n)| (n, std::cmp::Reverse(f)))
            else {
                continue;
            };
            let rest = picks
                .iter()
                .copied()
                .filter(|&i| pin(i, field).is_none())
                .collect();
            let mut by_sym = FxHashMap::default();
            for &sym in picks.iter().filter_map(|&i| pin(i, field)).flatten() {
                by_sym.entry(sym).or_insert_with(|| {
                    let fits = |i: &u32| pin(*i, field).is_none_or(|syms| syms.contains(&sym));
                    picks.iter().copied().filter(fits).collect()
                });
            }
            keyed.insert(kind, (field, by_sym, rest));
        }
        let wildcard = all.iter().copied().filter(wild).collect();
        Table {
            by_kind,
            wildcard,
            keyed,
        }
    }
}

/// The fields a case's top pattern pins to literal symbols.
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
            text: Text::Syms(syms) | Text::Data(_, syms),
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
    pub(crate) sccs: Vec<Scc>,
    /// The passes an SCC may take before it stops with a cut.
    pub(crate) passes: usize,
    pub(crate) programs: Vec<Program>,
    pub(crate) defs: Vec<Def>,
    pub(crate) indexes: Vec<Vec<IndexRule>>,
}

impl Plan {
    pub(crate) fn limit(&self, at: At) -> Option<&Limit> {
        self.nodes[at as usize].limit.as_ref()
    }

    pub(crate) fn program(&self, at: At) -> Option<&Program> {
        match self.nodes[at as usize].op {
            OpId::Walk(p) => Some(&self.programs[usize::from(p)]),
            _ => None,
        }
    }

    /// Ranks the nodes into SCCs: a node that writes edges a node at or before it reads closes a
    /// cycle over the nodes between them.
    pub(crate) fn rank(&mut self) {
        let edges = |rs: &[Res]| {
            rs.iter()
                .fold(0, |m, r| m | if let Res::Edges(k) = r { *k } else { 0 })
        };
        let mut sccs: Vec<Scc> = Vec::new();
        for (n, node) in self.nodes.iter().enumerate() {
            let wrote = edges(&node.writes);
            let back = (0..=n).find(|&m| edges(&self.nodes[m].reads) & wrote != 0);
            let mut scc = Scc {
                nodes: n as At..n as At + 1,
                cyclic: back.is_some(),
            };
            while let Some(m) = back
                && let Some(last) = sccs.last()
                && last.nodes.end as usize > m
            {
                scc.nodes.start = last.nodes.start;
                sccs.pop();
            }
            sccs.push(scc);
        }
        self.sccs = sccs;
        let cyclic = |n: usize| {
            self.sccs
                .iter()
                .any(|s| s.cyclic && s.nodes.contains(&(n as At)))
        };
        let waits: Vec<Box<[(At, bool)]>> = (0..self.nodes.len())
            .map(|n| {
                let node = &self.nodes[n];
                (0..n)
                    .filter(|&m| {
                        self.nodes[m]
                            .writes
                            .iter()
                            .any(|&w| node.reads.iter().any(|&r| r.overlaps(w)))
                    })
                    .map(|m| (m as At, !cyclic(n) && !cyclic(m) && self.parted(m, n)))
                    .collect()
            })
            .collect();
        let last: Vec<Box<[Res]>> = (0..self.nodes.len())
            .map(|n| {
                let later = || self.nodes[n + 1..].iter().flat_map(|m| m.reads.iter());
                (self.nodes[n].reads.iter().copied())
                    .filter(|&r| !later().any(|&o| o.overlaps(r)))
                    .collect()
            })
            .collect();
        for ((node, waits), last) in self.nodes.iter_mut().zip(waits).zip(last) {
            (node.waits, node.last) = (waits, last);
        }
    }

    /// Whether a later node reads only trees of the partitions an earlier one writes, both walking
    /// and writing the same slots, so each of its items waits only for its own partition's.
    fn parted(&self, m: usize, n: usize) -> bool {
        let (earlier, node) = (&self.nodes[m], &self.nodes[n]);
        let Some(Res::Trees { sets: own, .. }) = node.fan_out else {
            return false;
        };
        earlier.fan_out == node.fan_out
            && earlier.owns()
            && node.owns()
            && node.selects.is_empty()
            && (node.reads.iter())
                .all(|r| matches!(r, Res::Trees { sets, .. } if sets.0 & !own.0 == 0))
    }
}

impl Node {
    /// Whether it writes the slots it fans out over.
    pub(crate) fn owns(&self) -> bool {
        (self.fan_out).is_some_and(|f| self.writes.iter().any(|w| w.overlaps(f)))
    }

    pub(crate) fn reshapes(&self) -> bool {
        (self.writes.iter()).any(|w| matches!(w, Res::Trees { shape: true, .. }))
    }

    /// The tree sets it reads that are not its own to write.
    pub(crate) fn foreign(&self) -> TreeSets {
        let own = if self.owns() { sets(&self.writes).0 } else { 0 };
        TreeSets(sets(&self.reads).0 & !own)
    }
}

pub(crate) fn sets(res: &[Res]) -> TreeSets {
    TreeSets(res.iter().fold(0, |m, r| match r {
        Res::Trees { sets, .. } => m | sets.0,
        _ => m,
    }))
}
