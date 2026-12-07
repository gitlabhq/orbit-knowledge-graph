mod dump;

use crate::sentinel::config::Budget;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::store::{EDGES, Pos, Read};
use crate::pattern::{Pat, Text};
use crate::program::expr::Expr;
use crate::program::host::Entry;
use crate::program::{Cache, Match, Template};
use crate::tree::symbols::Symbols;

pub(crate) type At = u32;

/// One node run on one partition: the unit of work and the owner of what it writes.
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub(crate) struct Item {
    pub(crate) at: At,
    pub(crate) part: u32,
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
    pub(crate) reads: Vec<Read>,
    pub(crate) writes: Vec<Read>,
    /// The kinds one of which a partition of the resource holds for the node to do anything.
    pub(crate) needs: Option<Box<[u16]>>,
    pub(crate) limit: Option<Limit>,
    /// The indexes its rules select, by tree region: a set's, or each slot's.
    pub(crate) selects: Box<[(u32, u32)]>,
    /// The earlier nodes that write what it reads, and whether it waits only for the same
    /// partition's item of each.
    pub(crate) waits: Box<[(At, bool)]>,
    /// What it reads that no later node reads, let go when it closes.
    pub(crate) last: Box<[Read]>,
}

/// A meter a node runs under, named by the budget that set it.
#[derive(Clone, Debug)]
pub(crate) struct Limit {
    pub(crate) label: &'static str,
    pub(crate) tree: Option<Budget>,
    pub(crate) scope: Option<Budget>,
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
    pub(crate) data: Box<[(u16, u16)]>,
    pub(crate) target: Option<u16>,
}

impl Case {
    /// Whether it runs under a rule set, at a root or not.
    pub(crate) fn runs(&self, rules: usize, root: bool) -> bool {
        self.owner.is_none_or(|o| usize::from(o) == rules)
            && (self.pattern.as_deref()).is_none_or(|m| root || m.depth != 0 || !m.pat.rooted())
    }
}

type Picks = Box<[u32]>;

/// Case dispatch: per rule set, root or not, node kind and the symbol at the kind's pinned field, the
/// cases that can fire in rule order. Symbol 0 holds the cases no symbol pins; kind 0 the wildcards.
#[derive(Debug, Default)]
pub(crate) struct Cases {
    pub(crate) list: Box<[Arc<Case>]>,
    pinned: FxHashMap<u16, u16>,
    table: FxHashMap<(u8, bool, u16, u32), Picks>,
    kinds: Option<Box<[u16]>>,
}

impl Cases {
    pub(crate) fn new(cases: Vec<Case>, sets: usize) -> Self {
        let list: Box<[Arc<Case>]> = cases.into_iter().map(Arc::new).collect();
        let kinds = |c: &Case| {
            c.pattern
                .as_ref()
                .map_or(&[0][..], |m| &m.kinds[..])
                .to_vec()
        };
        let wild = |c: &Case| kinds(c).contains(&0);
        let mut all: Vec<u16> = list
            .iter()
            .flat_map(|c| kinds(c))
            .filter(|&k| k != 0)
            .collect();
        all.sort_unstable();
        all.dedup();
        let pinned: FxHashMap<u16, u16> = (all.iter())
            .filter_map(|&kind| {
                let fits = list.iter().filter(|c| !wild(c) && kinds(c).contains(&kind));
                let mut counts: BTreeMap<u16, usize> = BTreeMap::new();
                for (field, _) in fits.flat_map(|c| literals(c)) {
                    *counts.entry(field).or_default() += 1;
                }
                let field = counts
                    .into_iter()
                    .max_by_key(|&(f, n)| (n, std::cmp::Reverse(f)))?
                    .0;
                Some((kind, field))
            })
            .collect();
        let mut table = FxHashMap::default();
        for rules in 0..sets.max(1) as u8 {
            for root in [false, true] {
                let runs = |c: &Case| c.runs(usize::from(rules), root);
                let pick = |keep: &dyn Fn(&Case) -> bool| -> Picks {
                    (0..list.len() as u32)
                        .filter(|&i| runs(&list[i as usize]) && keep(&list[i as usize]))
                        .collect()
                };
                table.insert((rules, root, 0, 0), pick(&|c| wild(c)));
                for &kind in &all {
                    let fits = |c: &Case| wild(c) || kinds(c).contains(&kind);
                    let Some(&field) = pinned.get(&kind) else {
                        table.insert((rules, root, kind, 0), pick(&fits));
                        continue;
                    };
                    table.insert(
                        (rules, root, kind, 0),
                        pick(&|c| fits(c) && pin(c, kind, field).is_none()),
                    );
                    let syms: Vec<u32> = list
                        .iter()
                        .filter_map(|c| pin(c, kind, field))
                        .flatten()
                        .copied()
                        .collect();
                    for sym in syms {
                        let has = |c: &Case| {
                            fits(c) && pin(c, kind, field).is_none_or(|s| s.contains(&sym))
                        };
                        table
                            .entry((rules, root, kind, sym))
                            .or_insert_with(|| pick(&has));
                    }
                }
            }
        }
        let kinds = (!list.iter().any(|c| wild(c))).then(|| all.into_boxed_slice());
        Cases {
            list,
            pinned,
            table,
            kinds,
        }
    }

    /// The cases that can fire at a node under a rule set, in rule order; several children at the
    /// pinned field union their cases.
    pub(crate) fn at(
        &self,
        rules: usize,
        at: Option<crate::tree::Node<'_>>,
        symbols: &Symbols,
    ) -> Cow<'_, [u32]> {
        let rules = rules as u8;
        let Some(c) = at else {
            return Cow::Borrowed(self.get(rules, false, 0, 0));
        };
        let (kind, root) = (c.kind(), c.index() == c.tree().root);
        let Some(&field) = self.pinned.get(&kind) else {
            let found = self.table.get(&(rules, root, kind, 0));
            return Cow::Borrowed(found.map_or_else(|| self.get(rules, root, 0, 0), |p| &p[..]));
        };
        let mut picks: Option<Cow<'_, [u32]>> = None;
        let kids = std::iter::successors(c.first_child(), |k| k.next_sibling());
        for kid in kids.filter(|k| k.field() == field) {
            let sym = match kid.node().sym {
                0 => symbols.syms.get(kid.tree().text(kid.index(), symbols)),
                s => s,
            };
            let found = (self.table.get(&(rules, root, kind, sym)))
                .unwrap_or_else(|| &self.table[&(rules, root, kind, 0)]);
            picks = Some(match picks {
                None => Cow::Borrowed(&found[..]),
                Some(had) if had[..] == found[..] => had,
                Some(had) => Cow::Owned(union(&had, found)),
            });
        }
        picks.unwrap_or_else(|| Cow::Borrowed(self.get(rules, root, kind, 0)))
    }

    fn get(&self, rules: u8, root: bool, kind: u16, sym: u32) -> &[u32] {
        self.table
            .get(&(rules, root, kind, sym))
            .map_or(&[], |p| &p[..])
    }

    /// The kinds a node must have for any case to fire; none when a wildcard fires anywhere.
    pub(crate) fn needs(&self) -> Option<&[u16]> {
        self.kinds.as_deref()
    }
}

fn union(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out: SmallVec<[u32; 32]> = a.iter().chain(b).copied().collect();
    out.sort_unstable();
    out.dedup();
    out.into_vec()
}

fn pin(c: &Case, kind: u16, field: u16) -> Option<&[u32]> {
    let kinds = c.pattern.as_deref().map_or(&[][..], |m| &m.kinds[..]);
    (kinds.contains(&kind))
        .then(|| literals(c).find(|&(f, _)| f == field).map(|(_, syms)| syms))
        .flatten()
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
    pub(crate) whole: bool,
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
    pub(crate) data: Box<[(u16, u16)]>,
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
    /// cycle over the nodes between them. A node waits for an earlier one that writes what it
    /// reads, only for the same partition's item when both touch it at their own partition.
    pub(crate) fn rank(&mut self) {
        let touch = |rs: &[Read], ws: &[Read]| -> Vec<(Read, Read)> {
            (rs.iter())
                .flat_map(|&r| {
                    ws.iter()
                        .filter(move |w| w.res == r.res)
                        .map(move |&w| (r, w))
                })
                .collect()
        };
        let edges = |rs: &[Read], ws: &[Read]| {
            touch(rs, ws)
                .iter()
                .any(|(r, _)| (EDGES..EDGES + 64).contains(&r.res))
        };
        let mut sccs: Vec<Scc> = Vec::new();
        for (n, node) in self.nodes.iter().enumerate() {
            let back = (0..=n).find(|&m| edges(&self.nodes[m].reads, &node.writes));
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
                (0..n)
                    .filter_map(|m| {
                        let met = touch(&self.nodes[n].reads, &self.nodes[m].writes);
                        let own = met
                            .iter()
                            .all(|(r, w)| r.at == Pos::Own && w.at == Pos::Own);
                        (!met.is_empty()).then_some((m as At, own && !cyclic(n) && !cyclic(m)))
                    })
                    .collect()
            })
            .collect();
        let last: Vec<Box<[Read]>> = (0..self.nodes.len())
            .map(|n| {
                let later = || self.nodes[n + 1..].iter().flat_map(|m| m.reads.iter());
                (self.nodes[n].reads.iter().copied())
                    .filter(|r| !later().any(|o| o.res == r.res))
                    .collect()
            })
            .collect();
        for ((node, waits), last) in self.nodes.iter_mut().zip(waits).zip(last) {
            (node.waits, node.last) = (waits, last);
        }
    }
}
