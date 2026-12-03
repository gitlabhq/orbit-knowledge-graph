use crate::base::id::Id;
use crate::exec::Engine;
use crate::exec::cases::{eval, matches};
use crate::exec::memo::cached;
use crate::exec::store::{Local, Piece, SetIndex, SetStore, Tails};
use crate::plan::Scan;
use crate::program::Scratch;
use crate::program::host::Entry;
use crate::program::out::WHOLE;
use crate::sentinel::Meter;
use crate::tree::graph::Graph;
use crate::tree::symbols::{Symbols, TreeSet};
use crate::tree::value::{Loc, Val, Vals};
use crate::tree::{EdgeKind, GroupIds, Node, Tree, Trees};

/// What an op sees: the trees, the tree the scan gave it, the store, and the meter of the active region.
pub(crate) struct Step<'t> {
    pub(crate) engine: &'t Engine,
    pub(crate) trees: Trees<'t>,
    pub(crate) ti: Id<Tree>,
    pub(crate) rules: usize,
    pub(crate) scan: &'t Scan,
    pub(crate) meter: &'t Meter,
    pub(crate) graph: Option<&'t Graph>,
    pub(crate) sets: Option<&'t [SetStore]>,
    pub(crate) own: Option<Id<TreeSet>>,
    pub(crate) local: &'t mut Local,
}

impl<'t> Step<'t> {
    pub(crate) fn symbols(&self) -> &'t Symbols {
        &self.engine.image.symbols
    }

    pub(crate) fn cursor(&self, at: Loc) -> Node<'t> {
        Node::new(self.trees, at.ti, at.node).metered(self.meter)
    }

    pub(crate) fn text_of(&self, val: Val) -> Option<u32> {
        match val {
            Val::Sym(sym) => Some(sym),
            Val::Node(loc) | Val::Type(loc) => {
                Some(self.trees.get(loc.ti).sym_of(loc.node, self.symbols())).filter(|&s| s != 0)
            }
            _ => None,
        }
    }

    pub(crate) fn group_ids(&self) -> GroupIds {
        let root = Loc {
            ti: self.ti,
            node: Id::new(0),
        };
        (self.local.groups)
            .get_or_init(|| GroupIds::new(self.ti, self.cursor(root).host_root()))
            .clone()
    }

    /// A module starts on the first read of its state since it was last dirtied.
    pub(crate) fn state<S: 'static>(&mut self, slot: u8) -> &mut S {
        self.local.used |= 1 << slot;
        self.settled(slot)
    }

    /// A settled read leaves the reader's memo independent of later writes to the state.
    pub(crate) fn settled<S: 'static>(&mut self, slot: u8) -> &mut S {
        let at = usize::from(slot);
        if self.local.states[at].is_none() {
            let hooks = &self.engine.hooks[at];
            self.local.states[at] = Some((hooks.state)());
            (hooks.start)(self, slot);
        }
        (self.local.states[at].as_mut())
            .and_then(|s| s.downcast_mut())
            .expect("each slot holds its module's state")
    }

    pub(crate) fn wrote_state(&mut self, slot: u8) {
        self.local.written += 1;
        self.local.used |= 1 << slot;
        self.local.epochs[usize::from(slot)] += 1;
    }

    pub(crate) fn shadow(&self, id: Id<Entry>) -> Id<Entry> {
        self.scan.shadow(self.rules, id)
    }

    pub(crate) fn call(&mut self, id: Id<Entry>, args: &[Vals]) -> Vals {
        let id = self.shadow(id);
        cached(self, id, args.iter().cloned().collect())
    }

    pub(crate) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        let kinds = &self.engine.image.pipeline.enclosing;
        let shape = self.local.shape;
        let mut path = Vec::new();
        let mut c = self.cursor(at);
        let found = loop {
            if let Some(&(seen, known)) = self.local.scopes.get(&Loc::from(c))
                && seen == shape
            {
                break known;
            }
            path.push(Loc::from(c));
            match c.parent() {
                None => break None,
                Some(p) if kinds.contains(&p.kind()) || p.parent().is_none() => {
                    break Some(Loc::from(p));
                }
                Some(p) => c = p,
            }
        };
        for node in path {
            self.local.scopes.insert(node, (shape, found));
        }
        found
    }

    pub(crate) fn edge_targets(
        &mut self,
        kind: EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t> {
        self.local.out.reads.push((kind, from.ti, from.node));
        let (all, keyed): (&[Loc], &[(Loc, Loc)]) = match (self.graph, key) {
            (None, _) => (&[], &[]),
            (Some(g), None) => (g.targets(kind, from), &[]),
            (Some(g), Some(slot)) => (&[], g.by_attribute(usize::from(slot), kind, from)),
        };
        all.iter().copied().chain(keyed.iter().map(|&(_, to)| to))
    }

    /// The store of a tree set: the group's own while the scan writes it, else the scan-wide one.
    fn set_store(&self, set: Id<TreeSet>) -> Option<&SetStore> {
        let sets = self.sets?;
        Some(match self.own == Some(set) {
            true => {
                let count = self.engine.image.pipeline.index_count;
                self.local
                    .own
                    .get_or_init(|| SetStore::new(self.trees.range(set).len(), count))
            }
            false => &sets[set.index()],
        })
    }

    pub(crate) fn piece(&self, ti: Id<Tree>, ix: u32) -> Option<(Id<Tree>, &Piece)> {
        let top = Id::new(ti.get() - self.trees.get(ti).mount.map_or(0, |m| m.pos));
        let set = self.trees.set_of(top);
        let at = top.get() - self.trees.range(set).start;
        let piece = self
            .set_store(set)?
            .piece(at, ix, || self.build_piece(top, ix));
        Some((top, piece))
    }

    pub(crate) fn set_index(&self, set: Id<TreeSet>, ix: u32) -> Option<(u32, &SetIndex)> {
        let start = self.trees.range(set).start;
        Some((
            start,
            self.set_store(set)?
                .index(ix, || self.build_set_index(set, ix)),
        ))
    }

    pub(crate) fn tails(&self, set: Id<TreeSet>, ix: u32) -> Option<&Tails> {
        Some(self.set_store(set)?.tails(ix, || self.build_tails(set, ix)))
    }

    /// Indexing evaluates its keys in a throwaway step whose selects find nothing.
    fn build_piece(&self, top: Id<Tree>, ix: u32) -> Piece {
        let engine = self.engine;
        let mut local = Local::new(engine.hooks.len());
        let mut inner = Step {
            rules: engine.rules_of(self.trees.get(top)),
            ti: top,
            graph: None,
            sets: None,
            own: None,
            local: &mut local,
            ..*self
        };
        let rules = engine.image.plan.index_rules(ix);
        let mut w = Scratch::new(rules.iter().map(|i| i.at.slots.len()).max().unwrap_or(1));
        let mut out = Piece::default();
        for c in inner
            .cursor(Loc {
                ti: top,
                node: Id::new(0),
            })
            .subtree()
        {
            for rule in rules
                .iter()
                .filter(|i| i.at.kinds.iter().any(|&k| k == 0 || k == c.kind()))
            {
                if !matches(&mut w, &inner, &rule.at, c, &[]) {
                    continue;
                }
                let at = (c.ti().get() - top.get(), c.index());
                let owner = (inner.scope_above(Loc::from(c)))
                    .map_or(at, |l| (l.ti.get() - top.get(), l.node));
                for key in eval(&mut inner, &rule.key, &w.vals)
                    .iter()
                    .filter_map(|&k| inner.text_of(k))
                {
                    out.entry((owner, key)).or_default().push(at);
                    out.entry(((WHOLE, Id::new(WHOLE)), key))
                        .or_default()
                        .push(at);
                }
            }
        }
        out
    }

    fn build_set_index(&self, set: Id<TreeSet>, ix: u32) -> SetIndex {
        let range = self.trees.range(set);
        let mut map = SetIndex::default();
        let tops = range
            .clone()
            .map(Id::new)
            .filter(|&ti| self.trees.get(ti).mount.is_none());
        for ti in tops {
            let Some((_, piece)) = self.piece(ti, ix) else {
                continue;
            };
            let whole = piece
                .iter()
                .filter(|((anchor, _), _)| *anchor == (WHOLE, Id::new(WHOLE)));
            for (&(_, key), nodes) in whole {
                let at = |&(pos, node)| Loc {
                    ti: Id::new(ti.get() - range.start + pos),
                    node,
                };
                map.entry(key).or_default().extend(nodes.iter().map(at));
            }
        }
        map
    }

    fn build_tails(&self, set: Id<TreeSet>, ix: u32) -> Tails {
        let syms = &self.symbols().syms;
        let mut keys: Vec<u32> = (self.set_index(set, ix).into_iter())
            .flat_map(|(_, m)| m.keys().copied())
            .collect();
        keys.sort_unstable();
        let mut map = Tails::default();
        for key in keys {
            let text = syms.name(key).to_string();
            for (at, _) in text.match_indices('/') {
                let lead = syms.intern(&text[..at]);
                map.entry(syms.intern(&text[at + 1..]))
                    .or_default()
                    .push(lead);
            }
        }
        map
    }
}
