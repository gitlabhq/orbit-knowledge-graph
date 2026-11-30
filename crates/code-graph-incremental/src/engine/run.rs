//! One phase run over one tree: navigation, the budget, edges written, module state, and the memo.

use std::any::Any;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use super::observe::{Event, Site};
use super::*;
use crate::sentinel::{Killed, Meter, Sentinel};
use crate::tree::Edge;

/// The anchor under which a piece files every match of a tree.
pub const WHOLE: u32 = u32::MAX;

/// What a run needs to build index pieces on demand, and the run's
/// family-wide directory of each index, merged from the files' pieces.
pub struct Indexed<'t> {
    pub(super) phase: &'t Phase,
    pub(super) trees: Trees<'t>,
    pub(super) engine: &'t Engine,
    pub(super) budget: &'t Sentinel,
    pub(super) family: Box<[std::sync::OnceLock<FxHashMap<u32, Vec<Loc>>>]>,
}

impl<'t> Indexed<'t> {
    pub(super) fn new(
        phase: &'t Phase,
        trees: Trees<'t>,
        engine: &'t Engine,
        budget: &'t Sentinel,
    ) -> Self {
        Self {
            phase,
            trees,
            engine,
            budget,
            family: (0..phase.index_count * engine.lang.tree_sets().len())
                .map(|_| std::sync::OnceLock::new())
                .collect(),
        }
    }

    /// The piece of index `id` of the file tree `fi` is in, and where the
    /// file's own tree is.
    pub(super) fn piece(&self, fi: u32, id: u32) -> (u32, &'t crate::tree::Piece) {
        let (trees, engine, phase, budget) = (self.trees, self.engine, self.phase, self.budget);
        let fi = fi - trees.get(fi).mount.map_or(0, |m| m.pos);
        let piece = trees
            .get(fi)
            .indexes
            .piece(phase.index_count, id as usize, || {
                let meter = Meter::new(budget, budget);
                let input = Input {
                    trees,
                    fi,
                    rules: engine.rules_of(trees, fi),
                    graph: None,
                    indexed: None,
                    meter: &meter,
                };
                let mut run = Run::new(input, phase, engine);
                run.on(Event::BuildStart);
                let root = run.cursor(Loc { fi, node: 0 });
                let piece = walk::piece(phase, &mut run, root, id);
                run.on(Event::PieceEnd {
                    index: phase.index_label(id),
                    piece: &piece,
                });
                piece
            });
        (fi, piece)
    }

    pub(super) fn family(&self, set: usize, id: u32) -> &FxHashMap<u32, Vec<Loc>> {
        self.family[set * self.phase.index_count + id as usize].get_or_init(|| {
            self.engine.on(Event::BuildStart);
            let mut map: FxHashMap<u32, Vec<Loc>> = FxHashMap::default();
            for fi in self.trees.range(set) {
                if self.trees.get(fi).mount.is_some() {
                    continue;
                }
                for (&(anchor, key), nodes) in self.piece(fi, id).1 {
                    if anchor == (WHOLE, WHOLE) {
                        map.entry(key)
                            .or_default()
                            .extend(nodes.iter().map(|&(pos, node)| Loc { fi: fi + pos, node }));
                    }
                }
            }
            self.engine.on(Event::FamilyEnd {
                index: self.phase.index_label(id),
                keys: map.len(),
            });
            map
        })
    }
}

/// Module state slots; a dependency set is a `u64` mask over them.
pub(super) const SLOTS: usize = 64;

pub(crate) type Key = (FnId, SmallVec<[Val; 4]>);

/// A bound on reruns of one cycle; sets only grow, so a cycle over finite
/// trees converges well before it.
pub(super) const MAX_FIXPOINT_ROUNDS: u32 = 64;

pub(crate) enum Memo {
    Busy(Vals),
    /// A result; `within` holds, for a result that read unfinished calls, the
    /// fixpoint round it belongs to and those calls.
    Done {
        vals: Vals,
        deps: u64,
        stamp: u64,
        within: Option<(u64, Vec<Key>)>,
    },
}

impl Memo {
    /// Whether a lookup may serve the entry and a sweep keeps it: no state it
    /// read was written since, and a provisional result is of the current round.
    pub(super) fn fresh(&self, epochs: &[u64], round: u64) -> bool {
        match self {
            Memo::Busy(_) => true,
            Memo::Done {
                deps,
                stamp: at,
                within,
                ..
            } => stamp(epochs, *deps) == *at && within.as_ref().is_none_or(|(r, _)| *r == round),
        }
    }
}

/// Results by call. An entry that read state stays until a sweep finds that
/// state written; sweeps run when the table doubles, so stale entries cost
/// amortized constant time.
#[derive(Default)]
pub(crate) struct Table {
    pub(super) entries: FxHashMap<Key, Memo>,
    pub(super) swept: usize,
}

impl Table {
    pub(super) fn remove(&mut self, key: &Key) {
        self.entries.remove(key);
        self.swept = self.swept.min(self.entries.len());
    }
}

/// What a run reads besides its phase and engine.
pub(super) struct Input<'t> {
    pub(super) trees: Trees<'t>,
    /// The tree the run walks.
    pub(super) fi: u32,
    /// The rule set the run's tree runs.
    pub(super) rules: usize,
    pub(super) graph: Option<&'t Graph>,
    pub(super) indexed: Option<&'t Indexed<'t>>,
    pub(super) meter: &'t Meter<'t>,
}

/// A row a rule wrote at `at`: the values of its shape's columns, then the
/// values only its id reads.
pub struct Row {
    pub shape: u16,
    pub at: Loc,
    pub values: Box<[Option<Val>]>,
}

/// What rules emit: edges and rows land when the phase ends, tree writes
/// once the node being fired is done.
#[derive(Default)]
pub struct Out {
    pub edges: Vec<Edge>,
    pub rows: Vec<Row>,
    pub(super) writes: Vec<Write>,
}

impl Out {
    pub fn extend(&mut self, from: Out) {
        self.edges.extend(from.edges);
        self.rows.extend(from.rows);
    }
}

/// One phase run over one tree: navigation, the budget, the edges written,
/// one state slot per module, and the memo.
pub struct Run<'t> {
    pub(super) input: Input<'t>,
    pub(super) phase: &'t Phase,
    pub(super) engine: &'t Engine,
    /// The graph ends the run looked edges up by.
    pub(super) graph_reads: std::cell::RefCell<Vec<super::graph::End>>,
    pub(super) out: Out,
    pub(super) states: Box<[Box<dyn Any>]>,
    pub(super) epochs: Box<[u64]>,
    pub(super) written: u64,
    /// The state slots the innermost unfinished call has read; its result's dependencies.
    pub(super) used: u64,
    pub(super) memo: Table,
    /// The unfinished calls that results of the current cycle read.
    pub(super) cycle_reads: FxHashSet<Key>,
    pub(super) reinvoking: FxHashSet<Key>,
    /// Bumped each time a cycle head reruns, retiring results of the last round.
    pub(super) round: u64,
    /// Case scratch spaces kept for reuse.
    pub(super) scratch: Vec<program::Scratch>,
    /// Each node's nearest ancestor that is a scope or the root, filled on use.
    pub(super) scopes: FxHashMap<Loc, Option<Loc>>,
    /// The run's file's nodes in order across its mounted trees, built on
    /// first use; none when the file mounts no tree.
    pub(super) file_order: std::cell::OnceCell<FileIds>,
}

/// A file's nodes numbered in tree order across the trees mounted in it; a
/// file that mounts none keeps its own node indexes.
#[derive(Clone)]
pub struct FileIds {
    fi: u32,
    order: Option<std::rc::Rc<Order>>,
}

/// A file's nodes in tree order, and each node's place in it.
struct Order {
    locs: Vec<Loc>,
    ids: FxHashMap<Loc, u32>,
}

impl FileIds {
    pub fn id(&self, c: crate::tree::Cursor<'_>) -> u32 {
        match &self.order {
            Some(order) => order.ids[&Loc::from(c)],
            None => c.index(),
        }
    }

    pub fn loc(&self, id: u32) -> Loc {
        match &self.order {
            Some(order) => order.locs[id as usize],
            None => Loc {
                fi: self.fi,
                node: id,
            },
        }
    }
}

impl<'t> Run<'t> {
    pub(super) fn new(input: Input<'t>, phase: &'t Phase, engine: &'t Engine) -> Self {
        let registry = &engine.pipeline.registry;
        engine.on(Event::RunStart);
        Self {
            input,
            phase,
            engine,
            graph_reads: Default::default(),
            out: Out::default(),
            states: registry.modules.iter().map(|m| (m.state)()).collect(),
            epochs: vec![0; registry.modules.len()].into(),
            written: 0,
            used: 0,
            memo: Table::default(),
            cycle_reads: FxHashSet::default(),
            reinvoking: FxHashSet::default(),
            round: 0,
            scratch: Vec::new(),
            scopes: FxHashMap::default(),
            file_order: std::cell::OnceCell::new(),
        }
    }

    /// The numbering of the run's file's nodes, built on first use.
    pub(super) fn file_ids(&self) -> FileIds {
        self.file_order
            .get_or_init(|| {
                let fi = self.input.fi;
                let root = self.cursor(Loc { fi, node: 0 }).file_root();
                let order = (!root.tree().mounts.is_empty()).then(|| {
                    let locs: Vec<Loc> = root.subtree().map(Loc::from).collect();
                    let ids = locs
                        .iter()
                        .enumerate()
                        .map(|(i, &l)| (l, i as u32))
                        .collect();
                    std::rc::Rc::new(Order { locs, ids })
                });
                FileIds { fi, order }
            })
            .clone()
    }

    pub(super) fn on(&self, e: Event<'_>) {
        self.engine.on(e);
    }

    pub(super) fn site(&self) -> Site<'t> {
        Site {
            engine: self.engine,
            phase: self.phase,
        }
    }

    pub(super) fn registry(&self) -> &'t Registry {
        &self.engine.pipeline.registry
    }

    /// The function a call of `id` runs in this phase and the tree's language.
    pub(super) fn shadow(&self, id: FnId) -> FnId {
        self.phase.shadows[self.input.rules]
            .get(&id)
            .copied()
            .unwrap_or(id)
    }

    pub(super) fn lang(&self) -> &'t crate::intern::Lang {
        &self.engine.lang
    }

    /// A node's text as a symbol: its own symbol, or its source text.
    /// A value's text: a symbol as is, or a node's own text.
    pub(crate) fn text_of(&self, val: Val) -> Option<u32> {
        match val {
            Val::Sym(sym) => Some(sym),
            Val::Node(loc) | Val::Type(loc) => Some(self.sym_at(loc)).filter(|&s| s != 0),
            _ => None,
        }
    }

    pub(crate) fn sym_at(&self, loc: Loc) -> u32 {
        self.input.trees.get(loc.fi).sym_of(loc.node, self.lang())
    }

    /// Checks the budget now; whether the run goes on.
    pub(super) fn step(&self) -> bool {
        self.input.meter.check()
    }

    /// Counts a call or case try; whether the run goes on.
    pub(super) fn tick(&self) -> bool {
        self.input.meter.tick()
    }

    pub(super) fn killed(&self) -> bool {
        self.input.meter.killed()
    }

    pub(super) fn cursor(&self, at: Loc) -> Cursor<'t> {
        Cursor::new(self.input.trees, at.fi, at.node).metered(self.input.meter)
    }

    pub(super) fn stamp(&self, deps: u64) -> u64 {
        stamp(&self.epochs, deps)
    }

    pub(super) fn key(&self, id: FnId, f: &Entry, args: &[Vals]) -> Key {
        let mut key = SmallVec::new();
        for (at, arg) in args.iter().enumerate() {
            if matches!(f.arg(at), Arg::Set | Arg::Rest) {
                key.push(Val::Sym(arg.len() as u32));
            }
            key.extend_from_slice(arg);
        }
        (id, key)
    }

    pub(super) fn sweep(&mut self) {
        let table = &mut self.memo;
        if table.entries.len() < 1024 || table.entries.len() < 2 * table.swept {
            return;
        }
        let (epochs, round, engine) = (&self.epochs, self.round, self.engine);
        table.entries.retain(|key, memo| {
            let keep = memo.fresh(epochs, round);
            if !keep {
                engine.on(Event::Swept(key.0));
            }
            keep
        });
        table.swept = table.entries.len();
    }

    /// A module function's result, cached; it stays valid until a state the
    /// function can read is written.
    pub(super) fn call(&mut self, id: FnId, args: &[Vals]) -> Vals {
        vm::call(self, id, args)
    }

    /// Starts the phase's modules on the run's tree.
    pub(super) fn start_modules(&mut self) {
        let (phase, registry) = (self.phase, self.registry());
        for &slot in &phase.modules {
            (registry.module(slot).start)(self, slot, 0);
        }
    }

    /// Finishes the phase's modules; what the run emitted, edges without
    /// repeats, unless it was stopped.
    pub(super) fn end(&mut self) -> Result<Out, Killed> {
        if let Some(killed) = self.input.meter.take() {
            return Err(killed);
        }
        let (phase, registry) = (self.phase, self.registry());
        for &slot in phase.modules.iter().rev() {
            (registry.module(slot).finish)(self, slot);
        }
        if let Some(killed) = self.input.meter.take() {
            return Err(killed);
        }
        let mut seen = FxHashSet::default();
        self.out.edges.retain(|e| seen.insert(*e));
        Ok(std::mem::take(&mut self.out))
    }

    /// The targets of `from`'s edges of `kind`, or of those lacking attribute
    /// `key`, in the graph so far; records the read.
    pub(super) fn edge_targets(
        &self,
        kind: crate::tree::EdgeKind,
        key: Option<u8>,
        from: Loc,
    ) -> impl Iterator<Item = Loc> + use<'t> {
        self.graph_reads
            .borrow_mut()
            .push((kind, from.fi, from.node));
        let (all, keyed): (&[Loc], &[(Loc, Loc)]) = match (self.input.graph, key) {
            (None, _) => (&[], &[]),
            (Some(g), None) => (g.targets(kind, from), &[]),
            (Some(g), Some(slot)) => (&[], g.by_attribute(usize::from(slot), kind, from)),
        };
        all.iter().copied().chain(keyed.iter().map(|&(_, to)| to))
    }

    pub(super) fn scope_above(&mut self, at: Loc) -> Option<Loc> {
        let kinds = &self.phase.enclosing;
        let mut path = Vec::new();
        let mut c = self.cursor(at);
        let found = loop {
            if let Some(&known) = self.scopes.get(&Loc::from(c)) {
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
            self.scopes.insert(node, found);
        }
        found
    }
}

#[cfg(feature = "profile")]
pub(super) fn fn_name(engine: &Engine, phase: &Phase, id: FnId) -> String {
    let registry = &engine.pipeline.registry;
    match registry.def_of(id) {
        Some(def) => phase.defs[def].name.to_string(),
        None => {
            let f = registry.function(id);
            format!("{}.{}", registry.module(f.slot).name, f.name)
        }
    }
}

pub(super) fn stamp(epochs: &[u64], mut deps: u64) -> u64 {
    let mut sum = 0;
    while deps != 0 {
        sum += epochs[deps.trailing_zeros() as usize];
        deps &= deps - 1;
    }
    sum
}

/// A write to the tree a run reads, applied after the node that made it:
/// a tag on `at`, or on the first node of kind `on` under it; or a template
/// built at `at` from the first symbol of each of its sets.
pub enum Write {
    /// Parses node `at`'s text with the frontend `frontend` names and
    /// grafts the tree under it.
    Parse { at: u32, frontend: u32 },
    Tag {
        at: u32,
        key: u32,
        on: u16,
        val: u32,
    },
    Build {
        template: u16,
        at: u32,
        syms: Vec<Option<u32>>,
    },
}

impl Drop for Run<'_> {
    fn drop(&mut self) {
        let label = &self.input.trees.get(self.input.fi).label;
        self.on(Event::RunEnd {
            site: self.site(),
            label,
            memo: &self.memo,
        });
    }
}
