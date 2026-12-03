mod parse;
mod read;
mod sets;
mod walk;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::res::{Delta, Epochs, Index, Pieces, Prints, Rows};
use crate::exec::work::{self, World};
use crate::exec::{Content, Engine, Failure, Fingerprint, Input, Report, Session, Source};
use crate::observe::Event;
use crate::plan::{At, Limit, Node, OpId, Res};
use crate::program::TreeSets;
use crate::program::counters::Counters;
use crate::program::out::Row;
use crate::sentinel::{Meter, Stop};
use crate::tree::graph::{End, Graph};
use crate::tree::symbols::TreeSet;
use crate::tree::{Edge, Slot, Tree, TreeBuilder};

pub(crate) type Held = (Slot, Pieces);

/// What one partition of an op wrote, applied through the resources' `set`.
pub(crate) enum Writes {
    Text(Option<String>),
    Tree(Result<(Tree, Option<Stop>), Stop>),
    Sets(Vec<(Id<TreeSet>, Vec<Tree>)>),
    Walk {
        done: Result<(), Stop>,
        edges: Vec<Edge>,
        reads: FxHashSet<End>,
        rows: Vec<Row>,
        counters: Counters,
        wrote: bool,
    },
}

/// One op: the partitions it fans out over, its body per partition, and how its writes land.
pub(crate) trait Op: Sync {
    fn partitions(&self, run: &Run<'_>, at: At) -> Vec<u32>;
    fn call(&self, run: &Run<'_>, at: At, part: u32, held: Option<&mut Held>) -> Writes;
    fn set(&self, run: &mut Run<'_>, at: At, part: u32, writes: Writes)
    -> Result<Vec<Delta>, Stop>;
}

fn op(id: OpId) -> &'static dyn Op {
    match id {
        OpId::Read => &read::Read,
        OpId::Parse => &parse::Parse,
        OpId::Sets => &sets::Sets,
        OpId::Walk(_) => &walk::Walk,
    }
}

/// One run's resources and the client's inputs the ops read.
pub(crate) struct Run<'a> {
    engine: &'a Engine,
    limits: &'a Meter,
    inputs: &'a [Input<'a>],
    source: &'a dyn Source,
    active: Vec<u32>,
    texts: FxHashMap<String, String>,
    session: Session,
    index: Index,
    rows: Rows,
    epochs: Epochs,
    graph: Option<Graph>,
    scope: Option<Meter>,
    stop: Option<Stop>,
    failures: Vec<Failure>,
}

impl Engine {
    /// Runs the plan over the inputs that changed since the session, and returns the next session.
    pub fn run(
        &self,
        mut session: Session,
        inputs: &[Input<'_>],
        source: &dyn Source,
        limits: &Meter,
    ) -> Result<(Session, Report), Stop> {
        let active = self.guards(inputs, limits)?;
        let prints: Vec<(&str, Prints)> = (inputs.iter())
            .map(|i| {
                (
                    i.name,
                    Prints {
                        built: self.print(i, &active),
                        raw: i.print,
                    },
                )
            })
            .collect();
        let (changed, removed) = session.inputs.diff(&prints);
        let input = self.image.runtime.declared.input_set();
        let gone: FxHashSet<&str> = changed.iter().chain(&removed).map(String::as_str).collect();
        let left: FxHashSet<u32> = (session.trees.live())
            .filter(|(_, slot)| slot.set == input && gone.contains(slot.trees[0].name.as_str()))
            .map(|(s, _)| s)
            .collect();
        left.iter().for_each(|&s| _ = session.trees.drop(s));
        session
            .edges
            .drop_where(|(after, slot, _)| after || left.contains(&slot));
        session.trees.input = input;
        let mut run = Run {
            engine: self,
            limits,
            inputs,
            source,
            active,
            texts: FxHashMap::default(),
            session,
            index: Index::new(self.image.plan.indexes.len()),
            rows: Rows::default(),
            epochs: Epochs::default(),
            graph: None,
            scope: None,
            stop: None,
            failures: Vec::new(),
        };
        let fresh: Vec<&Input<'_>> = inputs
            .iter()
            .filter(|i| run.session.inputs.fresh(i.name))
            .collect();
        for input in fresh {
            match (input.grammar, input.content) {
                (_, Content::Skipped(reason)) => run.fail(input.name, reason.into(), None),
                (None, Content::Unread) if !input.sets.is_empty() => {}
                (None, _) => run.fail(input.name, String::new(), None),
                _ => {}
            }
        }
        work::run(&self.image.plan, &mut run)?;
        let mut session = run.session;
        let all: Vec<u32> = session.trees.live().map(|(s, _)| s).collect();
        session.trees.settle(&all, self.vocab());
        let (rows, counters) = run.rows.take();
        let report = Report {
            changed,
            removed,
            rows,
            counters,
            failures: run.failures,
        };
        Ok((session, report))
    }

    fn print(&self, input: &Input<'_>, active: &[u32]) -> Fingerprint {
        let variant = input
            .grammar
            .map(|g| self.variant(g, active))
            .unwrap_or_default();
        if variant.is_empty() {
            return input.print;
        }
        let mut bytes = input.print.0.to_vec();
        bytes.extend(variant.iter().flat_map(|g| g.to_le_bytes()));
        Fingerprint::of(&bytes)
    }

    /// The guards the guard set's whole tree matches, which pick each grammar's rule variant.
    fn guards(&self, inputs: &[Input<'_>], limits: &Meter) -> Result<Vec<u32>, Stop> {
        let Some((set, guards)) = &self.image.runtime.guards else {
            return Ok(Vec::new());
        };
        let name = self.sets[set.index()].expect("a whole tree set has a source");
        let (TreeBuilder(mut tree), _) =
            self.frontend
                .build(name, inputs, self.vocab(), &self.image.config, limits)?;
        tree.settle();
        let (symbols, mut caps) = (&self.image.symbols, Vec::new());
        let mut hits = |when: &[crate::program::Match]| {
            (tree.root().subtree())
                .any(|n| when.iter().any(|m| m.capture(symbols, n, &mut caps, &[])))
        };
        Ok((0..guards.len() as u32)
            .filter(|&g| hits(&guards[g as usize]))
            .collect())
    }

    /// A stop's failure reason: its region's own when that meter ran out, else the pipeline's for its label.
    fn reason(&self, limit: Option<&Limit>, stop: &Stop) -> String {
        let reasons = &self.image.runtime.failures;
        (limit
            .filter(|l| l.label == stop.label)
            .and_then(|l| l.reason.clone()))
        .or_else(|| reasons.killed.get(&*stop.label).cloned())
        .unwrap_or_else(|| reasons.other.clone())
    }
}

impl<'a> Run<'a> {
    fn node(&self, at: At) -> &'a Node {
        &self.engine.image.plan.nodes[at as usize]
    }

    fn fail(&mut self, name: &str, reason: String, stop: Option<Stop>) {
        if let Some(stop) = &stop {
            self.engine.on(Event::Killed(stop));
        }
        let bytes = self
            .inputs
            .iter()
            .find(|i| i.name == name)
            .map_or(0, |i| i.bytes);
        let failure = Failure {
            name: name.into(),
            reason,
            bytes,
            stop,
        };
        self.session.inputs.fail(failure.clone());
        self.failures.push(failure);
    }

    fn failed(&self, name: &str) -> bool {
        self.failures.iter().any(|f| f.name == name)
    }

    fn with_text<'s>(&'s self, input: &Input<'s>) -> Input<'s> {
        match (input.content, self.texts.get(input.name)) {
            (Content::Unread, Some(text)) => Input {
                content: Content::Text(text),
                ..*input
            },
            _ => *input,
        }
    }

    /// The fresh inputs this run parses: the first `max_inputs` that name a grammar and were not
    /// skipped, less those that failed since.
    fn parsed(&self) -> Vec<u32> {
        let take = match self.engine.image.config.max_inputs {
            0 => usize::MAX,
            n => n,
        };
        (0..self.inputs.len() as u32)
            .filter(|&i| {
                let input = &self.inputs[i as usize];
                self.session.inputs.fresh(input.name)
                    && input.grammar.is_some()
                    && !matches!(input.content, Content::Skipped(_))
            })
            .take(take)
            .filter(|&i| !self.failed(self.inputs[i as usize].name))
            .collect()
    }

    fn sets(res: &[Res]) -> TreeSets {
        TreeSets(res.iter().fold(0, |m, r| match r {
            Res::Trees { sets, .. } => m | sets.0,
            _ => m,
        }))
    }

    /// The slots a node's fan-out names: this run's parsed trees, or every slot of its sets.
    fn slots(&self, fan_out: Option<Res>) -> Vec<u32> {
        let trees = &self.session.trees;
        match fan_out {
            Some(Res::Parsed) => (trees.of(TreeSets::only(trees.input)))
                .filter(|&s| {
                    let slot = trees.slots[s as usize].as_ref().expect("a live slot");
                    self.session.inputs.fresh(&slot.trees[0].name)
                })
                .collect(),
            Some(Res::Trees { sets, .. }) => trees.of(sets).collect(),
            _ => Vec::new(),
        }
    }

    /// A tree's stop fails its input; a scope's stop over settled sets ends the node.
    fn stopped(&mut self, at: At, s: u32, stop: Stop) {
        let limit = self.engine.image.plan.limit(at);
        let name = self.session.trees.slots[s as usize]
            .as_ref()
            .map(|slot| slot.trees[0].name.clone());
        let fails = self.node(at).fan_out == Some(Res::Parsed) || stop.tree == Some(s);
        match (fails, name) {
            (true, Some(name)) => {
                let reason = self.engine.reason(limit, &stop);
                self.fail(&name, reason, Some(stop));
                let set = self.session.trees.drop(s).map(|slot| slot.set);
                if let Some(set) = set {
                    self.epochs.bump(Res::Trees {
                        sets: TreeSets::only(set),
                        shape: true,
                    });
                }
            }
            _ => self.stop = Some(stop),
        }
    }
}

impl World for Run<'_> {
    type Held = Held;
    type Writes = Writes;

    /// Readies what a node reads, then names its partitions: the trees it reads settle, the trees it
    /// reshapes open, the edges and indexes it reads catch up to their epochs.
    fn open(&mut self, at: At) -> Result<Vec<u32>, Stop> {
        let node = self.node(at);
        let parts = self.slots(node.fan_out);
        let reshapes = node
            .writes
            .iter()
            .any(|w| matches!(w, Res::Trees { shape: true, .. }));
        let read: Vec<u32> = self.session.trees.of(Self::sets(&node.reads)).collect();
        let vocab = self.engine.vocab();
        match reshapes && node.fan_out.is_some() {
            true => {
                self.session.trees.reopen(&parts);
                let others: Vec<u32> = read
                    .iter()
                    .copied()
                    .filter(|s| !parts.contains(s))
                    .collect();
                self.session.trees.settle(&others, vocab);
            }
            false => self.session.trees.settle(&read, vocab),
        }
        let limit = self.engine.image.plan.limit(at);
        let scope = self.limits.enter(
            limit.map_or("", |l| l.label),
            limit.and_then(|l| l.scope),
            "",
            None,
        );
        scope.spend()?;
        self.scope = Some(scope);
        if node.reads.contains(&Res::Edges) {
            let attributes = &self.engine.image.runtime.declared.edge_attributes;
            self.graph = Some(Graph::new(attributes, self.session.edges.iter()));
        }
        let trees = &self.session.trees;
        let slots: Vec<(u32, u64)> = read
            .iter()
            .chain(&parts)
            .map(|&s| (s, trees.epoch(s)))
            .collect();
        let sets: Vec<(u32, u64)> = (Self::sets(&node.reads).iter())
            .map(|set| {
                (
                    set.get(),
                    self.epochs.get(Res::Trees {
                        sets: TreeSets::only(set),
                        shape: false,
                    }),
                )
            })
            .collect();
        self.index.read(slots.into_iter(), sets.into_iter());
        Ok(op(node.op).partitions(self, at))
    }

    fn holds(&self, part: u32, kinds: &[u16]) -> bool {
        let slot = self.session.trees.slots[part as usize].as_ref();
        slot.is_some_and(|slot| {
            slot.trees
                .iter()
                .any(|t| kinds.iter().any(|&k| !t.lacks(k)))
        })
    }

    fn epoch(&self, res: Res) -> u64 {
        self.epochs.get(res)
    }

    fn take(&mut self, _: At, part: u32) -> Held {
        let epoch = self.session.trees.epoch(part);
        let slot = self.session.trees.slots[part as usize]
            .take()
            .expect("a live slot");
        (slot, self.index.take(part, epoch))
    }

    fn call(&self, at: At, part: u32, held: Option<&mut Held>) -> Writes {
        op(self.node(at).op).call(self, at, part, held)
    }

    fn set(
        &mut self,
        at: At,
        part: u32,
        held: Option<Held>,
        writes: Writes,
    ) -> Result<Vec<Delta>, Stop> {
        if let Some((slot, pieces)) = held {
            if let Writes::Walk { wrote: true, .. } = writes {
                self.session.trees.wrote(part);
                self.epochs.bump(Res::Trees {
                    sets: TreeSets::only(slot.set),
                    shape: true,
                });
            }
            self.session.trees.slots[part as usize] = Some(slot);
            self.index.put(part, self.session.trees.epoch(part), pieces);
        }
        op(self.node(at).op).set(self, at, part, writes)
    }

    fn close(&mut self, _: At) -> bool {
        self.scope = None;
        self.graph = None;
        let stop = self.stop.take();
        stop.map(|stop| self.engine.on(Event::Killed(&stop)))
            .is_some()
    }

    fn capped(&self, name: &str, passes: usize) {
        self.engine.on(Event::Killed(&Stop::cut(
            name.to_owned(),
            "",
            passes as u64,
            passes as u64,
        )));
    }
}
