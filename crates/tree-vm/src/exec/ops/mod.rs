mod parse;
mod read;
mod sets;
mod walk;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::exec::res::{Delta, Derived, Entries, Epochs, Index, Of, Prints, Rows};
use crate::exec::work::{self, World};
use crate::exec::{Content, Engine, Failure, Fingerprint, Input, Report, Session, Source, Whole};
use crate::observe::Event;
use crate::plan::{At, Limit, Node, OpId, Res};
use crate::program::TreeSets;
use crate::sentinel::{Meter, Stop};
use crate::tree::graph::Graph;
use crate::tree::symbols::TreeSet;
use crate::tree::{Slot, Tree, TreeBuilder};
use crate::vm::Staged;

pub(crate) type Held = Slot;

/// What one partition of an op wrote, applied through the resources' `set`.
pub(crate) enum Writes {
    Text(Option<String>),
    Tree(Result<(Tree, Option<Stop>), Stop>),
    Sets(Vec<(Id<TreeSet>, Vec<Tree>)>),
    Walk {
        done: Result<(), Stop>,
        out: Staged,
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
    /// Per input, the whole sets whose trees read its content.
    members: Vec<TreeSets>,
    at: FxHashMap<&'a str, u32>,
    /// The whole sets this run builds.
    built: TreeSets,
    source: &'a dyn Source,
    /// Per route, the guards its whole sets matched.
    active: Vec<Vec<u32>>,
    texts: FxHashMap<String, String>,
    session: Session,
    index: Index,
    graph: Derived<(), Graph>,
    rows: Rows,
    epochs: Epochs,
    scope: Option<Meter>,
    stop: Option<Stop>,
    failures: Vec<Failure>,
    failed: FxHashSet<String>,
}

impl Engine {
    /// Routes the inputs, then runs the plan over those that changed since the session, and
    /// returns the next session.
    pub fn run(
        &self,
        mut session: Session,
        given: &[Input<'_>],
        source: &dyn Source,
        limits: &Meter,
    ) -> Result<(Session, Report), Stop> {
        let (inputs, members, built) = self.intake(&session, given);
        let active = self.guards(&inputs, built, limits)?;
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
        let mut epochs = Epochs::default();
        left.iter()
            .for_each(|&s| _ = session.trees.drop(s, &mut epochs));
        session
            .edges
            .drop_where(|(after, slot, _)| after || left.contains(&slot));
        session.trees.input = input;
        let at = (inputs.iter().enumerate())
            .map(|(k, i)| (i.name, k as u32))
            .collect();
        let mut run = Run {
            engine: self,
            limits,
            inputs: &inputs,
            members,
            at,
            built,
            source,
            active,
            texts: FxHashMap::default(),
            session,
            index: Index::default(),
            graph: Derived::default(),
            rows: Rows::default(),
            epochs,
            scope: None,
            stop: None,
            failures: Vec::new(),
            failed: FxHashSet::default(),
        };
        for k in 0..inputs.len() {
            let input = &inputs[k];
            if !run.session.inputs.fresh(input.name) {
                continue;
            }
            match (input.grammar, input.content) {
                (_, Content::Skipped(reason)) => run.fail(input.name, reason.into(), None),
                (None, Content::Unread) if run.members[k] != TreeSets::default() => {}
                (None, _) => run.fail(input.name, String::new(), None),
                _ => {}
            }
        }
        work::run(&self.image.plan, &mut run)?;
        let mut session = run.session;
        session.trees.ready(&[], TreeSets(u64::MAX), self.vocab());
        let report = Report {
            changed,
            removed,
            rows: run.rows.take(),
            failures: run.failures,
        };
        Ok((session, report))
    }

    /// Gives each input its route, caps the inputs routes parse at `max_inputs`, and picks the whole
    /// sets each joins until a set's changed members pass `max_set_input_bytes`. The wholes failures
    /// read always build, so every input has a whole to sit in.
    fn intake<'a>(
        &'a self,
        session: &Session,
        given: &[Input<'a>],
    ) -> (Vec<Input<'a>>, Vec<TreeSets>, TreeSets) {
        let config = &self.image.config;
        let mut room = match config.max_inputs {
            0 => usize::MAX,
            n => n,
        };
        let mut claimed = vec![false; self.routing.routes.len()];
        let inputs: Vec<Input<'a>> = (given.iter())
            .map(|i| {
                let route = (self.routing.route(i.name)).and_then(|r| self.route(r));
                let mut input = Input {
                    grammar: route.map(|r| self.routing.routes[r].name.as_str()),
                    ..*i
                };
                if let Some(r) = route {
                    claimed[r] = true;
                    if !matches!(input.content, Content::Skipped(_)) {
                        if room == 0 && session.stale(i.name, i.print) {
                            input.content = Content::Skipped("");
                        }
                        room = room.saturating_sub(1);
                    }
                }
                input
            })
            .collect();
        let failures = self.binds[self.failures].iter().map(|(_, to)| to);
        let built = (claimed.iter().zip(&self.reads))
            .filter(|(c, _)| **c)
            .flat_map(|(_, sets)| sets)
            .chain(failures)
            .fold(TreeSets::default(), |m, &s| {
                TreeSets(m.0 | TreeSets::only(s).0)
            });
        let mut members = vec![TreeSets::default(); inputs.len()];
        let cap = config.max_set_input_bytes;
        for whole in self.wholes.iter().filter(|w| built.has(w.set)) {
            let (mut bytes, mut capped) = (0u64, false);
            for (k, input) in inputs.iter().enumerate() {
                if matches!(input.content, Content::Skipped(_))
                    || !self.frontend.joins(&whole.name, input.name)
                {
                    continue;
                }
                if session.stale(input.name, input.print) && !capped {
                    bytes = bytes.saturating_add(input.bytes);
                    if cap > 0 && bytes > cap {
                        capped = true;
                        let cut = Stop::cut("set_bytes", input.name, bytes, cap);
                        self.on(Event::Killed(&cut));
                    }
                }
                if input.grammar.is_some() || !capped || !session.stale(input.name, input.print) {
                    members[k] = TreeSets(members[k].0 | TreeSets::only(whole.set).0);
                }
            }
        }
        (inputs, members, built)
    }

    fn print(&self, input: &Input<'_>, active: &[Vec<u32>]) -> Fingerprint {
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

    /// Per route, the guards the tree of the guard set it reads matches, which pick its rule variant.
    fn guards(
        &self,
        inputs: &[Input<'_>],
        built: TreeSets,
        limits: &Meter,
    ) -> Result<Vec<Vec<u32>>, Stop> {
        let mut active = vec![Vec::new(); self.routing.routes.len()];
        let Some((set, guards)) = &self.image.runtime.guards else {
            return Ok(active);
        };
        let declared = &self.image.runtime.declared;
        let of = |w: &Whole| declared.tree_sets[w.set.index()].of == Some(*set);
        for whole in self.wholes.iter().filter(|w| of(w) && built.has(w.set)) {
            let (TreeBuilder(mut tree), _) = self.frontend.build(
                &whole.name,
                inputs,
                self.vocab(),
                &self.image.config,
                limits,
            )?;
            tree.settle();
            let (symbols, mut caps) = (&self.image.symbols, Vec::new());
            let data = &self.image.runtime.sets[self.rules_of(&tree)];
            let mut hits = |when: &[crate::program::Match]| {
                (tree.root().subtree()).any(|n| {
                    when.iter()
                        .any(|m| m.capture(symbols, data, n, &mut caps, &[]))
                })
            };
            let hit: Vec<u32> = (0..guards.len() as u32)
                .filter(|&g| hits(&guards[g as usize]))
                .collect();
            for (r, reads) in self.reads.iter().enumerate() {
                if reads.contains(&whole.set) {
                    active[r] = hit.clone();
                }
            }
        }
        Ok(active)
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
        let bytes = self.input(name).map_or(0, |i| i.bytes);
        let failure = Failure {
            name: name.into(),
            reason,
            bytes,
            stop,
        };
        self.failed.insert(failure.name.clone());
        self.session.inputs.fail(failure.clone());
        self.failures.push(failure);
    }

    fn input(&self, name: &str) -> Option<&Input<'a>> {
        self.at.get(name).map(|&k| &self.inputs[k as usize])
    }

    fn failed(&self, name: &str) -> bool {
        self.failed.contains(name)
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

    /// The fresh inputs this run parses: those a route claimed and intake did not skip, less those
    /// that failed since.
    fn parsed(&self) -> Vec<u32> {
        (0..self.inputs.len() as u32)
            .filter(|&i| {
                let input = &self.inputs[i as usize];
                self.session.inputs.fresh(input.name)
                    && input.grammar.is_some()
                    && !matches!(input.content, Content::Skipped(_))
                    && !self.failed(input.name)
            })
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
                let set = (self.session.trees.drop(s, &mut self.epochs)).map(|slot| slot.set);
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

    /// Opens the trees a node reshapes and settles the others it reads, then names its partitions.
    fn open(&mut self, at: At) -> Result<Vec<u32>, Stop> {
        let node = self.node(at);
        let reshapes = (node.writes.iter()).any(|w| matches!(w, Res::Trees { shape: true, .. }));
        let open = match reshapes && node.fan_out.is_some() {
            true => self.slots(node.fan_out),
            false => Vec::new(),
        };
        let vocab = self.engine.vocab();
        (self.session.trees).ready(&open, Self::sets(&node.reads), vocab);
        self.session.edges.begin_batch();
        let limit = self.engine.image.plan.limit(at);
        let scope = self.limits.enter(
            limit.map_or("", |l| l.label),
            limit.and_then(|l| l.scope),
            "",
            None,
        );
        scope.spend()?;
        self.scope = Some(scope);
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

    fn take(&mut self, at: At, part: u32) -> Option<Held> {
        let node = self.node(at);
        let owns = (node.fan_out).is_some_and(|f| node.writes.iter().any(|w| w.overlaps(f)));
        owns.then(|| {
            self.session.trees.slots[part as usize]
                .take()
                .expect("a live slot")
        })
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
        if let Some(slot) = held {
            if let Writes::Walk { wrote: true, .. } = writes {
                self.session.trees.wrote(part, &mut self.epochs);
                self.epochs.bump(Res::Trees {
                    sets: TreeSets::only(slot.set),
                    shape: true,
                });
            }
            self.session.trees.slots[part as usize] = Some(slot);
        }
        op(self.node(at).op).set(self, at, part, writes)
    }

    fn close(&mut self, _: At) -> bool {
        self.scope = None;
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

    fn release(&mut self, _: At, last: &[Res]) {
        let engine = self.engine;
        let on = |e: Event<'_>| engine.on(e);
        for &res in last {
            match res {
                Res::Edges => self.graph.release(res, |_| Some(0), Graph::bytes, &on),
                Res::Trees { sets, .. } => {
                    let slots = &self.session.trees.slots;
                    let gone = |&(of, _): &(Of, u32)| match of {
                        Of::Set(set) => sets.has(Id::new(set)).then_some(set),
                        Of::Slot(s) => (slots.get(s as usize).and_then(Option::as_ref))
                            .is_none_or(|slot| sets.has(slot.set))
                            .then_some(s),
                    };
                    let bytes = |e: &Entries| {
                        e.values()
                            .map(|v| v.len() * size_of::<crate::tree::value::Loc>())
                            .sum()
                    };
                    self.index.release(res, gone, bytes, &on);
                }
                _ => {}
            }
        }
    }

    fn on(&self, e: Event<'_>) {
        self.engine.on(e);
    }
}
