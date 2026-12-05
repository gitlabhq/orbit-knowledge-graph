use rustc_hash::{FxHashMap, FxHashSet};

use crate::exec::ops::{Context, State};
use crate::exec::res::Prints;
use crate::exec::store::{Effects, Key, Read, Record, SLOT, Store, Value};
use crate::exec::work;
use crate::exec::{Content, Engine, Fingerprint, Input, Report, Session, Source, Whole};
use crate::observe::Event;
use crate::plan::Limit;
use crate::program::TreeSets;
use crate::sentinel::{Meter, Stop};
use crate::tree::TreeBuilder;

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
        left.iter().for_each(|&s| _ = session.trees.drop(s));
        session.edges.drop_where(|i| {
            !(self.image.plan.nodes[i.at as usize].reads)
                .contains(&crate::exec::store::Read::own(crate::exec::store::PARSED))
        });
        session.trees.input = input;
        let Session {
            trees,
            edges,
            inputs: seen,
        } = session;
        let mut cx = Context {
            engine: self,
            limits,
            inputs: &inputs,
            members,
            at: (inputs.iter().enumerate())
                .map(|(k, i)| (i.name, k as u32))
                .collect(),
            built,
            source,
            active,
            texts: FxHashMap::default(),
            trees,
            seen,
            failed: FxHashSet::default(),
            store: Store::new(&self.pool),
            scopes: FxHashMap::default(),
            failures: Vec::new(),
        };
        let mut state = State {
            edges,
            ..State::default()
        };
        for (owner, ends) in state.edges.owners() {
            let row = Record::new(Value::None, ends, Effects::default());
            cx.store.put(Key::Edges(owner), row);
        }
        let slots: Vec<Read> = left.iter().map(|&s| Read::part(SLOT, s)).collect();
        cx.drop(&mut state, &slots);
        for (k, input) in inputs.iter().enumerate() {
            if !cx.seen.fresh(input.name) {
                continue;
            }
            match (input.grammar, input.content) {
                (_, Content::Skipped(reason)) => cx.fail(input.name, reason.into(), None),
                (None, Content::Unread) if cx.members[k] != TreeSets::default() => {}
                (None, _) => cx.fail(input.name, String::new(), None),
                _ => {}
            }
        }
        work::run(&self.image.plan, &mut cx, &mut state)?;
        let all = cx.trees.live().map(|(s, _)| s).collect();
        cx.trees.ready(all, self.vocab());
        let session = Session {
            trees: cx.trees,
            edges: state.edges,
            inputs: cx.seen,
        };
        let report = Report {
            changed,
            removed,
            rows: state.rows.take(),
            failures: cx.failures,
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

    /// A stop's failure reason: its node's own when that meter ran out, else the pipeline's for its label.
    pub(super) fn reason(&self, limit: Option<&Limit>, stop: &Stop) -> String {
        let reasons = &self.image.runtime.failures;
        (limit
            .filter(|l| l.label == stop.label)
            .and_then(|l| l.reason.clone()))
        .or_else(|| reasons.killed.get(&*stop.label).cloned())
        .unwrap_or_else(|| reasons.other.clone())
    }
}
