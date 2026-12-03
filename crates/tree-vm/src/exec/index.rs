use rustc_hash::FxHashSet;

use crate::exec::run::Exec;
use crate::exec::session::{Fingerprint, Prints, Session};
use crate::exec::{Content, Engine, Failure, Input, Report};
use crate::observe::Event;
use crate::plan::Region;
use crate::sentinel::{Meter, Stop};
use crate::tree::{Building, Tree, TreeBuilder};

impl Engine {
    /// Runs the plan over the inputs that changed since the session, and returns the next session.
    pub fn run(
        &self,
        mut session: Session,
        inputs: &[Input<'_>],
        limits: &Meter,
    ) -> Result<(Session, Report), Stop> {
        let active = self.guards(inputs, limits)?;
        let prints: Vec<(&str, Prints)> = inputs
            .iter()
            .map(|i| {
                let built = self.print(i, &active);
                (
                    i.name,
                    Prints {
                        built,
                        raw: i.print,
                    },
                )
            })
            .collect();
        let (changed, removed) = session.diff(&prints);
        let fresh: FxHashSet<String> = changed.iter().cloned().collect();
        for input in inputs
            .iter()
            .filter(|i| !i.sets.is_empty() && fresh.contains(i.name))
        {
            if let Content::Text(text) = input.content {
                session.texts.push((input.name.into(), text.into()));
            }
        }
        let mut exec = Exec::new(
            self,
            limits,
            inputs,
            active,
            session,
            Report {
                changed,
                removed,
                ..Report::default()
            },
        );
        let take = match self.image.config.max_inputs {
            0 => usize::MAX,
            n => n,
        };
        let mut built = 0;
        for input in inputs.iter().filter(|i| fresh.contains(i.name)) {
            let reasons = &self.image.pipeline.failures;
            match (input.grammar, input.content) {
                (_, Content::Skipped(reason)) => exec.fail(input.name, reason.into(), None),
                (None, Content::Unread) => exec.fail(input.name, reasons.unread.clone(), None),
                (None, _) => exec.fail(input.name, String::new(), None),
                _ if built == take => {}
                (Some(_), Content::Text(_)) => {
                    built += 1;
                    exec.parse.push(*input);
                }
                (Some(_), Content::Kept | Content::Unread) => {
                    built += 1;
                    exec.fail(input.name, reasons.unread.clone(), None);
                }
            }
        }
        exec.node(self.image.plan.root)?;
        Ok(exec.finish())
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

    /// The guards the whole guard set's tree matches, which pick each grammar's rule variant.
    fn guards(&self, inputs: &[Input<'_>], limits: &Meter) -> Result<Vec<u32>, Stop> {
        let pipeline = &self.image.pipeline;
        let Some(set) = pipeline.guard_set else {
            return Ok(Vec::new());
        };
        let name = self.sets[set.index()].expect("a whole tree set has a source");
        let (TreeBuilder(tree), _) =
            self.frontend
                .build(name, inputs, self.vocab(), &self.image.config, limits)?;
        let tree = tree.freeze();
        let (symbols, mut caps) = (&self.image.symbols, Vec::new());
        let mut hits = |when: &[crate::program::Match]| {
            (tree.root().subtree())
                .any(|n| when.iter().any(|m| m.capture(symbols, n, &mut caps, &[])))
        };
        Ok((0..pipeline.guards.len() as u32)
            .filter(|&g| hits(&pipeline.guards[g as usize]))
            .collect())
    }

    /// A whole set's one tree, built from its members' texts, this run's or the session's.
    pub(crate) fn whole_set(
        &self,
        name: &str,
        inputs: &[Input<'_>],
        session: &Session,
        limits: &Meter,
    ) -> Option<Tree<Building>> {
        let texts: Vec<(&Input<'_>, Option<&str>)> = (inputs.iter())
            .filter(|i| i.sets.contains(&name))
            .map(|i| (i, i.content.text().or_else(|| session.text(i.name))))
            .collect();
        let members: Vec<Input<'_>> = (texts.iter())
            .map(|&(i, text)| Input {
                content: text.map_or(Content::Unread, Content::Text),
                ..*i
            })
            .collect();
        self.set_tree(name, &members, limits)
    }

    /// One tree per failed input, built from its reason.
    pub(crate) fn failure_tree(
        &self,
        set: &str,
        failure: &Failure,
        limits: &Meter,
    ) -> Option<Tree<Building>> {
        let input = Input {
            name: &failure.name,
            grammar: None,
            sets: &[],
            print: Fingerprint::default(),
            bytes: failure.bytes,
            content: Content::Skipped(&failure.reason),
        };
        self.set_tree(set, &[input], limits)
    }

    fn set_tree(&self, name: &str, inputs: &[Input<'_>], limits: &Meter) -> Option<Tree<Building>> {
        match self
            .frontend
            .build(name, inputs, self.vocab(), &self.image.config, limits)
        {
            Ok((TreeBuilder(tree), _)) => Some(tree),
            Err(stop) => {
                self.on(Event::Killed(&stop));
                None
            }
        }
    }

    /// A stop's failure reason: the region's own when its meter ran out, else the pipeline's for the stop's label.
    pub(crate) fn reason(&self, region: Option<&Region>, stop: &Stop) -> String {
        let reasons = &self.image.pipeline.failures;
        (region
            .filter(|r| r.label == stop.label)
            .and_then(|r| r.reason.clone()))
        .or_else(|| reasons.killed.get(&*stop.label).cloned())
        .unwrap_or_else(|| reasons.other.clone())
    }
}
