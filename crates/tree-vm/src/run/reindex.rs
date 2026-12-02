use std::sync::Mutex;

use crate::Engine;
use crate::GroupRun;
use crate::Input;
use crate::InputRun;
use crate::base::state::{Stage, State};
use crate::sentinel::{Cut, Killed, Sentinel};
use crate::session::{Fingerprint, Grouped, Reindexing, Session};

pub struct Reindex<'e> {
    engine: &'e Engine,
    session: Session<Reindexing>,
    done: Mutex<Vec<(usize, String, InputRun, Option<Cut>)>>,
}

pub struct RunData<'e> {
    engine: &'e Engine,
    session: Session<Reindexing>,
    inputs: Vec<(String, InputRun, Option<Cut>)>,
}

pub struct Inputs;

impl Stage for Inputs {
    type Write = ();
    const NAME: &'static str = "inputs";
}

pub struct Step<'e, S: Stage>(State<RunData<'e>, S>);

impl Engine {
    pub fn reindex(&self, session: Session, entries: &[(&str, Fingerprint)]) -> Reindex<'_> {
        Reindex {
            engine: self,
            session: session.diff(entries),
            done: Mutex::new(Vec::new()),
        }
    }
}

impl<'e> Reindex<'e> {
    pub fn changed(&self) -> &[String] {
        self.session.changed()
    }

    pub fn removed(&self) -> &[String] {
        self.session.removed()
    }

    pub fn input(&self, index: usize, input: Input<'_>, run: &Sentinel) -> Result<(), Killed> {
        let (tree, cut) = self.engine.build_input(input, run)?;
        let ran = self.engine.run_tree(tree, run)?;
        self.done
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((index, input.label.to_string(), ran, cut));
        Ok(())
    }

    pub fn inputs_done(self) -> Step<'e, Inputs> {
        let mut done = self
            .done
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        done.sort_unstable_by_key(|(index, ..)| *index);
        Step(State {
            data: RunData {
                engine: self.engine,
                session: self.session,
                inputs: done
                    .into_iter()
                    .map(|(_, label, ran, cut)| (label, ran, cut))
                    .collect(),
            },
            stage: Inputs,
        })
    }
}

impl Step<'_, Inputs> {
    pub fn run(
        self,
        inputs: &[Input<'_>],
        run: &Sentinel,
    ) -> Result<(Session<Grouped>, GroupRun), Killed> {
        let RunData {
            engine,
            mut session,
            inputs: ran,
        } = self.0.data;
        let mut merged = GroupRun::default();
        for (label, ran, cut) in ran {
            merged.log.extend(ran.log);
            merged.counters.add(&ran.counters);
            merged.cuts.extend(cut.into_iter().chain(ran.cuts));
            session.push(&label, ran.trees, ran.edges);
        }
        let (session, done) = engine.run_group(session, inputs, run)?;
        merged.log.extend(done.log);
        merged.counters.add(&done.counters);
        merged.cuts.extend(done.cuts);
        Ok((
            session,
            GroupRun {
                log: merged.log,
                counters: merged.counters,
                cuts: merged.cuts,
                ..done
            },
        ))
    }
}
