use crate::exec::ops::{Op, Shared, Sink, Writes};
use crate::exec::store::Reads;
use crate::observe::Event;
use crate::plan::At;
use crate::program::TreeSets;
use crate::sentinel::Stop;
use crate::tree::Slot;

/// Builds each parsed input's tree with its grammar, in the rule variant the active guards pick.
pub(crate) struct Parse;

impl Op for Parse {
    fn partitions(&self, run: &Shared<'_>, _: At) -> Vec<u32> {
        run.parsed()
    }

    fn call(&self, run: &Shared<'_>, at: At, part: u32) -> Writes {
        let engine = run.engine;
        let input = run.with_text(&run.inputs[part as usize]);
        let grammar = input.grammar.expect("a parsed input names its grammar");
        let limit = engine.image.plan.limit(at);
        let meter = (run.limits).enter(
            limit.map_or("parse", |l| l.label),
            limit.and_then(|l| l.tree),
            input.name,
            None,
        );
        Writes::Tree(engine.build(grammar, input, &meter).map(|(mut tree, cut)| {
            tree.guards = engine.variant(grammar, &run.active);
            (tree, cut)
        }))
    }

    fn set(
        &self,
        run: &Shared<'_>,
        sink: &mut Sink,
        at: At,
        part: u32,
        writes: Writes,
    ) -> Result<Reads, Stop> {
        let Writes::Tree(built) = writes else {
            unreachable!("a parse writes a tree")
        };
        let (engine, name) = (run.engine, run.inputs[part as usize].name);
        if run.members[part as usize] == TreeSets::default() {
            sink.texts.push((name.into(), None));
        }
        match built {
            Ok((tree, cut)) => {
                if let Some(cut) = cut {
                    engine.on(Event::Killed(&cut));
                }
                sink.placed
                    .insert(part, Slot::new(run.trees.input, vec![tree]));
            }
            Err(stop) if run.limits.cancelled() => return Err(stop),
            Err(stop) => {
                let reason = engine.reason(engine.image.plan.limit(at), &stop);
                sink.fails
                    .insert((at, part), (name.into(), reason, Some(stop)));
            }
        }
        Ok(Reads::new())
    }
}
