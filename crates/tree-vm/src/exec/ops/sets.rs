use crate::base::id::Id;
use crate::exec::ops::{Held, Op, Run, Writes};
use crate::exec::res::Delta;
use crate::exec::{Content, Fingerprint, Input};
use crate::observe::Event;
use crate::plan::{At, Res};
use crate::program::TreeSets;
use crate::sentinel::Stop;
use crate::tree::{Slot, Tree, TreeBuilder};

/// Builds the derived tree sets: a whole set's one tree from its members, a failures set's tree per failure.
pub(crate) struct Sets;

impl Op for Sets {
    fn partitions(&self, _: &Run<'_>, _: At) -> Vec<u32> {
        vec![0]
    }

    fn call(&self, run: &Run<'_>, _: At, _: u32, _: Option<&mut Held>) -> Writes {
        let engine = run.engine;
        let build = |name: &str, inputs: &[Input<'_>]| -> Option<Tree> {
            match engine.frontend.build(
                name,
                inputs,
                engine.vocab(),
                &engine.image.config,
                run.limits,
            ) {
                Ok((TreeBuilder(tree), _)) => Some(tree),
                Err(stop) => {
                    engine.on(Event::Killed(&stop));
                    None
                }
            }
        };
        let mut out = Vec::new();
        for (k, set) in engine.image.runtime.declared.tree_sets.iter().enumerate() {
            let built: Vec<Tree> = match (set.whole(), set.failures) {
                (true, _) => {
                    let name = engine.sets[k].expect("a whole tree set has a source");
                    let inputs: Vec<Input<'_>> = (run.inputs.iter())
                        .map(|i| match i.sets.contains(&name) {
                            true => run.with_text(i),
                            false => Input {
                                content: Content::Unread,
                                ..*i
                            },
                        })
                        .collect();
                    build(name, &inputs).into_iter().collect()
                }
                (_, true) => (run.session.failures().iter())
                    .filter_map(|f| {
                        let input = Input {
                            name: &f.name,
                            grammar: None,
                            sets: &[],
                            print: Fingerprint::default(),
                            bytes: f.bytes,
                            content: Content::Skipped(&f.reason),
                        };
                        build(&set.name, &[input])
                    })
                    .collect(),
                _ => continue,
            };
            out.push((Id::new(k as u32), built));
        }
        Writes::Sets(out)
    }

    fn set(&self, run: &mut Run<'_>, at: At, _: u32, writes: Writes) -> Result<Vec<Delta>, Stop> {
        let Writes::Sets(built) = writes else {
            unreachable!("a sets node writes sets")
        };
        let derived = Run::sets(&run.node(at).writes);
        let old: Vec<u32> = run.session.trees.of(derived).collect();
        for s in old {
            run.session.trees.drop(s);
            run.epochs.wrote(s);
        }
        for (set, t) in built
            .into_iter()
            .flat_map(|(set, ts)| ts.into_iter().map(move |t| (set, t)))
        {
            let s = run.session.trees.place(Slot::new(set, vec![t]));
            run.epochs.wrote(s);
        }
        run.epochs.bump(Res::Trees {
            sets: TreeSets(derived.0),
            shape: true,
        });
        Ok(Vec::new())
    }
}
