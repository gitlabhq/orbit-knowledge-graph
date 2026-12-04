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
        for whole in engine.wholes.iter().filter(|w| run.built.has(w.set)) {
            let inputs: Vec<Input<'_>> = (run.inputs.iter().enumerate())
                .map(|(k, i)| match run.members[k].has(whole.set) {
                    true => run.with_text(i),
                    false => Input {
                        content: Content::Unread,
                        ..*i
                    },
                })
                .collect();
            let built = build(&whole.name, &inputs).map(|mut tree| {
                tree.name = whole.name.clone();
                tree.grammar = whole.name.clone();
                tree
            });
            out.push((whole.set, built.into_iter().collect()));
        }
        let declared = &engine.image.runtime.declared;
        for (k, set) in declared.tree_sets.iter().enumerate() {
            if !set.failures {
                continue;
            }
            let built = (run.session.failures().iter())
                .filter_map(|f| {
                    let input = Input {
                        name: &f.name,
                        grammar: run.input(&f.name).and_then(|i| i.grammar),
                        print: Fingerprint::default(),
                        bytes: f.bytes,
                        content: Content::Skipped(&f.reason),
                    };
                    build(&set.name, &[input])
                })
                .collect();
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
        let (trees, epochs) = (&mut run.session.trees, &mut run.epochs);
        old.into_iter().for_each(|s| _ = trees.drop(s, epochs));
        for (set, built) in built {
            built
                .into_iter()
                .for_each(|t| _ = trees.place(Slot::new(set, vec![t]), epochs));
        }
        run.epochs.bump(Res::Trees {
            sets: TreeSets(derived.0),
            shape: true,
        });
        Ok(Vec::new())
    }
}
