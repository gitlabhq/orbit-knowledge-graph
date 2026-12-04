use crate::base::id::Id;
use crate::exec::ops::Context;
use crate::exec::{Content, Fingerprint, Input};
use crate::observe::Event;
use crate::tree::symbols::TreeSet;
use crate::tree::{Tree, TreeBuilder};

/// Builds the derived tree sets: a whole set's one tree from its members, a failures set's tree per
/// failure.
pub(super) fn call(cx: &Context<'_>) -> Vec<(Id<TreeSet>, Vec<Tree>)> {
    let engine = cx.engine;
    let build = |name: &str, inputs: &[Input<'_>]| -> Option<Tree> {
        match engine.frontend.build(
            name,
            inputs,
            engine.vocab(),
            &engine.image.config,
            cx.limits,
        ) {
            Ok((TreeBuilder(tree), _)) => Some(tree),
            Err(stop) => {
                engine.on(Event::Killed(&stop));
                None
            }
        }
    };
    let mut out = Vec::new();
    for whole in engine.wholes.iter().filter(|w| cx.built.has(w.set)) {
        let inputs: Vec<Input<'_>> = (cx.inputs.iter().enumerate())
            .map(|(k, i)| match cx.members[k].has(whole.set) {
                true => cx.with_text(i),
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
        let built = (cx.seen.failures.iter())
            .filter_map(|f| {
                let input = Input {
                    name: &f.name,
                    grammar: cx.input(&f.name).and_then(|i| i.grammar),
                    print: Fingerprint::default(),
                    bytes: f.bytes,
                    content: Content::Skipped(&f.reason),
                };
                build(&set.name, &[input])
            })
            .collect();
        out.push((Id::new(k as u32), built));
    }
    out
}
