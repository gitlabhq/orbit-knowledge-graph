use crate::exec::ops::{Context, State};
use crate::observe::Event;
use crate::plan::{At, Item};
use crate::program::TreeSets;
use crate::sentinel::Stop;
use crate::tree::{Slot, Tree};

/// Builds one parsed input's tree with its grammar, in the rule variant the active guards pick.
pub(super) fn call(cx: &Context<'_>, at: At, part: u32) -> Result<(Tree, Option<Stop>), Stop> {
    let engine = cx.engine;
    let input = cx.with_text(&cx.inputs[part as usize]);
    let grammar = input.grammar.expect("a parsed input names its grammar");
    let limit = engine.image.plan.limit(at);
    let meter = (cx.limits).enter(
        limit.map_or("parse", |l| l.label),
        limit.and_then(|l| l.tree),
        input.name,
        None,
    );
    engine.build(grammar, input, &meter).map(|(mut tree, cut)| {
        tree.guards = engine.variant(grammar, &cx.active);
        (tree, cut)
    })
}

/// Places the tree in a slot, or fails the input.
pub(super) fn apply(
    cx: &Context<'_>,
    state: &mut State,
    at: At,
    part: u32,
    built: Result<(Tree, Option<Stop>), Stop>,
) -> Result<(), Stop> {
    let (engine, name) = (cx.engine, cx.inputs[part as usize].name);
    if cx.members[part as usize] == TreeSets::default() {
        state.texts.insert(name.into(), None);
    }
    match built {
        Ok((tree, cut)) => {
            if let Some(cut) = cut {
                engine.on(Event::Killed(&cut));
            }
            state
                .placed
                .insert(part, Slot::new(cx.trees.input, vec![tree]));
        }
        Err(stop) if cx.limits.cancelled() => return Err(stop),
        Err(stop) => {
            let reason = engine.reason(engine.image.plan.limit(at), &stop);
            state
                .failures
                .insert(Item { at, part }, (name.into(), reason, Some(stop)));
        }
    }
    Ok(())
}
