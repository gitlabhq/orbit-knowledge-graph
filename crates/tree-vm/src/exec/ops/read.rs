use crate::exec::Content;
use crate::exec::ops::{Context, State};
use crate::exec::store::{PARSED, Read};
use crate::plan::{At, Item};
use crate::program::TreeSets;

/// The inputs passed without content that a read fetches: those this run parses, or a whole set's
/// members.
pub(super) fn partitions(cx: &Context<'_>, parsed: bool) -> Vec<u32> {
    let unread = |i: u32| {
        let input = &cx.inputs[i as usize];
        matches!(input.content, Content::Unread) && !cx.texts.contains_key(input.name)
    };
    match parsed {
        true => cx.parsed().into_iter().filter(|&i| unread(i)).collect(),
        false => (0..cx.inputs.len() as u32)
            .filter(|&i| unread(i) && cx.members[i as usize] != TreeSets::default())
            .collect(),
    }
}

pub(super) fn call(cx: &Context<'_>, part: u32) -> Option<String> {
    let name = cx.inputs[part as usize].name;
    cx.source.read(name).and_then(|b| String::from_utf8(b).ok())
}

/// A parse input without content fails as unread; a fresh set member with no grammar has no tree
/// either way, and its failure waits for this read to name the reason.
pub(super) fn apply(cx: &Context<'_>, state: &mut State, at: At, part: u32, text: Option<String>) {
    let input = cx.inputs[part as usize];
    let parsing = cx.node(at).reads.contains(&Read::own(PARSED));
    let member = !parsing && cx.seen.fresh(input.name) && input.grammar.is_none();
    let reason = match text {
        Some(text) => {
            state.texts.insert(input.name.into(), Some(text));
            member.then(String::new)
        }
        None if parsing || member => Some(cx.engine.image.runtime.failures.unread.clone()),
        None => None,
    };
    if let Some(reason) = reason {
        state
            .failures
            .insert(Item { at, part }, (input.name.into(), reason, None));
    }
}
