use crate::exec::Content;
use crate::exec::ops::{Held, Op, Run, Writes};
use crate::exec::res::Delta;
use crate::plan::{At, Res};
use crate::program::TreeSets;
use crate::sentinel::Stop;

/// Fetches the content of the inputs passed without it: those this run parses, or a whole set's members.
pub(crate) struct Read;

fn name<'a>(run: &Run<'a>, part: u32) -> &'a str {
    run.inputs[part as usize].name
}

impl Op for Read {
    fn partitions(&self, run: &Run<'_>, at: At) -> Vec<u32> {
        let unread = |i: u32| {
            let input = &run.inputs[i as usize];
            matches!(input.content, Content::Unread) && !run.texts.contains_key(input.name)
        };
        match run.node(at).fan_out {
            Some(Res::Parsed) => run.parsed().into_iter().filter(|&i| unread(i)).collect(),
            _ => (0..run.inputs.len() as u32)
                .filter(|&i| unread(i) && run.members[i as usize] != TreeSets::default())
                .collect(),
        }
    }

    fn call(&self, run: &Run<'_>, _: At, part: u32, _: Option<&mut Held>) -> Writes {
        Writes::Text(
            run.source
                .read(name(run, part))
                .and_then(|b| String::from_utf8(b).ok()),
        )
    }

    /// A parse input without content fails as unread; a fresh set member with no grammar has no tree
    /// either way, and its failure waits for this read to name the reason.
    fn set(
        &self,
        run: &mut Run<'_>,
        at: At,
        part: u32,
        writes: Writes,
    ) -> Result<Vec<Delta>, Stop> {
        let Writes::Text(text) = writes else {
            unreachable!("a read writes text")
        };
        let input = run.inputs[part as usize];
        let parsing = run.node(at).fan_out == Some(Res::Parsed);
        let member = !parsing && run.session.inputs.fresh(input.name) && input.grammar.is_none();
        let unread = run.engine.image.runtime.failures.unread.clone();
        match text {
            Some(text) => {
                run.texts.insert(input.name.into(), text);
                if member {
                    run.fail(input.name, String::new(), None);
                }
            }
            None if parsing || member => run.fail(input.name, unread, None),
            None => {}
        }
        run.epochs.bump(Res::Texts);
        Ok(Vec::new())
    }
}
