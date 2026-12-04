use crate::exec::Content;
use crate::exec::ops::{Op, Shared, Sink, Writes};
use crate::exec::store::Reads;
use crate::plan::{At, Res};
use crate::program::TreeSets;
use crate::sentinel::Stop;

/// Fetches the content of the inputs passed without it: those this run parses, or a whole set's members.
pub(crate) struct Read;

fn name<'a>(run: &Shared<'a>, part: u32) -> &'a str {
    run.inputs[part as usize].name
}

impl Op for Read {
    fn partitions(&self, run: &Shared<'_>, at: At) -> Vec<u32> {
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

    fn call(&self, run: &Shared<'_>, _: At, part: u32) -> Writes {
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
        run: &Shared<'_>,
        sink: &mut Sink,
        at: At,
        part: u32,
        writes: Writes,
    ) -> Result<Reads, Stop> {
        let Writes::Text(text) = writes else {
            unreachable!("a read writes text")
        };
        let input = run.inputs[part as usize];
        let parsing = run.node(at).fan_out == Some(Res::Parsed);
        let member = !parsing && run.seen.fresh(input.name) && input.grammar.is_none();
        let unread = run.engine.image.runtime.failures.unread.clone();
        match text {
            Some(text) => {
                sink.texts.push((input.name.into(), Some(text)));
                if member {
                    sink.fails
                        .insert((at, part), (input.name.into(), String::new(), None));
                }
            }
            None if parsing || member => {
                _ = sink
                    .fails
                    .insert((at, part), (input.name.into(), unread, None))
            }
            None => {}
        }
        Ok(Reads::new())
    }
}
