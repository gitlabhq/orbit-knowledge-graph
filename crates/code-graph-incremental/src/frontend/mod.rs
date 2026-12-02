pub mod graphql;
pub mod markdown;
pub mod project;
pub mod treesitter;
pub mod vue;

use crate::language::SupportLang;
use orbit_utils::markdown::LineIndex;
use tree_vm::ext::Input;
use tree_vm::ext::{NodeSpec, TreeBuilder, Vocab};
use tree_vm::{Config, Engine, Meter};
use tree_vm::{Cut, Killed, Limits};

pub(crate) const PARSE: &str = "parse";

pub fn build(
    language: SupportLang,
    input: Input<'_>,
    lang: Vocab<'_>,
    config: &Config,
    meter: &dyn Meter,
) -> Result<(TreeBuilder, Option<Cut>), Killed> {
    let source = input.text.unwrap_or("");
    let read: fn(&str, Vocab<'_>, &str) -> TreeBuilder = match language {
        SupportLang::Markdown => markdown::parse,
        SupportLang::Vue => vue::parse,
        SupportLang::GraphQl => graphql::parse,
        language => {
            return treesitter::parse_with_sentinel(
                source,
                language,
                lang,
                input.label,
                meter,
                config.max_tree_depth,
            );
        }
    };
    let tree = read(source, lang, input.label);
    meter.check()?;
    Ok((tree, None))
}

pub(crate) fn spanned(
    lines: &LineIndex,
    source: &str,
    kind: u16,
    sym: u32,
    start: usize,
    end: usize,
) -> NodeSpec {
    let (start_row, start_col) = lines.position(start);
    let (end_row, end_col) = lines.end_position(source, end);
    NodeSpec {
        kind,
        named: true,
        sym,
        start: start as u32,
        end: end as u32,
        start_row: start_row as u32,
        start_col: start_col as u32,
        end_row: end_row as u32,
        end_col: end_col as u32,
        ..Default::default()
    }
}

pub fn parse(
    engine: &Engine,
    path: &str,
    source: &str,
    run: &Limits,
) -> Result<(TreeBuilder, Option<Cut>), Killed> {
    let budget = run
        .clone()
        .per_input(PARSE, "file_parse_ms")
        .for_input(&engine.config(), path);
    let input = Input {
        label: path,
        text: Some(source),
    };
    let language = SupportLang::from_path(path).expect("a parsed path has a language");
    build(language, input, engine.vocab(), &engine.config(), &budget)
}
