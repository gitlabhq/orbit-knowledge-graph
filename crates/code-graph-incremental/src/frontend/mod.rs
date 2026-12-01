//! Sources turn a source file into a tree for the engine. An engine mounts
//! one per language it reads; a file goes to the first that accepts it.

pub mod graphql;
pub mod markdown;
pub mod project;
pub mod treesitter;
pub mod vue;

use crate::language::SupportLang;
use orbit_utils::markdown::LineIndex;
use rule_engine::intern::Lang;
use rule_engine::sentinel::{Cut, Killed, Sentinel};
use rule_engine::tree::{Building, Node, Tree};
use rule_engine::{Config, Engine, Input, Source};

/// The parse budget's label, which reports name a parse timeout by.
const PARSE: &str = "parse";

/// A tree-sitter grammar's source.
pub struct TreeSitter {
    pub language: SupportLang,
}

impl Source for TreeSitter {
    fn accepts(&self, path: &str) -> bool {
        SupportLang::from_path(path) == Some(self.language)
    }

    fn named(&self, name: &str) -> bool {
        SupportLang::from_alias(name) == Some(self.language)
    }

    fn build(
        &self,
        inputs: &[Input<'_>],
        lang: &Lang,
        config: &Config,
        budget: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        let [input] = inputs else {
            unreachable!("a per-input source builds one input")
        };
        let (source, depth) = (input.text.unwrap_or(""), config.max_tree_depth);
        treesitter::parse_with_sentinel(source, self.language, lang, input.label, budget, depth)
    }

    fn frozen(&self, group: &mut [Tree], lang: &Lang) {
        crate::driver::tag_language(group, lang);
    }
}

/// A hand-written reader: markdown, Vue or GraphQL.
pub struct Reader {
    pub language: SupportLang,
    read: fn(&str, &Lang, &str) -> Tree<Building>,
}

impl Source for Reader {
    fn accepts(&self, path: &str) -> bool {
        SupportLang::from_path(path) == Some(self.language)
    }

    fn named(&self, name: &str) -> bool {
        SupportLang::from_alias(name) == Some(self.language)
    }

    fn build(
        &self,
        inputs: &[Input<'_>],
        lang: &Lang,
        _: &Config,
        budget: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        let [input] = inputs else {
            unreachable!("a per-input source builds one input")
        };
        let tree = (self.read)(input.text.unwrap_or(""), lang, input.label);
        budget.check()?;
        Ok((tree, None))
    }

    fn frozen(&self, group: &mut [Tree], lang: &Lang) {
        crate::driver::tag_language(group, lang);
    }
}

/// A named node over `source[start..end]`, positioned by `lines`.
pub(crate) fn spanned(
    lines: &LineIndex,
    source: &str,
    kind: u16,
    sym: u32,
    start: usize,
    end: usize,
) -> Node {
    let (start_row, start_col) = lines.position(start);
    let (end_row, end_col) = lines.end_position(source, end);
    Node {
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

/// The frontend a language's files parse with.
pub fn for_language(language: SupportLang) -> Box<dyn Source> {
    match language {
        SupportLang::Markdown => Box::new(Reader {
            language,
            read: markdown::parse,
        }),
        SupportLang::Vue => Box::new(Reader {
            language,
            read: vue::parse,
        }),
        SupportLang::GraphQl => Box::new(Reader {
            language,
            read: graphql::parse,
        }),
        language => Box::new(TreeSitter { language }),
    }
}

/// Parses a file with the source that reads it, or the engine's first,
/// under the parse budget.
pub fn parse(
    engine: &Engine,
    path: &str,
    source: &str,
    run: &Sentinel,
) -> Result<(Tree<Building>, Option<Cut>), Killed> {
    let budget = run
        .child(PARSE, path, engine.config.budget("file_parse_ms"))
        .on_thread_cpu();
    let input = Input {
        label: path,
        text: Some(source),
    };
    engine.build_input(input, &budget)
}
