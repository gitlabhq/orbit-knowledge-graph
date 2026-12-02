pub mod graphql;
pub mod markdown;
pub mod project;
pub mod treesitter;
pub mod vue;

use crate::language::SupportLang;
use orbit_utils::markdown::LineIndex;
use tree_vm::sentinel::{Cut, Killed, Limits};
use tree_vm::tree::Symbols;
use tree_vm::tree::{Building, Node, Tree};
use tree_vm::{Config, Engine, Input, Source};

pub(crate) const PARSE: &str = "parse";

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
        lang: &Symbols,
        config: &Config,
        budget: &dyn tree_vm::Meter,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        let [input] = inputs else {
            unreachable!("a per-input source builds one input")
        };
        let (source, depth) = (input.text.unwrap_or(""), config.max_tree_depth);
        treesitter::parse_with_sentinel(source, self.language, lang, input.label, budget, depth)
    }
}

pub struct Reader {
    pub language: SupportLang,
    read: fn(&str, &Symbols, &str) -> Tree<Building>,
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
        lang: &Symbols,
        _: &Config,
        budget: &dyn tree_vm::Meter,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        let [input] = inputs else {
            unreachable!("a per-input source builds one input")
        };
        let tree = (self.read)(input.text.unwrap_or(""), lang, input.label);
        budget.check()?;
        Ok((tree, None))
    }
}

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

pub fn parse(
    engine: &Engine,
    path: &str,
    source: &str,
    run: &Limits,
) -> Result<(Tree<Building>, Option<Cut>), Killed> {
    let budget = run
        .clone()
        .per_input(PARSE, "file_parse_ms")
        .for_input(&engine.config, path);
    let input = Input {
        label: path,
        text: Some(source),
    };
    engine.build_input(input, &budget)
}
