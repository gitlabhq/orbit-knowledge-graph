//! Frontends turn a source file into a tree for the engine. An engine mounts
//! one per language it reads; a file goes to the first that accepts it.

pub mod graphql;
pub mod markdown;
pub mod project;
pub mod treesitter;
pub mod vue;

use crate::engine::Engine;
use crate::intern::Lang;
use crate::language::SupportLang;
use crate::sentinel::{Killed, Limits, Sentinel};
use crate::tree::{Building, Node, Tree};
use orbit_utils::markdown::LineIndex;

/// The parse budget's label, which reports name a parse timeout by.
const PARSE: &str = "parse";

/// Turns one source file into a tree whose kinds are the pipeline's.
pub trait Frontend: Send + Sync {
    /// Whether this frontend reads the file at `path`.
    fn accepts(&self, path: &str) -> bool;

    /// Whether `name`, such as a code fence's language, names this frontend.
    fn is_named(&self, name: &str) -> bool;

    /// The file's tree, within `limits`, and why parsing stopped early, if
    /// it did.
    fn parse(
        &self,
        source: &str,
        path: &str,
        lang: &Lang,
        limits: &Limits,
        budget: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Killed>), Killed>;
}

/// A tree-sitter grammar's frontend.
pub struct TreeSitter {
    pub language: SupportLang,
}

impl Frontend for TreeSitter {
    fn accepts(&self, path: &str) -> bool {
        SupportLang::from_path(path) == Some(self.language)
    }

    fn is_named(&self, name: &str) -> bool {
        SupportLang::from_alias(name) == Some(self.language)
    }

    fn parse(
        &self,
        source: &str,
        path: &str,
        lang: &Lang,
        limits: &Limits,
        budget: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Killed>), Killed> {
        let depth = limits.max_tree_depth;
        treesitter::parse_with_sentinel(source, self.language, lang, path, budget, depth)
    }
}

/// A hand-written reader: markdown, Vue or GraphQL.
pub struct Reader {
    pub language: SupportLang,
    read: fn(&str, &Lang, &str) -> Tree<Building>,
}

impl Frontend for Reader {
    fn accepts(&self, path: &str) -> bool {
        SupportLang::from_path(path) == Some(self.language)
    }

    fn is_named(&self, name: &str) -> bool {
        SupportLang::from_alias(name) == Some(self.language)
    }

    fn parse(
        &self,
        source: &str,
        path: &str,
        lang: &Lang,
        _: &Limits,
        budget: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Killed>), Killed> {
        let tree = (self.read)(source, lang, path);
        budget.check()?;
        Ok((tree, None))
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
pub fn for_language(language: SupportLang) -> Box<dyn Frontend> {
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

/// Parses a file with the first mounted frontend that accepts it, or the
/// engine's first, under the parse budget.
pub fn parse(
    engine: &Engine,
    path: &str,
    source: &str,
    run: &Sentinel,
) -> Result<(Tree<Building>, Option<Killed>), Killed> {
    let frontend = &engine
        .frontend_for(path)
        .unwrap_or(&engine.frontends[0])
        .frontend;
    let budget = run
        .child(PARSE, path, engine.limits.budget("file_parse_ms"))
        .on_thread_cpu();
    budget.check()?;
    frontend.parse(source, path, &engine.lang, &engine.limits, &budget)
}
