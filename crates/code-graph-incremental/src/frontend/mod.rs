pub mod graphql;
pub mod markdown;
pub mod project;
pub mod treesitter;

use std::sync::LazyLock;

use orbit_utils::markdown::LineIndex;
use tree_vm::Engine;
use tree_vm::Input;
use tree_vm::Meter;
use tree_vm::Stop;
use tree_vm::{NodeSpec, Tree, Vocabulary};

pub enum Grammar {
    TreeSitter(treesitter::Grammar),
    Native(fn(&str, &Vocabulary, &str) -> Tree),
}

impl Grammar {
    pub fn kinds(&self) -> Vec<&'static str> {
        match self {
            Grammar::TreeSitter(g) => g.kinds().collect(),
            Grammar::Native(_) => Vec::new(),
        }
    }
    pub fn build(
        &self,
        input: Input<'_>,
        vocab: &Vocabulary,
        max_depth: usize,
        limits: &Meter,
    ) -> Result<(Tree, Option<Stop>), Stop> {
        let source = input.content.text().unwrap_or("");
        match self {
            Grammar::TreeSitter(grammar) => {
                grammar.parse(source, vocab, input.name, limits, max_depth)
            }
            Grammar::Native(read) => {
                let tree = read(source, vocab, input.name);
                limits.spend()?;
                Ok((tree, None))
            }
        }
    }
}

static GRAMMARS: LazyLock<Vec<(&str, Grammar)>> = LazyLock::new(|| {
    let ts = |name: &'static str, language: tree_sitter::Language| {
        (
            name,
            Grammar::TreeSitter(treesitter::Grammar::new(name, language)),
        )
    };
    vec![
        ts("bash", tree_sitter_bash::LANGUAGE.into()),
        ts("c", tree_sitter_c::LANGUAGE.into()),
        ts("containerfile", tree_sitter_containerfile::LANGUAGE.into()),
        ts("cpp", tree_sitter_cpp::LANGUAGE.into()),
        ts("c_sharp", tree_sitter_c_sharp::LANGUAGE.into()),
        ts("elixir", tree_sitter_elixir::LANGUAGE.into()),
        ts("go", tree_sitter_go::LANGUAGE.into()),
        ts("haskell", tree_sitter_haskell::LANGUAGE.into()),
        ts("hcl", tree_sitter_hcl::LANGUAGE.into()),
        ts("java", tree_sitter_java::LANGUAGE.into()),
        ts("kotlin", tree_sitter_kotlin::LANGUAGE.into()),
        ts("lua", tree_sitter_lua::LANGUAGE.into()),
        ts("ocaml", tree_sitter_ocaml::LANGUAGE_OCAML.into()),
        ts("php", tree_sitter_php::LANGUAGE_PHP.into()),
        ts("python", tree_sitter_python::LANGUAGE.into()),
        ts("ruby", tree_sitter_ruby::LANGUAGE.into()),
        ts("rust", tree_sitter_rust::LANGUAGE.into()),
        ts("scala", tree_sitter_scala::LANGUAGE.into()),
        ts("swift", tree_sitter_swift::LANGUAGE.into()),
        ts("tsx", tree_sitter_typescript::LANGUAGE_TSX.into()),
        ts(
            "typescript",
            tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
        ),
        ts("vue", tree_sitter_vue_next::LANGUAGE.into()),
        ts("zig", tree_sitter_zig::LANGUAGE.into()),
        ("markdown", Grammar::Native(markdown::parse)),
        ("graphql", Grammar::Native(graphql::parse)),
    ]
});

pub fn grammar(name: &str) -> Option<&'static Grammar> {
    GRAMMARS.iter().find(|(n, _)| *n == name).map(|(_, g)| g)
}

pub(crate) fn spanned(
    lines: &LineIndex,
    source: &str,
    kind: u32,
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
    run: &Meter,
) -> Result<(Tree, Option<Stop>), Stop> {
    let language =
        crate::language::Language::from_path(path).expect("a parsed path has a language");
    let input = Input {
        name: path,
        grammar: Some(language.name()),
        print: tree_vm::Fingerprint::default(),
        bytes: source.len() as u64,
        content: tree_vm::Content::Text(source),
    };
    let depth = engine.config().max_tree_depth;
    language.grammar().build(input, engine.vocab(), depth, run)
}
