pub mod graphql;
pub mod markdown;
pub mod project;
pub mod treesitter;

use std::sync::{Arc, LazyLock};

use tree_vm_next::base::symbols::SymbolTable;
use tree_vm_next::base::val::Val;
use tree_vm_next::tree::{NAMED_FLAG, NodeSpec, Tree};

pub const GRAMMAR_TAG: &str = "__grammar";

pub enum Grammar {
    TreeSitter(fn() -> tree_sitter::Language),
    Native(fn(&str, &str, &SymbolTable) -> Tree),
}

pub enum PreparedKind {
    TreeSitter(tree_sitter::Language, treesitter::TsSymbols),
    Native(fn(&str, &str, &SymbolTable) -> Tree),
}

pub struct PreparedGrammar {
    kind: PreparedKind,
    grammar_tag: u32,
    lang_sym: u32,
}

impl PreparedGrammar {
    pub fn new(grammar: &'static Grammar, language_name: &str, symbols: &SymbolTable) -> Self {
        let kind = match grammar {
            Grammar::TreeSitter(lang_fn) => {
                let ts_lang = lang_fn();
                let ts_syms = treesitter::TsSymbols::new(&ts_lang, symbols);
                PreparedKind::TreeSitter(ts_lang, ts_syms)
            }
            Grammar::Native(read) => PreparedKind::Native(*read),
        };
        Self {
            kind,
            grammar_tag: symbols.intern(GRAMMAR_TAG),
            lang_sym: symbols.intern(language_name),
        }
    }

    pub fn parse(
        &self,
        source: Arc<[u8]>,
        label: &str,
        symbols: &SymbolTable,
        max_depth: usize,
    ) -> Option<Tree> {
        let text = std::str::from_utf8(&source).ok()?;
        let mut tree = match &self.kind {
            PreparedKind::TreeSitter(ts_lang, ts_syms) => {
                treesitter::parse(ts_lang, ts_syms, text, label, symbols, max_depth)?
            }
            PreparedKind::Native(read) => read(text, label, symbols),
        };
        let root = tree.root;
        tree.set_tag(root, self.grammar_tag, Val::Sym(self.lang_sym));
        tree.lines = memchr::memchr_iter(b'\n', text.as_bytes())
            .map(|idx| idx as u32 + 1)
            .collect();
        tree.source = source;
        Some(tree)
    }
}

impl Grammar {
    pub fn parse(
        &self,
        source: Arc<[u8]>,
        label: &str,
        language_name: &str,
        symbols: &SymbolTable,
        max_depth: usize,
    ) -> Option<Tree> {
        let text = std::str::from_utf8(&source).ok()?;
        let mut tree = match self {
            Grammar::TreeSitter(lang_fn) => {
                let ts_lang = lang_fn();
                let ts_syms = treesitter::TsSymbols::new(&ts_lang, symbols);
                treesitter::parse(&ts_lang, &ts_syms, text, label, symbols, max_depth)?
            }
            Grammar::Native(read) => read(text, label, symbols),
        };
        let root = tree.root;
        tree.set_tag(
            root,
            symbols.intern(GRAMMAR_TAG),
            Val::Sym(symbols.intern(language_name)),
        );
        tree.lines = memchr::memchr_iter(b'\n', text.as_bytes())
            .map(|idx| idx as u32 + 1)
            .collect();
        tree.source = source;
        Some(tree)
    }
}

static GRAMMARS: LazyLock<Vec<(&'static str, Grammar)>> = LazyLock::new(|| {
    let ts =
        |name: &'static str, lang: fn() -> tree_sitter::Language| (name, Grammar::TreeSitter(lang));
    vec![
        ts("bash", || tree_sitter_bash::LANGUAGE.into()),
        ts("c", || tree_sitter_c::LANGUAGE.into()),
        ts("containerfile", || {
            tree_sitter_containerfile::LANGUAGE.into()
        }),
        ts("cpp", || tree_sitter_cpp::LANGUAGE.into()),
        ts("c_sharp", || tree_sitter_c_sharp::LANGUAGE.into()),
        ts("elixir", || tree_sitter_elixir::LANGUAGE.into()),
        ts("go", || tree_sitter_go::LANGUAGE.into()),
        ts("haskell", || tree_sitter_haskell::LANGUAGE.into()),
        ts("hcl", || tree_sitter_hcl::LANGUAGE.into()),
        ts("java", || tree_sitter_java::LANGUAGE.into()),
        ts("kotlin", || tree_sitter_kotlin::LANGUAGE.into()),
        ts("lua", || tree_sitter_lua::LANGUAGE.into()),
        ts("ocaml", || tree_sitter_ocaml::LANGUAGE_OCAML.into()),
        ts("php", || tree_sitter_php::LANGUAGE_PHP.into()),
        ts("python", || tree_sitter_python::LANGUAGE.into()),
        ts("ruby", || tree_sitter_ruby::LANGUAGE.into()),
        ts("rust", || tree_sitter_rust::LANGUAGE.into()),
        ts("scala", || tree_sitter_scala::LANGUAGE.into()),
        ts("swift", || tree_sitter_swift::LANGUAGE.into()),
        ts("tsx", || tree_sitter_typescript::LANGUAGE_TSX.into()),
        ts("typescript", || {
            tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into()
        }),
        ts("vue", || tree_sitter_vue_next::LANGUAGE.into()),
        ts("zig", || tree_sitter_zig::LANGUAGE.into()),
        ("markdown", Grammar::Native(markdown::parse)),
        ("graphql", Grammar::Native(graphql::parse)),
    ]
});

pub fn grammar(name: &str) -> Option<&'static Grammar> {
    GRAMMARS
        .iter()
        .find(|(grammar_name, _)| *grammar_name == name)
        .map(|(_, g)| g)
}

pub(crate) fn spanned(kind: u32, sym: u32, start: usize, end: usize) -> NodeSpec {
    NodeSpec {
        kind,
        flags: NAMED_FLAG,
        sym,
        start: start as u32,
        end: end as u32,
        ..Default::default()
    }
}

pub fn failed_tree(
    path: &str,
    bytes: u64,
    reason: &str,
    language: Option<&str>,
    symbols: &SymbolTable,
) -> Tree {
    let mut tree = Tree::new(
        1,
        NodeSpec {
            kind: symbols.intern("__failed"),
            flags: NAMED_FLAG,
            sym: symbols.intern(path),
            end: bytes as u32,
            ..Default::default()
        },
        path,
    );
    let root = tree.root;
    if !reason.is_empty() {
        tree.set_tag(
            root,
            symbols.intern("reason"),
            Val::Sym(symbols.intern(reason)),
        );
    }
    if let Some(lang) = language {
        tree.set_tag(
            root,
            symbols.intern("language"),
            Val::Sym(symbols.intern(lang)),
        );
    }
    tree
}
