pub mod graphql;
pub mod markdown;
pub mod project;
pub(crate) mod sync;
pub mod treesitter;

pub use sync::{Content, Failure, Input, SyncLimits, SyncReport, content_print, sync, sync_vfs};

#[derive(Clone, Copy, Debug, Default)]
pub struct ParseLimits {
    pub max_depth: usize,
    pub timeout_ms: Option<u64>,
}

use std::sync::{Arc, LazyLock};

use rustc_hash::FxHashMap;
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::base::val::Val;
use tree_vm_next::tree::{NAMED_FLAG, Tree};

pub const GRAMMAR_TAG: &str = "__grammar";
const GRAMMAR_TAG_SYM: Sym = Sym::inline(GRAMMAR_TAG);

pub enum PreparedGrammar {
    TreeSitter(tree_sitter::Language, treesitter::TsSymbols),
    Native(fn(&str, &str) -> Tree),
}

impl PreparedGrammar {
    fn ts(lang: tree_sitter::Language) -> Self {
        let syms = treesitter::TsSymbols::new(&lang);
        Self::TreeSitter(lang, syms)
    }

    pub fn parse(
        &self,
        source: Arc<[u8]>,
        label: &str,
        language_name: &str,
        limits: ParseLimits,
    ) -> Option<(Tree, bool)> {
        if limits.timeout_ms == Some(0) {
            return None;
        }
        let text = std::str::from_utf8(&source).ok()?;
        let (mut tree, truncated) = match self {
            Self::TreeSitter(ts_lang, ts_syms) => {
                treesitter::parse(ts_lang, ts_syms, text, label, limits)?
            }
            Self::Native(read) => (read(text, label), false),
        };
        let root = tree.root;
        let lang_sym = tree.intern_str(language_name);
        tree.set_tag(root, GRAMMAR_TAG_SYM, Val::Str(lang_sym));
        tree.set_source(Arc::from(text));
        Some((tree, truncated))
    }
}

static GRAMMARS: LazyLock<FxHashMap<&'static str, PreparedGrammar>> = LazyLock::new(|| {
    let ts = |name: &'static str, lang: tree_sitter::Language| (name, PreparedGrammar::ts(lang));
    [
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
        ts("yaml", tree_sitter_yaml::LANGUAGE.into()),
        ts("zig", tree_sitter_zig::LANGUAGE.into()),
        ("markdown", PreparedGrammar::Native(markdown::parse)),
        ("graphql", PreparedGrammar::Native(graphql::parse)),
    ]
    .into_iter()
    .collect()
});

pub fn grammar(name: &str) -> Option<&'static PreparedGrammar> {
    GRAMMARS.get(name)
}

pub fn failed_tree(path: &str, bytes: u64, reason: &str, language: Option<&str>) -> Tree {
    let mut tree = Tree::new(
        1,
        Sym::inline("__failed"),
        Sym::from_str(path),
        NAMED_FLAG,
        (0, bytes as u32),
    );
    let root = tree.root;
    if !reason.is_empty() {
        let reason_sym = tree.intern_str(reason);
        tree.set_tag(root, Sym::inline("reason"), Val::Str(reason_sym));
    }
    if let Some(lang) = language {
        let lang_sym = tree.intern_str(lang);
        tree.set_tag(root, Sym::inline("language"), Val::Str(lang_sym));
    }
    tree
}
