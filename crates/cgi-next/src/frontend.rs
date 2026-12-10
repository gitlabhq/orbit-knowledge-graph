use std::path::{Path, PathBuf};
use std::sync::Arc;

use tree_vm_next::tree::{NAMED_FLAG, NodeSpec, Tree};
use tree_vm_next::val::{Val, intern};

pub fn spanned(kind: u32, sym: u32, start: usize, end: usize) -> NodeSpec {
    NodeSpec {
        kind,
        flags: NAMED_FLAG,
        sym,
        start: start as u32,
        end: end as u32,
        ..Default::default()
    }
}

pub enum ParserKind {
    Ts(fn() -> tree_sitter::Language),
    Native(fn(&str, &str) -> Tree),
}

pub struct LangSpec {
    pub scope: &'static str,
    pub grammar: &'static str,
    pub exts: &'static [&'static str],
    pub parser: ParserKind,
}

pub fn languages() -> Vec<LangSpec> {
    use ParserKind::{Native, Ts};
    vec![
        LangSpec {
            scope: "bash",
            grammar: "bash",
            exts: &["sh", "bash"],
            parser: Ts(|| tree_sitter_bash::LANGUAGE.into()),
        },
        LangSpec {
            scope: "c",
            grammar: "c",
            exts: &["c", "h"],
            parser: Ts(|| tree_sitter_c::LANGUAGE.into()),
        },
        LangSpec {
            scope: "cpp",
            grammar: "cpp",
            exts: &["cpp", "cc", "cxx", "hpp", "hh", "hxx"],
            parser: Ts(|| tree_sitter_cpp::LANGUAGE.into()),
        },
        LangSpec {
            scope: "csharp",
            grammar: "c_sharp",
            exts: &["cs"],
            parser: Ts(|| tree_sitter_c_sharp::LANGUAGE.into()),
        },
        LangSpec {
            scope: "dockerfile",
            grammar: "containerfile",
            exts: &["dockerfile"],
            parser: Ts(|| tree_sitter_containerfile::LANGUAGE.into()),
        },
        LangSpec {
            scope: "elixir",
            grammar: "elixir",
            exts: &["ex", "exs"],
            parser: Ts(|| tree_sitter_elixir::LANGUAGE.into()),
        },
        LangSpec {
            scope: "go",
            grammar: "go",
            exts: &["go"],
            parser: Ts(|| tree_sitter_go::LANGUAGE.into()),
        },
        LangSpec {
            scope: "graphql",
            grammar: "graphql",
            exts: &["graphql", "gql"],
            parser: Native(crate::graphql::parse),
        },
        LangSpec {
            scope: "haskell",
            grammar: "haskell",
            exts: &["hs"],
            parser: Ts(|| tree_sitter_haskell::LANGUAGE.into()),
        },
        LangSpec {
            scope: "hcl",
            grammar: "hcl",
            exts: &["tf", "tfvars", "hcl"],
            parser: Ts(|| tree_sitter_hcl::LANGUAGE.into()),
        },
        LangSpec {
            scope: "java",
            grammar: "java",
            exts: &["java"],
            parser: Ts(|| tree_sitter_java::LANGUAGE.into()),
        },
        LangSpec {
            scope: "javascript",
            grammar: "tsx",
            exts: &["js", "jsx", "mjs", "cjs"],
            parser: Ts(|| tree_sitter_typescript::LANGUAGE_TSX.into()),
        },
        LangSpec {
            scope: "jsx",
            grammar: "tsx",
            exts: &["jsx"],
            parser: Ts(|| tree_sitter_typescript::LANGUAGE_TSX.into()),
        },
        LangSpec {
            scope: "kotlin",
            grammar: "kotlin",
            exts: &["kt", "kts"],
            parser: Ts(|| tree_sitter_kotlin::LANGUAGE.into()),
        },
        LangSpec {
            scope: "lua",
            grammar: "lua",
            exts: &["lua"],
            parser: Ts(|| tree_sitter_lua::LANGUAGE.into()),
        },
        LangSpec {
            scope: "markdown",
            grammar: "markdown",
            exts: &["md", "markdown"],
            parser: Native(crate::markdown::parse),
        },
        LangSpec {
            scope: "ocaml",
            grammar: "ocaml",
            exts: &["ml", "mli"],
            parser: Ts(|| tree_sitter_ocaml::LANGUAGE_OCAML.into()),
        },
        LangSpec {
            scope: "php",
            grammar: "php",
            exts: &["php"],
            parser: Ts(|| tree_sitter_php::LANGUAGE_PHP.into()),
        },
        LangSpec {
            scope: "python",
            grammar: "python",
            exts: &["py", "pyi"],
            parser: Ts(|| tree_sitter_python::LANGUAGE.into()),
        },
        LangSpec {
            scope: "ruby",
            grammar: "ruby",
            exts: &["rb", "rake", "gemspec"],
            parser: Ts(|| tree_sitter_ruby::LANGUAGE.into()),
        },
        LangSpec {
            scope: "rust",
            grammar: "rust",
            exts: &["rs"],
            parser: Ts(|| tree_sitter_rust::LANGUAGE.into()),
        },
        LangSpec {
            scope: "scala",
            grammar: "scala",
            exts: &["scala", "sc"],
            parser: Ts(|| tree_sitter_scala::LANGUAGE.into()),
        },
        LangSpec {
            scope: "swift",
            grammar: "swift",
            exts: &["swift"],
            parser: Ts(|| tree_sitter_swift::LANGUAGE.into()),
        },
        LangSpec {
            scope: "tsx",
            grammar: "tsx",
            exts: &["tsx"],
            parser: Ts(|| tree_sitter_typescript::LANGUAGE_TSX.into()),
        },
        LangSpec {
            scope: "typescript",
            grammar: "typescript",
            exts: &["ts", "mts", "cts"],
            parser: Ts(|| tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into()),
        },
        LangSpec {
            scope: "vue",
            grammar: "vue",
            exts: &["vue"],
            parser: Ts(|| tree_sitter_vue_next::LANGUAGE.into()),
        },
        LangSpec {
            scope: "zig",
            grammar: "zig",
            exts: &["zig"],
            parser: Ts(|| tree_sitter_zig::LANGUAGE.into()),
        },
    ]
}

pub fn route_ext<'a>(path: &str, langs: &'a [LangSpec]) -> Option<&'a LangSpec> {
    let base = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    if let Some((_, ext)) = base.rsplit_once('.')
        && let Some(l) = langs.iter().find(|l| l.exts.contains(&ext))
    {
        return Some(l);
    }
    if base == "dockerfile"
        || base == "containerfile"
        || base.starts_with("dockerfile.")
        || base.ends_with(".dockerfile")
    {
        return langs.iter().find(|l| l.scope == "dockerfile");
    }
    None
}

pub fn parse_grammar(
    grammar: &str,
    rel_path: &str,
    bytes: Arc<[u8]>,
    max_depth: usize,
) -> Option<Tree> {
    let langs = languages();
    let lang = langs
        .iter()
        .find(|l| l.grammar == grammar || l.scope == grammar)?;
    parse_with_depth(lang, rel_path, bytes, max_depth)
}

pub fn parse_ts(lang: &LangSpec, rel_path: &str, bytes: Arc<[u8]>) -> Option<Tree> {
    parse_with_depth(lang, rel_path, bytes, 0)
}

pub fn parse_with_depth(
    lang: &LangSpec,
    rel_path: &str,
    bytes: Arc<[u8]>,
    max_depth: usize,
) -> Option<Tree> {
    let source = std::str::from_utf8(&bytes).ok()?;
    let mut tree = match lang.parser {
        ParserKind::Native(f) => f(source, rel_path),
        ParserKind::Ts(ts_fn) => {
            let ts_lang = ts_fn();
            let mut parser = tree_sitter::Parser::new();
            parser.set_language(&ts_lang).ok()?;
            let ts_tree = parser.parse(source, None)?;
            let kinds: Vec<u32> = (0..ts_lang.node_kind_count() as u16)
                .map(|id| ts_lang.node_kind_for_id(id).map_or(0, intern))
                .collect();
            let fields: Vec<u32> = std::iter::once(0)
                .chain(
                    (1..=ts_lang.field_count() as u16)
                        .map(|id| ts_lang.field_name_for_id(id).map_or(0, intern)),
                )
                .collect();
            let ts_root = ts_tree.root_node();
            let root_kind = if ts_root.is_error() {
                intern("__source_file")
            } else {
                kinds.get(ts_root.kind_id() as usize).copied().unwrap_or(0)
            };
            let root_sym = if !rel_path.is_empty() {
                intern(rel_path)
            } else if ts_root.is_named() {
                intern(&source[ts_root.start_byte()..ts_root.end_byte()])
            } else {
                0
            };
            let mut tree = Tree::new(
                ts_root.descendant_count(),
                NodeSpec {
                    kind: root_kind,
                    field: 0,
                    sym: root_sym,
                    start: ts_root.start_byte() as u32,
                    end: ts_root.end_byte() as u32,
                    flags: ts_root.is_named() as u32,
                },
                rel_path,
            );
            let mut cursor = ts_root.walk();
            let mut stack: Vec<(Option<u32>, u16, usize)> =
                vec![(Some(tree.root), ts_root.kind_id(), 1)];
            if cursor.goto_first_child() {
                'walk: loop {
                    let n = cursor.node();
                    let (parent, parent_kind, parent_depth) = *stack.last().expect("parent");
                    let id = parent.map(|p| {
                        let kind = kinds.get(n.kind_id() as usize).copied().unwrap_or(0);
                        let field = cursor
                            .field_id()
                            .map_or(0, |f| fields.get(f.get() as usize).copied().unwrap_or(0));
                        tree.add(
                            p,
                            NodeSpec {
                                kind,
                                field,
                                sym: 0,
                                start: n.start_byte() as u32,
                                end: n.end_byte() as u32,
                                flags: n.is_named() as u32,
                            },
                        )
                    });
                    let chained = n.kind_id() == parent_kind && cursor.field_name() == Some("left");
                    if cursor.goto_first_child() {
                        let depth = parent_depth + usize::from(!chained);
                        let kept = max_depth == 0 || depth <= max_depth;
                        stack.push((id.filter(|_| kept), n.kind_id(), depth));
                        continue;
                    }
                    while !cursor.goto_next_sibling() {
                        if !cursor.goto_parent() {
                            break 'walk;
                        }
                        stack.pop();
                    }
                }
            }
            tree
        }
    };
    tree.grammar = lang.scope.to_owned();
    tree.lines = memchr::memchr_iter(b'\n', source.as_bytes())
        .map(|i| i as u32 + 1)
        .collect();
    tree.source = bytes;
    Some(tree)
}

pub fn failed_tree(path: &str, reason: &str, language: Option<&str>) -> Tree {
    let mut tree = Tree::new(
        1,
        NodeSpec {
            kind: intern("__failed"),
            flags: NAMED_FLAG,
            sym: intern(path),
            ..Default::default()
        },
        path,
    );
    if !reason.is_empty() {
        tree.set_tag(tree.root, intern("reason"), Val::Sym(intern(reason)));
    }
    if let Some(lang) = language {
        tree.set_tag(tree.root, intern("language"), Val::Sym(intern(lang)));
    }
    tree
}

pub fn build_project_tree(names: &[String]) -> Tree {
    let inputs: Vec<(&str, Option<&str>)> = names.iter().map(|s| (s.as_str(), None)).collect();
    crate::project::ProjectTree::default().tree(&inputs)
}

pub fn collect_yaml(dir: &Path, out: &mut Vec<(String, String)>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<PathBuf> = rd.filter_map(|e| e.ok().map(|e| e.path())).collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            collect_yaml(&p, out);
        } else if p.extension().is_some_and(|e| e == "yaml" || e == "yml")
            && let Ok(text) = std::fs::read_to_string(&p)
        {
            out.push((p.to_string_lossy().into_owned(), text));
        }
    }
}

pub fn collect_repo_files(
    root: &Path,
    dir: &Path,
    langs: &[LangSpec],
    out: &mut Vec<(String, PathBuf)>,
) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<PathBuf> = rd.filter_map(|e| e.ok().map(|e| e.path())).collect();
    entries.sort();
    for p in entries {
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if matches!(
            name,
            ".git" | "target" | "node_modules" | ".venv" | "vendor" | "tmp"
        ) {
            continue;
        }
        if p.is_dir() {
            collect_repo_files(root, &p, langs, out);
        } else if let Ok(rel) = p.strip_prefix(root) {
            let rel_s = rel.to_string_lossy().replace('\\', "/");
            if route_ext(&rel_s, langs).is_some() {
                out.push((rel_s, p));
            }
        }
    }
}
