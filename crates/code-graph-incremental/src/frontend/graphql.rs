//! Reads a GraphQL document: JavaScript imports a `.graphql` file as its
//! default export, so the reader keeps only the named operations and
//! fragments the document declares.

use std::sync::LazyLock;

use orbit_utils::markdown::LineIndex;

use rule_engine::intern::Symbols;
use rule_engine::tree::{Building, Tree};

static OPERATION: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
        r"(?m)^\s*(?:query|mutation|subscription|fragment)\s+([_A-Za-z][_0-9A-Za-z]*)",
    )
    .expect("a valid pattern")
});

/// A document's tree: a `graphql_document` node over the file holding a
/// `graphql_operation` node named by each operation or fragment.
pub fn parse(source: &str, lang: &Symbols, label: &str) -> Tree<Building> {
    let lines = LineIndex::new(source);
    let node = |kind, sym, start, end| super::spanned(&lines, source, kind, sym, start, end);
    let document = lang.intern_kind("graphql_document");
    let mut tree = Tree::for_source(
        1,
        node(document, lang.syms.intern(label), 0, source.len()),
        label,
        source,
    );
    let operation = lang.intern_kind("graphql_operation");
    for found in OPERATION.captures_iter(source) {
        let Some(name) = found.get(1) else {
            continue;
        };
        let root = tree.root;
        let sym = lang.syms.intern(name.as_str());
        tree.append(root, node(operation, sym, name.start(), name.end()));
    }
    tree
}
