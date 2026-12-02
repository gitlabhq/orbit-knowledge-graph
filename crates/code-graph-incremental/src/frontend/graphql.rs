use std::sync::LazyLock;

use orbit_utils::markdown::LineIndex;

use tree_vm::tree::TreeBuilder;
use tree_vm::tree::Vocab;

static OPERATION: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
        r"(?m)^\s*(?:query|mutation|subscription|fragment)\s+([_A-Za-z][_0-9A-Za-z]*)",
    )
    .expect("a valid pattern")
});

pub fn parse(source: &str, lang: Vocab<'_>, label: &str) -> TreeBuilder {
    let lines = LineIndex::new(source);
    let node = |kind, sym, start, end| super::spanned(&lines, source, kind, sym, start, end);
    let document = lang.kind("graphql_document");
    let mut tree = TreeBuilder::new(
        1,
        node(document, lang.sym(label), 0, source.len()),
        label,
        source,
    );
    let operation = lang.kind("graphql_operation");
    for found in OPERATION.captures_iter(source) {
        let Some(name) = found.get(1) else {
            continue;
        };
        let root = tree.root();
        let sym = lang.sym(name.as_str());
        tree.node(root, node(operation, sym, name.start(), name.end()));
    }
    tree
}
