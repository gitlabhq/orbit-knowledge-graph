use std::sync::LazyLock;

use tree_vm_next::base::symbols::SymbolTable;
use tree_vm_next::tree::Tree;

static OPERATION: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
        r"(?m)^\s*(?:query|mutation|subscription|fragment)\s+([_A-Za-z][_0-9A-Za-z]*)",
    )
    .expect("a valid pattern")
});

pub fn parse(source: &str, label: &str, symbols: &SymbolTable) -> Tree {
    let node = crate::frontend::spanned;
    let document = symbols.intern("graphql_document");
    let mut tree = Tree::new(
        1,
        node(document, symbols.intern(label), 0, source.len()),
        label,
    );
    tree.trim = true;
    let operation = symbols.intern("graphql_operation");
    for found in OPERATION.captures_iter(source) {
        let Some(name) = found.get(1) else {
            continue;
        };
        let root = tree.root;
        let sym = symbols.intern(name.as_str());
        tree.add(root, node(operation, sym, name.start(), name.end()));
    }
    tree
}
