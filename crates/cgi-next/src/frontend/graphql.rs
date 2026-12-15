use std::sync::LazyLock;

use tree_vm_next::base::symbols::Sym;
use tree_vm_next::tree::{NAMED_FLAG, Tree};

static OPERATION: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
        r"(?m)^\s*(?:query|mutation|subscription|fragment)\s+([_A-Za-z][_0-9A-Za-z]*)",
    )
    .expect("a valid pattern")
});

pub fn parse(source: &str, label: &str) -> Tree {
    let document = Sym::from_str("graphql_document");
    let mut tree = Tree::new(
        1,
        document,
        Sym::from_str(label),
        NAMED_FLAG,
        (0, source.len() as u32),
        label,
    );
    tree.record_long(document, "graphql_document");
    tree.trim = true;
    let operation = tree.intern_str("graphql_operation");
    for found in OPERATION.captures_iter(source) {
        let Some(name) = found.get(1) else {
            continue;
        };
        let root = tree.root;
        let sym = tree.intern_str(name.as_str());
        tree.add(
            root,
            operation,
            Sym::EMPTY,
            sym,
            NAMED_FLAG,
            (name.start() as u32, name.end() as u32),
        );
    }
    tree
}
