use std::sync::LazyLock;

use orbit_utils::markdown::LineIndex;

use tree_vm::tree::TreeBuilder;
use tree_vm::tree::Vocab;

static SCRIPT: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(r"(?s)<script\b([^>]*)>(.*?)</script>").expect("a valid pattern")
});

static LANG: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(r#"\blang\s*=\s*["']?([A-Za-z]+)"#).expect("a valid pattern")
});

pub fn parse(source: &str, lang: Vocab<'_>, label: &str) -> TreeBuilder {
    let lines = LineIndex::new(source);
    let node = |kind, sym, start, end| super::spanned(&lines, source, kind, sym, start, end);
    let document = lang.kind("vue_document");
    let mut tree = TreeBuilder::new(
        1,
        node(document, lang.sym(label), 0, source.len()),
        label,
        source,
    );
    for block in SCRIPT.captures_iter(source) {
        let (Some(attrs), Some(body)) = (block.get(1), block.get(2)) else {
            continue;
        };
        let name = LANG
            .captures(attrs.as_str())
            .and_then(|c| c.get(1))
            .map_or("js", |m| m.as_str());
        let (start, end) = (body.start(), body.end());
        let root = tree.root();
        let script = tree.node(root, node(lang.kind("vue_script"), 0, start, end));
        let name = lang.sym(name);
        tree.node(script, node(lang.kind("vue_lang"), name, start, start));
    }
    tree
}
