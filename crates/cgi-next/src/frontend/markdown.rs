use orbit_utils::markdown::{self, FRONT_MATTER_FIELDS, FRONT_MATTER_NAME};

use tree_vm_next::base::symbols::SymbolTable;
use tree_vm_next::tree::Tree;

pub fn parse(source: &str, label: &str, symbols: &SymbolTable) -> Tree {
    let node = crate::frontend::spanned;
    let document = markdown::parse(source);
    let sections = document.sections;
    let targets: Vec<_> = document
        .links
        .iter()
        .filter_map(|link| link.target(label))
        .collect();
    let front_matter_nodes = document.front_matter.as_ref().map_or(0, |block| {
        3 + block
            .values
            .iter()
            .filter(|value| !value.is_empty())
            .count()
    });
    let mut tree = Tree::new(
        1 + front_matter_nodes + 4 * sections.len() + 2 * targets.len(),
        node(
            symbols.intern("document"),
            symbols.intern(label),
            0,
            source.len(),
        ),
        label,
    );
    tree.trim = true;

    if let Some(block) = document.front_matter {
        let (start, end) = (block.start, block.end);
        let root = tree.root;
        let id = tree.add(root, node(symbols.intern("front_matter"), 0, start, end));
        let name = symbols.intern(FRONT_MATTER_NAME);
        tree.add(id, node(symbols.intern("name"), name, start, end));
        tree.add(id, node(symbols.intern("segment"), name, start, end));
        for (field, value) in FRONT_MATTER_FIELDS.iter().zip(&block.values) {
            if !value.is_empty() {
                let kind = symbols.intern(&format!("__{}", field.column));
                tree.add(id, node(kind, symbols.intern(value), start, end));
            }
        }
    }

    let mut ids = Vec::with_capacity(sections.len());
    for section in &sections {
        let parent = section.parent.map_or(tree.root, |index| ids[index]);
        let id = tree.add(
            parent,
            node(symbols.intern("section"), 0, section.start, section.end),
        );
        let (start, end) = (section.start, section.heading_end);
        let name = symbols.intern(&section.name);
        let segment = symbols.intern(&section.segment);
        let anchor = symbols.intern(&section.anchor);
        tree.add(id, node(symbols.intern("heading"), name, start, end));
        tree.add(id, node(symbols.intern("section_key"), segment, start, end));
        tree.add(id, node(symbols.intern("__anchor"), anchor, start, end));
        ids.push(id);
    }
    for fence in fences(source) {
        let parent = sections
            .iter()
            .enumerate()
            .filter(|(_, s)| s.start <= fence.start && fence.end <= s.end)
            .max_by_key(|(_, s)| s.start)
            .map_or(tree.root, |(at, _)| ids[at]);
        let (start, end) = (fence.start, fence.end);
        let block = tree.add(parent, node(symbols.intern("code_block"), 0, start, end));
        let info = symbols.intern(fence.info);
        tree.add(block, node(symbols.intern("code_info"), info, start, start));
    }
    let end = source.len();
    for target in targets {
        let link = tree.add(
            tree.root,
            node(
                symbols.intern("__link"),
                symbols.intern(&target.path),
                end,
                end,
            ),
        );
        if let Some(anchor) = target.anchor {
            tree.add(
                link,
                node(
                    symbols.intern("__anchor"),
                    symbols.intern(&anchor),
                    end,
                    end,
                ),
            );
        }
    }
    tree
}

struct Fence<'a> {
    info: &'a str,
    start: usize,
    end: usize,
}

fn fences(source: &str) -> Vec<Fence<'_>> {
    let mut out = Vec::new();
    let mut open: Option<(char, usize, &str, usize)> = None;
    let mut at = 0;
    for line in source.split_inclusive('\n') {
        let trimmed = line.trim_start();
        let indent = line.len() - trimmed.len();
        let mark = trimmed.chars().next().filter(|c| matches!(c, '`' | '~'));
        let count = mark.map_or(0, |c| trimmed.chars().take_while(|&x| x == c).count());
        let rest = &trimmed[count..];
        match open {
            None if count >= 3 && indent < 4 => {
                let info = rest.split_whitespace().next().unwrap_or("");
                open = mark.map(|c| (c, count, info, at + line.len()));
            }
            Some((c, n, info, start))
                if mark == Some(c) && count >= n && rest.trim().is_empty() =>
            {
                if !info.is_empty() {
                    out.push(Fence {
                        info,
                        start,
                        end: at,
                    });
                }
                open = None;
            }
            _ => {}
        }
        at += line.len();
    }
    out
}
