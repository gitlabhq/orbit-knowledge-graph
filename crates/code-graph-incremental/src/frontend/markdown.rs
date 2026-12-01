use orbit_utils::markdown::{self, FRONT_MATTER_FIELDS, FRONT_MATTER_NAME, LineIndex};

use rule_engine::intern::Symbols;
use rule_engine::tree::{Building, Tree};

pub fn parse(source: &str, lang: &Symbols, label: &str) -> Tree<Building> {
    let lines = LineIndex::new(source);
    let node = |kind, sym, start, end| super::spanned(&lines, source, kind, sym, start, end);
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
    let mut tree = Tree::for_source(
        1 + front_matter_nodes + 4 * sections.len() + 2 * targets.len(),
        node(
            lang.intern_kind("document"),
            lang.syms.intern(label),
            0,
            source.len(),
        ),
        label,
        source,
    );

    if let Some(block) = document.front_matter {
        let (start, end) = (block.start, block.end);
        let root = tree.root;
        let id = tree.append(root, node(lang.intern_kind("front_matter"), 0, start, end));
        let name = lang.syms.intern(FRONT_MATTER_NAME);
        tree.append(id, node(lang.intern_kind("name"), name, start, end));
        tree.append(id, node(lang.intern_kind("segment"), name, start, end));
        for (field, value) in FRONT_MATTER_FIELDS.iter().zip(&block.values) {
            if !value.is_empty() {
                let kind = lang.intern_kind(&format!("__{}", field.column));
                tree.append(id, node(kind, lang.syms.intern(value), start, end));
            }
        }
    }

    let mut ids = Vec::with_capacity(sections.len());
    for section in &sections {
        let parent = section.parent.map_or(tree.root, |index| ids[index]);
        let id = tree.append(
            parent,
            node(lang.intern_kind("section"), 0, section.start, section.end),
        );
        let (start, end) = (section.start, section.heading_end);
        let name = lang.syms.intern(&section.name);
        let segment = lang.syms.intern(&section.segment);
        let anchor = lang.syms.intern(&section.anchor);
        tree.append(id, node(lang.intern_kind("heading"), name, start, end));
        tree.append(
            id,
            node(lang.intern_kind("section_key"), segment, start, end),
        );
        tree.append(id, node(lang.intern_kind("__anchor"), anchor, start, end));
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
        let block = tree.append(parent, node(lang.intern_kind("code_block"), 0, start, end));
        let info = lang.syms.intern(fence.info);
        tree.append(
            block,
            node(lang.intern_kind("code_info"), info, start, start),
        );
    }
    let end = source.len();
    for target in targets {
        let link = tree.append(
            tree.root,
            node(
                lang.intern_kind("__link"),
                lang.syms.intern(&target.path),
                end,
                end,
            ),
        );
        if let Some(anchor) = target.anchor {
            tree.append(
                link,
                node(
                    lang.intern_kind("__anchor"),
                    lang.syms.intern(&anchor),
                    end,
                    end,
                ),
            );
        }
    }
    tree
}

/// A fenced code block: its language, and the byte range of its contents.
struct Fence<'a> {
    info: &'a str,
    start: usize,
    end: usize,
}

/// Each fenced code block that names a language, in order. A fence is three
/// or more backticks or tildes, indented less than four spaces, closed by a
/// line of at least as many of the same character.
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
