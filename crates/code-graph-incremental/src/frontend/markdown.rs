use orbit_utils::markdown::{self, AgentFile, FRONT_MATTER_FIELDS, FRONT_MATTER_NAME};

use tree_vm_next::base::symbols::Sym;
use tree_vm_next::tree::{NAMED_FLAG, Tree};

pub fn parse(source: &str, label: &str) -> Tree {
    let document = markdown::parse(source);
    let sections = document.sections;
    let targets: Vec<_> = document
        .links
        .iter()
        .filter_map(|link| link.target(label).map(|target| (link.section, target)))
        .collect();
    let agent_file = AgentFile::classify(label);
    let front_matter_values = document.front_matter.as_ref().map_or(0, |block| {
        block
            .values
            .iter()
            .filter(|value| !value.is_empty())
            .count()
    });
    let front_matter_nodes = document
        .front_matter
        .as_ref()
        .map_or(0, |_| 3 + front_matter_values);
    let agent_file_nodes = agent_file.map_or(0, |_| 2 + front_matter_values);
    let mut tree = Tree::new(
        1 + agent_file_nodes + front_matter_nodes + 4 * sections.len() + 2 * targets.len(),
        Sym::inline("document"),
        Sym::from_str(label),
        NAMED_FLAG,
        (0, source.len() as u32),
    );
    tree.trim = true;

    let add_node = |tree: &mut Tree, parent, kind, sym, span| {
        tree.add(parent, kind, Sym::EMPTY, sym, NAMED_FLAG, span)
    };

    let append_front_matter_values = |tree: &mut Tree, parent, span| {
        let Some(block) = &document.front_matter else {
            return;
        };
        for (field, value) in FRONT_MATTER_FIELDS.iter().zip(&block.values) {
            if !value.is_empty() {
                let kind = tree.intern_str(&format!("__{}", field.column));
                let val_sym = tree.intern_str(value);
                add_node(tree, parent, kind, val_sym, span);
            }
        }
    };

    if let Some(agent_file) = agent_file {
        let span = (0, source.len() as u32);
        let kind = tree.intern_str(match agent_file {
            AgentFile::Instructions => "agent_instructions",
            AgentFile::Skill => "skill",
        });
        let root = tree.root;
        let id = add_node(&mut tree, root, kind, Sym::EMPTY, span);
        let name = tree.intern_str(agent_file.name(label, document.front_matter.as_ref()));
        add_node(&mut tree, id, Sym::inline("name"), name, span);
        append_front_matter_values(&mut tree, id, span);
    }

    if let Some(block) = &document.front_matter {
        let span = (block.start as u32, block.end as u32);
        let root = tree.root;
        let id = add_node(
            &mut tree,
            root,
            Sym::inline("front_matter"),
            Sym::EMPTY,
            span,
        );
        let name = tree.intern_str(FRONT_MATTER_NAME);
        add_node(&mut tree, id, Sym::inline("name"), name, span);
        add_node(&mut tree, id, Sym::inline("segment"), name, span);
        append_front_matter_values(&mut tree, id, span);
    }

    let mut ids = Vec::with_capacity(sections.len());
    for section in &sections {
        let parent = section.parent.map_or(tree.root, |index| ids[index]);
        let id = add_node(
            &mut tree,
            parent,
            Sym::inline("section"),
            Sym::EMPTY,
            (section.start as u32, section.end as u32),
        );
        let span = (section.start as u32, section.heading_end as u32);
        let name = tree.intern_str(&section.name);
        let segment = tree.intern_str(&section.segment);
        let anchor = tree.intern_str(&section.anchor);
        add_node(&mut tree, id, Sym::inline("heading"), name, span);
        add_node(&mut tree, id, Sym::inline("section_key"), segment, span);
        add_node(&mut tree, id, Sym::inline("__anchor"), anchor, span);
        ids.push(id);
    }
    for fence in fences(source) {
        let parent = sections
            .iter()
            .enumerate()
            .filter(|(_, s)| s.start <= fence.start && fence.end <= s.end)
            .max_by_key(|(_, s)| s.start)
            .map_or(tree.root, |(at, _)| ids[at]);
        let (start, end) = (fence.start as u32, fence.end as u32);
        let block = add_node(
            &mut tree,
            parent,
            Sym::inline("code_block"),
            Sym::EMPTY,
            (start, end),
        );
        let info = tree.intern_str(fence.info);
        add_node(
            &mut tree,
            block,
            Sym::inline("code_info"),
            info,
            (start, start),
        );
    }
    let end = source.len() as u32;
    for (section, target) in targets {
        let parent = section.map_or(tree.root, |index| ids[index]);
        let path_sym = tree.intern_str(&target.path);
        let link = add_node(
            &mut tree,
            parent,
            Sym::inline("__link"),
            path_sym,
            (end, end),
        );
        if let Some(anchor) = target.anchor {
            let anchor_sym = tree.intern_str(&anchor);
            add_node(
                &mut tree,
                link,
                Sym::inline("__anchor"),
                anchor_sym,
                (end, end),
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
