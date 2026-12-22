use tree_vm_next::base::symbols::Sym;
use tree_vm_next::tree::{Node, Tree};

pub struct TsSymbols {
    pub kinds: Vec<(Sym, &'static str)>,
    pub fields: Vec<(Sym, &'static str)>,
    pub error_root: Sym,
}

impl TsSymbols {
    pub fn new(ts_lang: &tree_sitter::Language) -> Self {
        let kinds = (0..ts_lang.node_kind_count() as u16)
            .map(|id| {
                ts_lang
                    .node_kind_for_id(id)
                    .map_or((Sym::EMPTY, ""), |name| (Sym::from_str(name), name))
            })
            .collect();
        let fields = std::iter::once((Sym::EMPTY, ""))
            .chain((1..=ts_lang.field_count() as u16).map(|id| {
                ts_lang
                    .field_name_for_id(id)
                    .map_or((Sym::EMPTY, ""), |name| (Sym::from_str(name), name))
            }))
            .collect();
        Self {
            kinds,
            fields,
            error_root: Sym::inline("__source_file"),
        }
    }
}

use crate::frontend::ParseLimits;

pub fn parse(
    ts_lang: &tree_sitter::Language,
    ts_syms: &TsSymbols,
    source: &str,
    rel_path: &str,
    limits: ParseLimits,
) -> Option<(Tree, bool)> {
    let ParseLimits {
        max_depth,
        timeout_ms,
    } = limits;
    if timeout_ms == Some(0) {
        return None;
    }
    let mut parser = tree_sitter::Parser::new();
    parser.set_language(ts_lang).ok()?;
    let ts_tree = if let Some(ms) = timeout_ms {
        let deadline =
            cpu_time::ThreadTime::now().as_duration() + std::time::Duration::from_millis(ms);
        let mut progress = |_: &tree_sitter::ParseState| {
            if cpu_time::ThreadTime::now().as_duration() >= deadline {
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            }
        };
        let opts = tree_sitter::ParseOptions::new().progress_callback(&mut progress);
        parser.parse_with_options(
            &mut |byte, _| source.as_bytes().get(byte..).unwrap_or(&[]),
            None,
            Some(opts),
        )?
    } else {
        parser.parse(source, None)?
    };
    let kinds = &ts_syms.kinds;
    let fields = &ts_syms.fields;
    let ts_root = ts_tree.root_node();
    let (root_kind, root_kind_name) = if ts_root.is_error() {
        (ts_syms.error_root, "__source_file")
    } else {
        kinds
            .get(ts_root.kind_id() as usize)
            .copied()
            .unwrap_or((Sym::EMPTY, ""))
    };
    let root_text = if !rel_path.is_empty() {
        rel_path
    } else if ts_root.is_named() {
        &source[ts_root.start_byte()..ts_root.end_byte()]
    } else {
        ""
    };
    let root_sym = Sym::from_str(root_text);
    let mut tree = Tree::new(
        ts_root.descendant_count(),
        root_kind,
        root_sym,
        ts_root.is_named() as u32,
        (ts_root.start_byte() as u32, ts_root.end_byte() as u32),
    );
    tree.record_long(root_kind, root_kind_name);
    tree.record_long(root_sym, root_text);

    let mut kind_slots = vec![u16::MAX; kinds.len()];
    let mut field_slots = vec![u16::MAX; fields.len()];
    if !ts_root.is_error()
        && let Some(slot) = kind_slots.get_mut(ts_root.kind_id() as usize)
    {
        *slot = tree.nodes[tree.root as usize].kind;
    }

    let mut cursor = ts_root.walk();
    let mut stack: Vec<(Option<u32>, u16, usize)> = vec![(Some(tree.root), ts_root.kind_id(), 1)];
    let mut truncated = false;
    if cursor.goto_first_child() {
        'walk: loop {
            let node = cursor.node();
            let (parent, parent_kind, parent_depth) = *stack.last().expect("parent");
            let id = parent.map(|parent_id| {
                let kind_id = node.kind_id() as usize;
                let kind = match kind_slots.get(kind_id).copied() {
                    Some(u16::MAX) => {
                        let (sym, name) = kinds[kind_id];
                        let slot = tree.intern_vocab_named(sym, name);
                        kind_slots[kind_id] = slot;
                        slot
                    }
                    Some(slot) => slot,
                    None => 0,
                };
                let field = cursor.field_id().map_or(0, |f| {
                    let field_id = f.get() as usize;
                    match field_slots.get(field_id).copied() {
                        Some(u16::MAX) => {
                            let (sym, name) = fields[field_id];
                            let slot = tree.intern_vocab_named(sym, name);
                            field_slots[field_id] = slot;
                            slot
                        }
                        Some(slot) => slot,
                        None => 0,
                    }
                });
                tree.add_raw(
                    parent_id,
                    Node {
                        kind,
                        field,
                        sym: 0,
                        flags: node.is_named() as u32,
                        ..Default::default()
                    },
                    (node.start_byte() as u32, node.end_byte() as u32),
                )
            });
            let chained = node.kind_id() == parent_kind && cursor.field_name() == Some("left");
            if cursor.goto_first_child() {
                let depth = parent_depth + usize::from(!chained);
                let kept = max_depth == 0 || depth <= max_depth;
                if !kept {
                    truncated = true;
                }
                stack.push((id.filter(|_| kept), node.kind_id(), depth));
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
    Some((tree, truncated))
}
