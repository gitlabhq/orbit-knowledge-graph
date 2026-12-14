use tree_vm_next::base::symbols::SymbolTable;
use tree_vm_next::tree::{NodeSpec, Tree};

pub struct TsSymbols {
    pub kinds: Vec<u32>,
    pub fields: Vec<u32>,
    pub error_root: u32,
}

impl TsSymbols {
    pub fn new(ts_lang: &tree_sitter::Language, symbols: &SymbolTable) -> Self {
        let kinds = (0..ts_lang.node_kind_count() as u16)
            .map(|id| {
                ts_lang
                    .node_kind_for_id(id)
                    .map_or(0, |name| symbols.intern(name))
            })
            .collect();
        let fields = std::iter::once(0)
            .chain((1..=ts_lang.field_count() as u16).map(|id| {
                ts_lang
                    .field_name_for_id(id)
                    .map_or(0, |name| symbols.intern(name))
            }))
            .collect();
        Self {
            kinds,
            fields,
            error_root: symbols.intern("__source_file"),
        }
    }
}

pub fn parse(
    ts_lang: &tree_sitter::Language,
    ts_syms: &TsSymbols,
    source: &str,
    rel_path: &str,
    symbols: &SymbolTable,
    max_depth: usize,
) -> Option<Tree> {
    let mut parser = tree_sitter::Parser::new();
    parser.set_language(ts_lang).ok()?;
    let ts_tree = parser.parse(source, None)?;
    let kinds = &ts_syms.kinds;
    let fields = &ts_syms.fields;
    let ts_root = ts_tree.root_node();
    let root_kind = if ts_root.is_error() {
        ts_syms.error_root
    } else {
        kinds.get(ts_root.kind_id() as usize).copied().unwrap_or(0)
    };
    let root_sym = if !rel_path.is_empty() {
        symbols.intern(rel_path)
    } else if ts_root.is_named() {
        symbols.intern(&source[ts_root.start_byte()..ts_root.end_byte()])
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
    let mut stack: Vec<(Option<u32>, u16, usize)> = vec![(Some(tree.root), ts_root.kind_id(), 1)];
    if cursor.goto_first_child() {
        'walk: loop {
            let node = cursor.node();
            let (parent, parent_kind, parent_depth) = *stack.last().expect("parent");
            let id = parent.map(|parent_id| {
                let kind = kinds.get(node.kind_id() as usize).copied().unwrap_or(0);
                let field = cursor
                    .field_id()
                    .map_or(0, |f| fields.get(f.get() as usize).copied().unwrap_or(0));
                tree.add(
                    parent_id,
                    NodeSpec {
                        kind,
                        field,
                        sym: 0,
                        start: node.start_byte() as u32,
                        end: node.end_byte() as u32,
                        flags: node.is_named() as u32,
                    },
                )
            });
            let chained = node.kind_id() == parent_kind && cursor.field_name() == Some("left");
            if cursor.goto_first_child() {
                let depth = parent_depth + usize::from(!chained);
                let kept = max_depth == 0 || depth <= max_depth;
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
    Some(tree)
}
