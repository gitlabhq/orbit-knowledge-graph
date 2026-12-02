pub use ontology::constants::{GL_TABLE_PREFIX, TRAVERSAL_PATH_COLUMN};

const PER_NODE_SUFFIXES: [&str; 4] = ["pk", "id", "type", "tp"];

const fn takes_per_node_suffix(name: &str) -> bool {
    let mut index = 0;
    while index < PER_NODE_SUFFIXES.len() {
        if ends_with_word(name.as_bytes(), PER_NODE_SUFFIXES[index].as_bytes()) {
            return true;
        }
        index += 1;
    }
    false
}

const fn ends_with_word(name: &[u8], word: &[u8]) -> bool {
    if name.len() < word.len() {
        return false;
    }
    let start = name.len() - word.len();
    if start > 0 && name[start - 1] != b'_' {
        return false;
    }
    let mut index = 0;
    while index < word.len() {
        if name[start + index] != word[index] {
            return false;
        }
        index += 1;
    }
    true
}

pub fn internal_column_prefix() -> &'static str {
    use std::sync::OnceLock;
    static PREFIX: OnceLock<String> = OnceLock::new();
    PREFIX.get_or_init(|| {
        ontology::Ontology::load_embedded()
            .expect("embedded ontology must load")
            .internal_column_prefix()
            .to_string()
    })
}

macro_rules! internal_name {
    ($vis:vis $fn_name:ident, $suffix:literal) => {
        const _: () = assert!(
            !takes_per_node_suffix($suffix),
            concat!("internal name ", $suffix, " ends in a per-node suffix")
        );
        $vis fn $fn_name() -> &'static str {
            static V: std::sync::OnceLock<String> = std::sync::OnceLock::new();
            V.get_or_init(|| format!("{}{}", internal_column_prefix(), $suffix))
        }
    };
}

internal_name!(pub path_column, "path");
internal_name!(pub edge_kinds_column, "edge_kinds");
internal_name!(pub neighbor_node_column, "neighbor_node");
internal_name!(pub neighbor_kind_column, "neighbor_kind");
internal_name!(pub relationship_kind_column, "relationship_kind");
internal_name!(pub neighbor_is_outgoing_column, "neighbor_is_outgoing");
internal_name!(pub neighbor_traversal_path_column, "neighbor_traversal_path");
internal_name!(pub hydration_node_alias, "hydrate");

internal_name!(pub(crate) depth_column, "depth");
internal_name!(pub(crate) path_nodes_column, "path_nodes");
internal_name!(pub(crate) frontier_edge_kinds_column, "frontier_edge_kinds");
internal_name!(pub(crate) anchor_node_column, "anchor_node");
internal_name!(pub(crate) end_node_column, "end_node");
internal_name!(pub(crate) end_kind_column, "end_kind");
internal_name!(pub(crate) path_start_column, "path_start");
internal_name!(pub(crate) path_end_column, "path_end");
internal_name!(pub(crate) forward_cte, "forward");
internal_name!(pub(crate) backward_cte, "backward");
internal_name!(pub(crate) paths_alias, "paths");
internal_name!(pub(crate) path_scope_cte, "path_scope");
internal_name!(pub(crate) path_scope_start_alias, "path_scope_start");
internal_name!(pub(crate) path_scope_end_alias, "path_scope_end");
internal_name!(pub(crate) neighbor_edge_alias, "neighbor_edge");
internal_name!(pub(crate) center_rows_cte, "center_rows");
internal_name!(pub(crate) scope_lookup_alias, "scope");
internal_name!(pub(crate) id_source_alias, "id_source");

pub fn primary_key_column(alias: &str) -> String {
    format!("{}{alias}_pk", internal_column_prefix())
}

pub fn redaction_id_column(alias: &str) -> String {
    format!("{}{alias}_id", internal_column_prefix())
}

pub(crate) fn redaction_type_column(alias: &str) -> String {
    format!("{}{alias}_type", internal_column_prefix())
}

pub fn traversal_path_column(alias: &str) -> String {
    format!("{}{alias}_tp", internal_column_prefix())
}

pub(crate) fn edge_relation_alias(index: usize) -> String {
    format!("{}edge_{index}", internal_column_prefix())
}

pub(crate) fn edge_column_prefix(index: usize, variable_length: bool) -> String {
    let hop = if variable_length { "hop_" } else { "" };
    format!("{}{hop}e{index}_", internal_column_prefix())
}

pub(crate) fn hop_alias(depth: u32) -> String {
    format!("{}e{depth}", internal_column_prefix())
}

pub(crate) fn reached_depth_alias(depth: u32) -> String {
    format!("{}depth_{depth}", internal_column_prefix())
}

pub(crate) fn node_filter_cte(alias: &str) -> String {
    format!("{}nf_{alias}", internal_column_prefix())
}

pub(crate) fn union_arm_alias(alias: &str) -> String {
    format!("{alias}_arm")
}

pub const MAX_DYNAMIC_HYDRATION_RESULTS: usize = 1000;

pub const EDGE_KIND_SUFFIX: &str = "kind";
pub const EDGE_SRC_SUFFIX: &str = "src";
pub const EDGE_SRC_KIND_SUFFIX: &str = "src_kind";
pub const EDGE_DST_SUFFIX: &str = "dst";
pub const EDGE_DST_KIND_SUFFIX: &str = "dst_kind";
pub const EDGE_PATH_NODES_SUFFIX: &str = "path_nodes";

const _: () = {
    let suffixes = [
        EDGE_KIND_SUFFIX,
        EDGE_SRC_SUFFIX,
        EDGE_SRC_KIND_SUFFIX,
        EDGE_DST_SUFFIX,
        EDGE_DST_KIND_SUFFIX,
        EDGE_PATH_NODES_SUFFIX,
    ];
    let mut index = 0;
    while index < suffixes.len() {
        assert!(
            !takes_per_node_suffix(suffixes[index]),
            "edge column suffix ends in a per-node suffix"
        );
        index += 1;
    }
};
