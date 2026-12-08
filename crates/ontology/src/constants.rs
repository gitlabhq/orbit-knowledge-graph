use const_format::concatcp;

pub const DEFAULT_PRIMARY_KEY: &str = "id";

pub const NODE_RESERVED_COLUMNS: &[&str] = &["id"];

pub const EDGE_RESERVED_COLUMNS: &[&str] = &[
    TRAVERSAL_PATH_COLUMN,
    RELATIONSHIP_KIND_COLUMN,
    SOURCE_ID_COLUMN,
    SOURCE_KIND_COLUMN,
    TARGET_ID_COLUMN,
    TARGET_KIND_COLUMN,
];

pub const RELATIONSHIP_KIND_COLUMN: &str = "relationship_kind";

pub const SOURCE_ID_COLUMN: &str = "source_id";

pub const SOURCE_KIND_COLUMN: &str = "source_kind";

pub const TARGET_ID_COLUMN: &str = "target_id";

pub const TARGET_KIND_COLUMN: &str = "target_kind";

pub const SOURCE_TAGS_COLUMN: &str = "source_tags";

pub const TARGET_TAGS_COLUMN: &str = "target_tags";

pub const EDGE_SOURCE_TABLE_COLUMN: &str = "source_table";

pub const EDGE_ORIGIN_ID_COLUMN: &str = "origin_id";

pub const EDGE_ORIGIN_SUB_ID_COLUMN: &str = "origin_sub_id";

pub const EDGE_ORIGIN_COLUMNS: &[&str] = &[
    EDGE_SOURCE_TABLE_COLUMN,
    EDGE_ORIGIN_ID_COLUMN,
    EDGE_ORIGIN_SUB_ID_COLUMN,
];

pub const TEXT_INDEX_TYPE: &str = "text";

pub const GL_TABLE_PREFIX: &str = "gl_";

pub const EDGE_TABLE: &str = concatcp!(GL_TABLE_PREFIX, "edge");

pub const VERSION_COLUMN: &str = "_version";

pub const DELETED_COLUMN: &str = "_deleted";

pub const TRAVERSAL_PATH_COLUMN: &str = "traversal_path";

use std::sync::LazyLock;

static EMBEDDED_ONTOLOGY: LazyLock<crate::Ontology> =
    LazyLock::new(|| crate::Ontology::load_embedded().expect("embedded ontology must be valid"));

pub fn siphon_version_column() -> &'static str {
    &EMBEDDED_ONTOLOGY.etl_settings.version
}

pub fn siphon_watermark_column() -> &'static str {
    &EMBEDDED_ONTOLOGY.etl_settings.watermark
}

pub fn siphon_deleted_column() -> &'static str {
    &EMBEDDED_ONTOLOGY.etl_settings.deleted
}

pub fn validate_ontology_constants(ontology: &crate::Ontology) {
    assert_eq!(
        ontology.table_prefix(),
        GL_TABLE_PREFIX,
        "GL_TABLE_PREFIX const (\"{GL_TABLE_PREFIX}\") doesn't match \
         embedded ontology (\"{}\") — update the const in constants.rs",
        ontology.table_prefix(),
    );

    assert_eq!(
        EDGE_TABLE,
        ontology.edge_table(),
        "EDGE_TABLE const (\"{EDGE_TABLE}\") doesn't match \
         embedded ontology (\"{}\") — update the const in constants.rs",
        ontology.edge_table(),
    );

    let edge_cols: Vec<&str> = ontology
        .edge_columns()
        .iter()
        .map(|col| col.name.as_str())
        .collect();
    assert!(
        edge_cols.len() >= EDGE_RESERVED_COLUMNS.len()
            && &edge_cols[..EDGE_RESERVED_COLUMNS.len()] == EDGE_RESERVED_COLUMNS,
        "edge_columns prefix {:?} doesn't match EDGE_RESERVED_COLUMNS {:?} — update YAML or constants.rs",
        edge_cols,
        EDGE_RESERVED_COLUMNS,
    );
    for extra in &edge_cols[EDGE_RESERVED_COLUMNS.len()..] {
        assert!(
            EDGE_ORIGIN_COLUMNS.contains(extra),
            "unexpected extra edge column \"{extra}\" in default edge table — allowed: {EDGE_ORIGIN_COLUMNS:?}",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ontology_constants_match_yaml() {
        let ontology = crate::Ontology::load_embedded().expect("embedded ontology must be valid");
        validate_ontology_constants(&ontology);
    }
}
