use clickhouse_client::ArrowClickHouseClient;
use ontology::Ontology;

use crate::execute::{MigrationError, create_unversioned_definition, replace_dictionary};
use crate::schema::DictionaryCredentials;
use crate::version::table_prefix;

pub const ENABLED_NAMESPACES_TABLE: &str = "enabled_namespaces";
pub const PATH_VISIBILITY_DICT_NAME: &str = "gl_path_visibility_dict";

pub fn path_visibility_dict_name(version: u32) -> String {
    format!("{}{PATH_VISIBILITY_DICT_NAME}", table_prefix(version))
}

pub async fn ensure_enabled_namespaces_table(
    graph: &ArrowClickHouseClient,
    ontology: &Ontology,
) -> Result<(), MigrationError> {
    create_unversioned_definition(graph, ontology, ENABLED_NAMESPACES_TABLE).await
}

pub async fn ensure_path_visibility_dictionary(
    graph: &ArrowClickHouseClient,
    ontology: &Ontology,
    credentials: &DictionaryCredentials,
    version: u32,
) -> Result<(), MigrationError> {
    replace_dictionary(
        graph,
        ontology,
        credentials,
        version,
        PATH_VISIBILITY_DICT_NAME,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execute::render_dictionary_sql;
    use crate::schema::GraphSchema;

    fn enabled_namespaces_table_sql(ontology: &Ontology, is_replicated: bool) -> String {
        GraphSchema::from_ontology_replicated(ontology, is_replicated)
            .unwrap()
            .unversioned_definitions
            .into_iter()
            .find(|definition| definition.name == ENABLED_NAMESPACES_TABLE)
            .unwrap()
            .create_statement
    }

    #[test]
    fn enabled_namespaces_table_avoids_cleanup_deleted() {
        let ontology = Ontology::load_embedded().expect("embedded ontology must load");
        let sql = enabled_namespaces_table_sql(&ontology, false);
        assert!(sql.contains("ENGINE = ReplacingMergeTree(_version)"));
        assert!(sql.contains("enabled Bool"));
        assert!(sql.contains("_version DateTime64(6, 'UTC') DEFAULT now64(6)"));
        assert!(sql.contains("ORDER BY (root_namespace_id)"));
        assert!(!sql.contains("_deleted"));
        assert!(!sql.contains("allow_experimental_replacing_merge_with_cleanup"));
    }

    #[test]
    fn enabled_namespaces_table_supports_replicated_engine() {
        let ontology = Ontology::load_embedded().expect("embedded ontology must load");
        let sql = enabled_namespaces_table_sql(&ontology, true);
        assert!(sql.contains("ENGINE = ReplicatedReplacingMergeTree(_version)"));
    }

    #[test]
    fn path_visibility_dict_prefixes_version_and_uses_enabled_flag() {
        let ontology = Ontology::load_embedded().expect("embedded ontology must load");
        let creds = DictionaryCredentials {
            database: "gkg".into(),
            user: "default".into(),
            password: Some("secret".into()),
        };
        let sql = render_dictionary_sql(
            &ontology,
            &creds,
            140,
            Some("25.8"),
            PATH_VISIBILITY_DICT_NAME,
            true,
        )
        .unwrap();
        assert!(sql.contains("CREATE OR REPLACE DICTIONARY v140_gl_path_visibility_dict"));
        assert!(sql.contains("FROM `gkg`.`v140_gl_group`"));
        assert!(sql.contains("FROM `gkg`.`v140_gl_project`"));
        assert!(sql.contains("HAVING argMax(enabled, _version) = false"));
        assert!(sql.contains("INVALIDATE_QUERY"));
        assert!(sql.contains("sum(cityHash64(id, _version))"));
        assert!(sql.contains("sum(cityHash64(root_namespace_id, enabled, _version))"));
        assert!(sql.contains("LAYOUT(COMPLEX_KEY_HASHED())"));
        assert!(sql.contains("SETTINGS compatibility = '25.8'"));

        let prefixed_ontology = ontology.with_schema_version_prefix("v140_");
        let prefixed_sql = render_dictionary_sql(
            &prefixed_ontology,
            &creds,
            140,
            Some("25.8"),
            PATH_VISIBILITY_DICT_NAME,
            true,
        )
        .unwrap();
        assert_eq!(prefixed_sql, sql);
    }
}
