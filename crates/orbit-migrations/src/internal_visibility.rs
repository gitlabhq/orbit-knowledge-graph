use clickhouse_client::ArrowClickHouseClient;
use ontology::Ontology;

use crate::execute::{MigrationError, create_unversioned_definition, replace_dictionary};
use crate::schema::{DictionaryCredentials, GraphSchema};
use crate::version::table_prefix;

pub const ENABLED_NAMESPACES_TABLE: &str = "enabled_namespaces";
pub const PATH_VISIBILITY_DICT_NAME: &str = "gl_path_visibility_dict";

pub fn path_visibility_dict_name(version: u32) -> String {
    format!("{}{PATH_VISIBILITY_DICT_NAME}", table_prefix(version))
}

pub fn enabled_namespaces_table_sql(
    ontology: &Ontology,
    is_replicated: bool,
) -> Result<String, MigrationError> {
    let schema = GraphSchema::from_ontology_replicated(ontology, is_replicated)?;
    schema
        .unversioned_definitions
        .into_iter()
        .find(|definition| definition.name == ENABLED_NAMESPACES_TABLE)
        .map(|definition| definition.create_statement)
        .ok_or_else(|| MigrationError::Ddl {
            entity_name: ENABLED_NAMESPACES_TABLE.to_string(),
            reason: format!("missing {ENABLED_NAMESPACES_TABLE} auxiliary table in ontology"),
        })
}

pub fn path_visibility_dict_sql(
    ontology: &Ontology,
    credentials: &DictionaryCredentials,
    version: u32,
    compatibility: Option<&str>,
) -> Result<String, MigrationError> {
    let schema = GraphSchema::from_ontology(ontology)?;
    let dictionary = schema
        .dictionaries
        .iter()
        .find(|dictionary| {
            crate::schema::translate::strip_version_prefix(&dictionary.name)
                == PATH_VISIBILITY_DICT_NAME
        })
        .ok_or_else(|| MigrationError::Ddl {
            entity_name: PATH_VISIBILITY_DICT_NAME.to_string(),
            reason: format!("missing {PATH_VISIBILITY_DICT_NAME} auxiliary dictionary in ontology"),
        })?;
    Ok(dictionary.render_create_sql(
        ontology,
        credentials,
        version,
        &table_prefix(version),
        compatibility,
        true,
    )?)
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

    #[test]
    fn enabled_namespaces_table_avoids_cleanup_deleted() {
        let ontology = Ontology::load_embedded().expect("embedded ontology must load");
        let sql = enabled_namespaces_table_sql(&ontology, false).unwrap();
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
        let sql = enabled_namespaces_table_sql(&ontology, true).unwrap();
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
        let sql = path_visibility_dict_sql(&ontology, &creds, 140, Some("25.8")).unwrap();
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
        let prefixed_sql =
            path_visibility_dict_sql(&prefixed_ontology, &creds, 140, Some("25.8")).unwrap();
        assert_eq!(prefixed_sql, sql);
    }
}
