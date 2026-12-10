use clickhouse_client::ArrowClickHouseClient;
use ontology::Ontology;
use ontology::constants::{
    DEFAULT_PRIMARY_KEY, DELETED_COLUMN, TRAVERSAL_PATH_COLUMN, VERSION_COLUMN,
};
use orbit_utils::clickhouse::quote_sql_literal;

use crate::execute::{MigrationError, session_compatibility};
use crate::schema::{DictionaryCredentials, Engine, compatibility_clause};
use crate::version::table_prefix;

pub const ENABLED_NAMESPACES_TABLE: &str = "enabled_namespaces";
pub const PATH_VISIBILITY_DICT_NAME: &str = "gl_path_visibility_dict";

pub fn path_visibility_dict_name(version: u32) -> String {
    format!("{}{PATH_VISIBILITY_DICT_NAME}", table_prefix(version))
}

pub fn enabled_namespaces_table_sql(is_replicated: bool) -> String {
    let mut engine = Engine {
        name: "ReplacingMergeTree".into(),
        args: vec![VERSION_COLUMN.into()],
    };
    if is_replicated {
        engine = engine.replicated();
    }
    format!(
        "CREATE TABLE IF NOT EXISTS {ENABLED_NAMESPACES_TABLE} (\n\
         \x20   root_namespace_id Int64,\n\
         \x20   enabled Bool,\n\
         \x20   {VERSION_COLUMN} DateTime64(6, 'UTC') DEFAULT now64(6)\n\
         ) ENGINE = {}\n\
         ORDER BY root_namespace_id",
        engine.to_engine_sql()
    )
}

fn strip_version_prefix(table: &str) -> &str {
    let Some(rest) = table.strip_prefix('v') else {
        return table;
    };
    let Some((digits, tail)) = rest.split_once('_') else {
        return table;
    };
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        tail
    } else {
        table
    }
}

fn node_table_name(ontology: &Ontology, node_name: &str) -> Result<String, MigrationError> {
    ontology
        .get_node(node_name)
        .map(|node| strip_version_prefix(&node.destination_table).to_string())
        .ok_or_else(|| MigrationError::Ddl {
            entity_name: PATH_VISIBILITY_DICT_NAME.to_string(),
            reason: format!("missing {node_name} node in ontology"),
        })
}

pub fn path_visibility_dict_sql(
    ontology: &Ontology,
    credentials: &DictionaryCredentials,
    version: u32,
    compatibility: Option<&str>,
) -> Result<String, MigrationError> {
    let prefix = table_prefix(version);
    let dict_name = path_visibility_dict_name(version);
    let db = &credentials.database;
    let settings = compatibility_clause(compatibility);
    let group_table = node_table_name(ontology, "Group")?;
    let project_table = node_table_name(ontology, "Project")?;

    let disabled_roots_subquery = format!(
        "SELECT root_namespace_id \
         FROM `{db}`.{ENABLED_NAMESPACES_TABLE} \
         GROUP BY root_namespace_id \
         HAVING argMax(enabled, {VERSION_COLUMN}) = false"
    );

    let source_query = format!(
        "SELECT {TRAVERSAL_PATH_COLUMN}, capability_mask FROM (\
         SELECT {TRAVERSAL_PATH_COLUMN}, toUInt32(1) AS capability_mask \
         FROM `{db}`.`{prefix}{group_table}` \
         WHERE toInt64OrZero(splitByChar('/', {TRAVERSAL_PATH_COLUMN})[2]) NOT IN ({disabled_roots_subquery}) \
         GROUP BY {TRAVERSAL_PATH_COLUMN} \
         HAVING argMax({DELETED_COLUMN}, {VERSION_COLUMN}) = false \
         AND argMax(visibility_level, {VERSION_COLUMN}) IN ('internal', 'public') \
         UNION ALL \
         SELECT {TRAVERSAL_PATH_COLUMN}, toUInt32(6) AS capability_mask \
         FROM `{db}`.`{prefix}{project_table}` \
         WHERE toInt64OrZero(splitByChar('/', {TRAVERSAL_PATH_COLUMN})[2]) NOT IN ({disabled_roots_subquery}) \
         GROUP BY {TRAVERSAL_PATH_COLUMN} \
         HAVING argMax({DELETED_COLUMN}, {VERSION_COLUMN}) = false \
         AND argMax(visibility_level, {VERSION_COLUMN}) IN ('internal', 'public')\
         ){settings}"
    );

    let invalidate_query = format!(
        "SELECT concat(\
         toString((SELECT max({VERSION_COLUMN}) FROM `{db}`.`{prefix}{group_table}`)), '|', \
         toString((SELECT sum(cityHash64({DEFAULT_PRIMARY_KEY}, {VERSION_COLUMN})) FROM `{db}`.`{prefix}{group_table}`)), '|', \
         toString((SELECT max({VERSION_COLUMN}) FROM `{db}`.`{prefix}{project_table}`)), '|', \
         toString((SELECT sum(cityHash64({DEFAULT_PRIMARY_KEY}, {VERSION_COLUMN})) FROM `{db}`.`{prefix}{project_table}`)), '|', \
         toString((SELECT max({VERSION_COLUMN}) FROM `{db}`.{ENABLED_NAMESPACES_TABLE})), '|', \
         toString((SELECT sum(cityHash64(root_namespace_id, enabled, {VERSION_COLUMN})) FROM `{db}`.{ENABLED_NAMESPACES_TABLE}))\
         )"
    );

    let credentials_clause = match &credentials.password {
        Some(password) => format!(
            "USER {} PASSWORD {} ",
            quote_sql_literal(&credentials.user),
            quote_sql_literal(password)
        ),
        None => format!("USER {} ", quote_sql_literal(&credentials.user)),
    };

    Ok(format!(
        "CREATE OR REPLACE DICTIONARY {dict_name} (\n\
         \x20   {TRAVERSAL_PATH_COLUMN} String,\n\
         \x20   capability_mask UInt32\n\
         )\n\
         PRIMARY KEY {TRAVERSAL_PATH_COLUMN}\n\
         SOURCE(CLICKHOUSE({credentials_clause}QUERY $q${source_query}$q$ INVALIDATE_QUERY $iq${invalidate_query}$iq$))\n\
         LIFETIME(MIN 5 MAX 15)\n\
         LAYOUT(COMPLEX_KEY_HASHED())"
    ))
}

pub async fn ensure_enabled_namespaces_table(
    graph: &ArrowClickHouseClient,
) -> Result<(), MigrationError> {
    let ddl = enabled_namespaces_table_sql(graph.is_replicated());
    graph
        .execute(&ddl)
        .await
        .map_err(|error| MigrationError::Ddl {
            entity_name: ENABLED_NAMESPACES_TABLE.to_string(),
            reason: error.to_string(),
        })
}

pub async fn ensure_path_visibility_dictionary(
    graph: &ArrowClickHouseClient,
    ontology: &Ontology,
    credentials: &DictionaryCredentials,
    version: u32,
) -> Result<(), MigrationError> {
    let dict_name = path_visibility_dict_name(version);
    let ddl =
        path_visibility_dict_sql(ontology, credentials, version, session_compatibility(graph))?;
    orbit_log_fields::info!(
        safe(TABLE) = dict_name.as_str(),
        "ensuring path visibility dictionary"
    );
    graph
        .execute(&ddl)
        .await
        .map_err(|error| MigrationError::Ddl {
            entity_name: dict_name,
            reason: error.to_string(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enabled_namespaces_table_avoids_cleanup_deleted() {
        let sql = enabled_namespaces_table_sql(false);
        assert!(sql.contains("ENGINE = ReplacingMergeTree(_version)"));
        assert!(sql.contains("enabled Bool"));
        assert!(!sql.contains("_deleted"));
        assert!(!sql.contains("allow_experimental_replacing_merge_with_cleanup"));
    }

    #[test]
    fn enabled_namespaces_table_supports_replicated_engine() {
        let sql = enabled_namespaces_table_sql(true);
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
        let sql = path_visibility_dict_sql(&ontology, &creds, 139, Some("25.8")).unwrap();
        assert!(sql.contains("CREATE OR REPLACE DICTIONARY v139_gl_path_visibility_dict"));
        assert!(sql.contains("FROM `gkg`.`v139_gl_group`"));
        assert!(sql.contains("FROM `gkg`.`v139_gl_project`"));
        assert!(sql.contains("HAVING argMax(enabled, _version) = false"));
        assert!(sql.contains("INVALIDATE_QUERY"));
        assert!(sql.contains("sum(cityHash64(id, _version))"));
        assert!(sql.contains("sum(cityHash64(root_namespace_id, enabled, _version))"));
        assert!(sql.contains("LAYOUT(COMPLEX_KEY_HASHED())"));
        assert!(sql.contains("SETTINGS compatibility = '25.8'"));
    }
}
