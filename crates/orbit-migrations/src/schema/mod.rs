pub(crate) mod translate;

use ontology::Ontology;
use ontology::constants::{DELETED_COLUMN, VERSION_COLUMN};
use orbit_utils::clickhouse::quote_sql_literal;
use query_data_model::DataModelError;

pub use translate::render_refreshable_view_select;

#[derive(Debug)]
pub struct GraphSchema {
    pub storage: query_data_model::Relational<
        query_data_model::implementations::clickhouse::layout::ClickHouse,
    >,
    pub tables: Vec<Table>,
    pub views: Vec<View>,
    pub dictionaries: Vec<Dictionary>,
    pub refreshable_views: Vec<RefreshableView>,
    pub unversioned_definitions: Vec<UnversionedDefinition>,
}

#[derive(Debug, Clone)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    pub indexes: Vec<Index>,
    pub projections: Vec<Projection>,
    pub engine: Engine,
    pub partition_by: Vec<String>,
    pub order_by: Vec<String>,
    pub primary_key: Option<Vec<String>>,
    pub settings: Vec<(String, String)>,
    pub ttl: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub column_type: String,
    pub default: Option<String>,
    pub codec: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct Index {
    pub name: String,
    pub column: String,
    pub lowercase: bool,
    pub index_type: String,
    pub granularity: u32,
}

impl Index {
    pub fn expression(&self) -> String {
        let column = quote_identifier(&self.column);
        if self.lowercase {
            format!("lower({column})")
        } else {
            column
        }
    }
}

#[derive(Debug, Clone)]
pub enum Projection {
    Reorder {
        name: String,
        order_by: Vec<String>,
    },
    Lightweight {
        name: String,
        order_by: Vec<String>,
    },
    Aggregate {
        name: String,
        select: Vec<String>,
        group_by: Vec<String>,
    },
}

#[derive(Debug, Clone)]
pub struct Engine {
    pub name: String,
    pub args: Vec<String>,
}

impl Engine {
    pub fn replacing_merge_tree() -> Self {
        Self {
            name: "ReplacingMergeTree".into(),
            args: vec![VERSION_COLUMN.into(), DELETED_COLUMN.into()],
        }
    }

    pub fn replacing_merge_tree_version_only() -> Self {
        Self {
            name: "ReplacingMergeTree".into(),
            args: vec![VERSION_COLUMN.into()],
        }
    }
}

#[derive(Debug, Clone)]
pub struct View {
    pub name: String,
    pub to_table: Option<String>,
    pub select_query: String,
    pub engine: Option<Engine>,
    pub order_by: Vec<String>,
    pub populate: bool,
    pub versioned: bool,
}

#[derive(Debug, Clone)]
pub enum DictionarySource {
    Table(String),
    Query {
        query_template: String,
        invalidate_query_template: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct Dictionary {
    pub name: String,
    pub source: DictionarySource,
    pub key: String,
    pub attributes: Vec<Column>,
    pub layout_kind: String,
    pub layout_size_in_cells: Option<u64>,
    pub lifetime_min: u32,
    pub lifetime_max: u32,
}

impl Dictionary {
    pub fn is_query_backed(&self) -> bool {
        matches!(self.source, DictionarySource::Query { .. })
    }

    pub fn with_schema_version_prefix(mut self, prefix: &str) -> Self {
        let base_name = ontology::strip_schema_version_prefix(&self.name);
        self.name = format!("{prefix}{base_name}");
        if let DictionarySource::Table(ref mut source_table) = self.source {
            let base_table = ontology::strip_schema_version_prefix(source_table);
            *source_table = format!("{prefix}{base_table}");
        }
        self
    }

    pub fn source_table(&self) -> Option<&str> {
        match &self.source {
            DictionarySource::Table(table) => Some(table.as_str()),
            DictionarySource::Query { .. } => None,
        }
    }
}

/// ClickHouse runs dictionary loads and view refreshes without the client's session settings,
/// so their SQL repeats the session's `compatibility`.
pub fn compatibility_clause(compatibility: Option<&str>) -> String {
    match compatibility {
        Some(version) => format!(" SETTINGS compatibility = {}", quote_sql_literal(version)),
        None => String::new(),
    }
}

#[derive(Clone, Debug)]
pub struct DictionaryCredentials {
    pub database: String,
    pub user: String,
    pub password: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RefreshableView {
    pub name: String,
    pub select_query: String,
    pub append_to: String,
    pub refresh: String,
    pub versioned: bool,
}

#[derive(Debug, Clone)]
pub struct UnversionedDefinition {
    pub entity_type: String,
    pub name: String,
    pub create_statement: String,
}

impl GraphSchema {
    pub fn from_ontology(ontology: &Ontology) -> Result<Self, DataModelError> {
        Self::from_ontology_replicated(ontology, false)
    }

    pub fn from_ontology_replicated(
        ontology: &Ontology,
        replicated: bool,
    ) -> Result<Self, DataModelError> {
        let storage = query_data_model::Relational::<
            query_data_model::implementations::clickhouse::layout::ClickHouse,
        >::derive(ontology)?;
        let mut tables = translate::build_all_tables(&storage);
        let mut views = translate::build_views(&storage)?;
        if replicated {
            for table in &mut tables {
                table.engine = table.engine.clone().replicated();
            }
            for view in &mut views {
                view.engine = view.engine.take().map(Engine::replicated);
            }
        }
        let all_table_names = storage.table_names().map(String::from).collect::<Vec<_>>();

        Ok(Self {
            views,
            dictionaries: translate::build_dictionaries(&storage),
            refreshable_views: translate::build_refreshable_views(&storage),
            unversioned_definitions: translate::build_unversioned_definitions(
                &storage,
                &all_table_names,
                replicated,
            )?,
            tables,
            storage,
        })
    }

    pub fn table_names(&self) -> Vec<&str> {
        self.tables
            .iter()
            .map(|table| table.name.as_str())
            .collect()
    }

    pub fn prefixed_table_names(&self, prefix: &str) -> Vec<String> {
        self.tables
            .iter()
            .map(|table| format!("{prefix}{}", table.name))
            .collect()
    }

    pub fn entity_base_names(&self) -> std::collections::HashSet<String> {
        let mut names = std::collections::HashSet::new();
        for table in &self.tables {
            names.insert(table.name.clone());
        }
        for view in &self.views {
            names.insert(view.name.clone());
        }
        for dictionary in &self.dictionaries {
            names.insert(dictionary.name.clone());
        }
        names
    }
}

const RESERVED_WORDS: &[&str] = &[
    "when", "order", "table", "database", "select", "from", "where", "group", "having", "limit",
];

impl Table {
    pub fn to_create_sql(&self, table_name_prefix: &str) -> String {
        let prefixed_name = format!("{table_name_prefix}{}", self.name);
        let mut clauses = Vec::new();

        let mut body: Vec<String> = self
            .columns
            .iter()
            .map(|column| column.to_definition_sql())
            .collect();

        for index in &self.indexes {
            body.push(format!(
                "    INDEX {} {} TYPE {} GRANULARITY {}",
                quote_identifier(&index.name),
                index.expression(),
                index.index_type,
                index.granularity,
            ));
        }

        for projection in &self.projections {
            body.push(projection.to_definition_sql());
        }

        clauses.push(format!(
            "CREATE TABLE IF NOT EXISTS {prefixed_name} (\n{}\n) ENGINE = {}",
            body.join(",\n"),
            self.engine.to_engine_sql(),
        ));

        if !self.partition_by.is_empty() {
            clauses.push(format!("PARTITION BY ({})", self.partition_by.join(", ")));
        }

        if self.order_by.is_empty() {
            if self.engine.name.contains("MergeTree") {
                clauses.push("ORDER BY tuple()".into());
            }
        } else {
            let order_by = format!("ORDER BY ({})", self.order_by.join(", "));
            match &self.primary_key {
                Some(primary_key) if primary_key == &self.order_by => {
                    clauses.push(format!(
                        "{order_by} PRIMARY KEY ({})",
                        primary_key.join(", ")
                    ));
                }
                Some(primary_key) => {
                    clauses.push(order_by);
                    clauses.push(format!("PRIMARY KEY ({})", primary_key.join(", ")));
                }
                None => clauses.push(order_by),
            }
        }

        if let Some(ttl) = &self.ttl {
            clauses.push(format!("TTL {ttl}"));
        }

        if !self.settings.is_empty() {
            let rendered: Vec<String> = self
                .settings
                .iter()
                .map(|(key, value)| format!("{key} = {value}"))
                .collect();
            clauses.push(format!("SETTINGS {}", rendered.join(", ")));
        }

        clauses.join("\n")
    }
}

impl Column {
    pub(crate) fn to_definition_sql(&self) -> String {
        let mut fragments = vec![format!(
            "    {} {}",
            quote_identifier(&self.name),
            self.column_type,
        )];
        if let Some(default) = &self.default {
            fragments.push(format!("DEFAULT {default}"));
        }
        if let Some(codecs) = &self.codec {
            fragments.push(format!("CODEC({})", codecs.join(", ")));
        }
        fragments.join(" ")
    }
}

impl Projection {
    fn to_definition_sql(&self) -> String {
        match self {
            Self::Reorder { name, order_by } | Self::Lightweight { name, order_by } => {
                let select_expr = if matches!(self, Self::Reorder { .. }) {
                    "*"
                } else {
                    "_part_offset"
                };
                let order = format_order_by(order_by);
                format!("    PROJECTION {name} (SELECT {select_expr} ORDER BY {order})")
            }
            Self::Aggregate {
                name,
                select,
                group_by,
            } => format!(
                "    PROJECTION {name} (\n      SELECT {}\n      GROUP BY {}\n    )",
                select.join(", "),
                group_by.join(", ")
            ),
        }
    }
}

impl Engine {
    pub fn replicated(mut self) -> Self {
        if self.name.ends_with("MergeTree")
            && !self.name.starts_with("Replicated")
            && !self.name.starts_with("Shared")
        {
            self.name.insert_str(0, "Replicated");
        }
        self
    }

    pub(crate) fn to_engine_sql(&self) -> String {
        if self.args.is_empty() {
            self.name.clone()
        } else {
            format!("{}({})", self.name, self.args.join(", "))
        }
    }
}

impl View {
    pub fn with_schema_version_prefix(mut self, prefix: &str, known_tables: &[String]) -> Self {
        self.name = format!("{prefix}{}", self.name);
        if let Some(ref mut to) = self.to_table {
            *to = format!("{prefix}{to}");
        }
        for table in known_tables {
            let placeholder = format!("{{{table}}}");
            let replacement = format!("{prefix}{table}");
            self.select_query = self.select_query.replace(&placeholder, &replacement);
        }
        self
    }

    pub fn to_create_sql(&self) -> Result<String, DataModelError> {
        let mut header = format!("CREATE MATERIALIZED VIEW IF NOT EXISTS {}", self.name);

        if let Some(ref to_table) = self.to_table {
            header.push_str(&format!("\nTO {to_table}"));
        } else {
            let engine = self.engine.as_ref().ok_or_else(|| {
                DataModelError::Invalid(format!(
                    "materialized view '{}' uses implicit storage but has no engine",
                    self.name
                ))
            })?;
            header.push_str(&format!("\nENGINE = {}", engine.to_engine_sql()));
            if !self.order_by.is_empty() {
                header.push_str(&format!("\nORDER BY ({})", self.order_by.join(", ")));
            }
        }

        if self.populate {
            header.push_str("\nPOPULATE");
        }

        Ok(format!("{header}\nAS {}", self.select_query))
    }
}

impl Dictionary {
    pub fn to_create_sql(
        &self,
        credentials: &DictionaryCredentials,
        compatibility: Option<&str>,
    ) -> Result<String, DataModelError> {
        let DictionarySource::Table(source_table) = &self.source else {
            return Err(DataModelError::Invalid(format!(
                "dictionary '{}' uses a SQL query template; render with render_create_sql",
                self.name
            )));
        };

        let non_key_names: Vec<&str> = self
            .attributes
            .iter()
            .map(|attribute| attribute.name.as_str())
            .filter(|name| *name != self.key)
            .collect();

        let dedup_selects: Vec<String> = non_key_names
            .iter()
            .map(|name| format!("argMax({name}, {VERSION_COLUMN}) AS {name}"))
            .collect();
        let outer_selects: Vec<String> = std::iter::once(self.key.clone())
            .chain(non_key_names.iter().map(|name| (*name).to_string()))
            .collect();
        let inner_selects: Vec<String> = std::iter::once(self.key.clone())
            .chain(dedup_selects)
            .collect();

        let source_query = format!(
            "SELECT {outer} FROM (SELECT {inner} FROM `{db}`.{table} GROUP BY {key} \
             HAVING argMax({DELETED_COLUMN}, {VERSION_COLUMN}) = false){settings}",
            outer = outer_selects.join(", "),
            inner = inner_selects.join(", "),
            db = credentials.database,
            table = source_table,
            key = self.key,
            settings = compatibility_clause(compatibility),
        );

        Ok(self.format_create_sql(credentials, &source_query, None, false))
    }

    pub fn render_create_sql(
        &self,
        ontology: &Ontology,
        credentials: &DictionaryCredentials,
        version: u32,
        version_prefix: &str,
        compatibility: Option<&str>,
        replace: bool,
    ) -> Result<String, DataModelError> {
        let prefixed = self.clone().with_schema_version_prefix(version_prefix);
        match &prefixed.source {
            DictionarySource::Table(_) => prefixed.to_create_sql(credentials, compatibility),
            DictionarySource::Query {
                query_template,
                invalidate_query_template,
            } => {
                let rendered_query = translate::render_dictionary_query(
                    query_template,
                    ontology,
                    &credentials.database,
                    version,
                    version_prefix,
                )
                .map_err(|error| {
                    DataModelError::Invalid(format!("dictionary '{}': {error}", prefixed.name))
                })?;
                let source_query = format!(
                    "{}{}",
                    rendered_query.trim(),
                    compatibility_clause(compatibility)
                );
                let invalidate_query = invalidate_query_template
                    .as_deref()
                    .map(|template| {
                        translate::render_dictionary_query(
                            template,
                            ontology,
                            &credentials.database,
                            version,
                            version_prefix,
                        )
                        .map(|sql| sql.trim().to_string())
                        .map_err(|error| {
                            DataModelError::Invalid(format!(
                                "dictionary '{}' invalidate query: {error}",
                                prefixed.name
                            ))
                        })
                    })
                    .transpose()?;
                Ok(prefixed.format_create_sql(
                    credentials,
                    &source_query,
                    invalidate_query.as_deref(),
                    replace,
                ))
            }
        }
    }

    fn format_create_sql(
        &self,
        credentials: &DictionaryCredentials,
        source_query: &str,
        invalidate_query: Option<&str>,
        replace: bool,
    ) -> String {
        let key_type = self
            .attributes
            .iter()
            .find(|attribute| attribute.name == self.key)
            .map(|attribute| attribute.column_type.as_str())
            .unwrap_or("Int64");

        let mut column_definitions: Vec<String> =
            vec![format!("    {} {}", quote_identifier(&self.key), key_type)];
        for attribute in &self.attributes {
            if attribute.name == self.key {
                continue;
            }
            column_definitions.push(format!(
                "    {} {}",
                quote_identifier(&attribute.name),
                attribute.column_type,
            ));
        }

        let credentials_clause = match &credentials.password {
            Some(password) => format!(
                "USER {} PASSWORD {} ",
                quote_sql_literal(&credentials.user),
                quote_sql_literal(password)
            ),
            None => format!("USER {} ", quote_sql_literal(&credentials.user)),
        };

        let invalidate_clause = match invalidate_query {
            Some(query) => format!(" INVALIDATE_QUERY $iq${query}$iq$"),
            None => String::new(),
        };

        let layout = match self.layout_size_in_cells {
            Some(size) => format!("{}(SIZE_IN_CELLS {size})", self.layout_kind.to_uppercase()),
            None => format!("{}()", self.layout_kind.to_uppercase()),
        };

        let create_header = if replace {
            "CREATE OR REPLACE DICTIONARY"
        } else {
            "CREATE DICTIONARY IF NOT EXISTS"
        };

        format!(
            "{create_header} {name} (\n{columns}\n)\n\
             PRIMARY KEY {key}\n\
             SOURCE(CLICKHOUSE({credentials_clause}QUERY $q${source_query}$q${invalidate_clause}))\n\
             LIFETIME(MIN {min} MAX {max})\n\
             LAYOUT({layout})",
            name = self.name,
            columns = column_definitions.join(",\n"),
            key = self.key,
            min = self.lifetime_min,
            max = self.lifetime_max,
        )
    }
}

impl RefreshableView {
    pub fn to_create_sql(&self, rendered_select: &str) -> String {
        format!(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS {}\nREFRESH {} APPEND TO {}\nAS {}",
            self.name, self.refresh, self.append_to, rendered_select
        )
    }
}

pub fn clone_table_sql(source_table: &str, target_table: &str) -> String {
    format!("CREATE TABLE IF NOT EXISTS {target_table} AS {source_table}")
}

pub fn attach_partitions_sql(source_table: &str, target_table: &str) -> String {
    format!("ALTER TABLE {target_table} ATTACH PARTITION ALL FROM {source_table}")
}

pub fn drop_entity_sql(entity_name: &str, entity_type: &str) -> String {
    format!("DROP {entity_type} IF EXISTS {entity_name}")
}

fn format_order_by(columns: &[String]) -> String {
    if columns.len() == 1 {
        columns[0].clone()
    } else {
        format!("({})", columns.join(", "))
    }
}

fn quote_identifier(name: &str) -> String {
    let bare = name.trim_matches('`').replace('`', "``");
    if RESERVED_WORDS.contains(&bare.to_lowercase().as_str()) {
        format!("`{bare}`")
    } else {
        bare
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn materialized_view_requires_a_destination_or_engine() {
        let view = super::View {
            name: "invalid_view".into(),
            to_table: None,
            select_query: "SELECT 1".into(),
            engine: None,
            order_by: vec![],
            populate: false,
            versioned: true,
        };
        let error = view.to_create_sql().unwrap_err();
        assert!(error.to_string().contains("invalid_view"));
        assert!(error.to_string().contains("no engine"));
    }

    #[test]
    fn joined_view_generation_rejects_missing_target_tables() {
        let ontology = ontology::Ontology::load_embedded_with_overlay(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/seeds/overlays/denorm_approved"
        ))
        .unwrap();
        let mut schema = super::GraphSchema::from_ontology(&ontology).unwrap();
        let join_table = schema.storage.joins().first().unwrap().table.clone();
        schema
            .storage
            .tables
            .retain(|table| table.name != join_table);
        assert!(
            matches!(super::translate::build_views(&schema.storage), Err(DataModelError::UnknownReference { kind: "join table", name }) if name == join_table)
        );
    }
    use super::*;

    fn merge_tree_engines(schema: &GraphSchema) -> Vec<String> {
        schema
            .tables
            .iter()
            .map(|table| table.engine.name.clone())
            .chain(
                schema
                    .views
                    .iter()
                    .filter_map(|view| view.engine.as_ref().map(|engine| engine.name.clone())),
            )
            .filter(|name| name.ends_with("MergeTree"))
            .collect()
    }

    #[test]
    fn replicated_prefixes_merge_tree_engines_only() {
        let engine = Engine::replacing_merge_tree().replicated();
        assert_eq!(engine.name, "ReplicatedReplacingMergeTree");
        assert_eq!(engine.replicated().name, "ReplicatedReplacingMergeTree");
        for name in ["Null", "SharedMergeTree", "Dictionary"] {
            let engine = Engine {
                name: name.into(),
                args: vec![],
            };
            assert_eq!(engine.replicated().name, name);
        }
    }

    #[test]
    fn replicated_schema_renders_replicated_engines_everywhere() {
        let ontology = Ontology::load_embedded().expect("ontology must load");
        let plain = GraphSchema::from_ontology(&ontology).unwrap();
        let replicated = GraphSchema::from_ontology_replicated(&ontology, true).unwrap();

        assert!(!merge_tree_engines(&plain).is_empty());
        assert!(
            merge_tree_engines(&plain)
                .iter()
                .all(|name| !name.starts_with("Replicated"))
        );
        assert!(
            merge_tree_engines(&replicated)
                .iter()
                .all(|name| name.starts_with("Replicated"))
        );
        for table in &replicated.tables {
            assert!(table.to_create_sql("v1_").contains("ENGINE = Replicated"));
        }
        for definition in &replicated.unversioned_definitions {
            assert!(
                !definition.create_statement.contains("ENGINE = ")
                    || !definition.create_statement.contains("MergeTree")
                    || definition.create_statement.contains("ENGINE = Replicated"),
                "{}",
                definition.name
            );
        }
    }

    #[test]
    fn dictionary_source_query_carries_compatibility() {
        let ontology = Ontology::load_embedded().expect("ontology must load");
        let schema = GraphSchema::from_ontology(&ontology).unwrap();
        let credentials = DictionaryCredentials {
            database: "default".into(),
            user: "default".into(),
            password: None,
        };

        for dictionary in &schema.dictionaries {
            let sql = dictionary
                .render_create_sql(&ontology, &credentials, 1, "v1_", Some("26.6"), false)
                .unwrap();
            assert!(sql.contains(" SETTINGS compatibility = '26.6'$q$"), "{sql}");
        }
    }

    #[test]
    fn query_backed_dictionaries_render_create_or_replace_idempotently() {
        let ontology = Ontology::load_embedded().expect("ontology must load");
        let prefixed_ontology = ontology.clone().with_schema_version_prefix("v140_");
        let schema = GraphSchema::from_ontology(&ontology).unwrap();
        let prefixed_schema = GraphSchema::from_ontology(&prefixed_ontology).unwrap();
        let credentials = DictionaryCredentials {
            database: "gkg".into(),
            user: "default".into(),
            password: Some("secret".into()),
        };

        let query_dictionaries: Vec<&Dictionary> = schema
            .dictionaries
            .iter()
            .filter(|dictionary| dictionary.is_query_backed())
            .collect();
        assert!(!query_dictionaries.is_empty());

        for dictionary in query_dictionaries {
            let base_name = ontology::strip_schema_version_prefix(&dictionary.name);
            let sql = dictionary
                .render_create_sql(&ontology, &credentials, 140, "v140_", Some("25.8"), true)
                .unwrap();
            assert!(
                sql.contains(&format!("CREATE OR REPLACE DICTIONARY v140_{base_name}")),
                "{sql}"
            );
            assert!(sql.contains("SETTINGS compatibility = '25.8'"), "{sql}");
            if let DictionarySource::Query {
                invalidate_query_template: Some(_),
                ..
            } = &dictionary.source
            {
                assert!(sql.contains("INVALIDATE_QUERY"), "{sql}");
            }

            let prefixed_dict = prefixed_schema
                .dictionaries
                .iter()
                .find(|candidate| {
                    ontology::strip_schema_version_prefix(&candidate.name) == base_name
                })
                .expect("prefixed schema must include same dictionary");
            let prefixed_sql = prefixed_dict
                .render_create_sql(
                    &prefixed_ontology,
                    &credentials,
                    140,
                    "v140_",
                    Some("25.8"),
                    true,
                )
                .unwrap();
            assert_eq!(prefixed_sql, sql);
        }
    }
}
