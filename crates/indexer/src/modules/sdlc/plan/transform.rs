use std::collections::{BTreeMap, HashSet};

use ontology::{
    DataType, DenormDirection, EdgeMapping, EnumType, EtlScope, Field, NodeEntity, NodeRef,
    NodeRefKind, Ontology, StorageColumn,
    constants::{DELETED_COLUMN, VERSION_COLUMN},
};

use orbit_migrations::version::{SCHEMA_VERSION, prefixed_table_name};
use orbit_utils::strings::quote_ident;

use super::SOURCE_DATA_TABLE;

pub(in crate::modules::sdlc) enum TransformDeclaration {
    Node(NodeTransformDeclaration),
    Edge {
        relationship_kind: String,
        mapping: Box<EdgeMapping>,
        scope: EtlScope,
        source_table: String,
    },
    Rust(String),
}

pub(in crate::modules::sdlc) struct NodeTransformDeclaration {
    fields: Vec<Field>,
    storage_columns: Vec<StorageColumn>,
    destination_table: String,
}

#[derive(Debug, Clone)]
pub(in crate::modules::sdlc) enum TransformSpec {
    DataFusion(Vec<Transformation>),
    Rust(String),
}

impl TransformSpec {
    pub(in crate::modules::sdlc) fn label(&self) -> &str {
        match self {
            Self::DataFusion(_) => "data_fusion",
            Self::Rust(name) => name,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Transformation {
    pub sql: String,
    pub destination_table: String,
    pub dict_encode_columns: HashSet<String>,
}

pub(super) struct DenormalizedColumnProjection {
    source_column: String,
    edge_column: String,
    tag_key: String,
    enum_mapping: Option<BTreeMap<i64, String>>,
}

enum NodeColumn {
    Identity(String),
    Rename {
        source: String,
        target: String,
    },
    IntEnum {
        source: String,
        target: String,
        values: BTreeMap<i64, String>,
        nullable: bool,
    },
}

enum EdgeKind {
    Literal(String),
    Column {
        column: String,
        mapping: BTreeMap<String, String>,
    },
}

#[derive(Clone)]
enum EdgeFilter {
    IsNotNull(String),
    TypeIn {
        column: String,
        types: Vec<String>,
    },
    VariantIn {
        source_kind: String,
        target_kind: String,
        variants: Vec<(String, String)>,
    },
}

impl TransformDeclaration {
    pub(in crate::modules::sdlc) fn from_node_entity(node: &NodeEntity) -> TransformDeclaration {
        TransformDeclaration::Node(NodeTransformDeclaration {
            fields: node.fields.clone(),
            storage_columns: node.storage.columns.clone(),
            destination_table: node.destination_table.clone(),
        })
    }
}

pub(super) fn compile_transform_spec(
    transform_declaration: TransformDeclaration,
    ontology: &Ontology,
) -> Result<TransformSpec, ontology::OntologyError> {
    match transform_declaration {
        TransformDeclaration::Node(node_transform) => Ok(build_node_transform(&node_transform)),
        TransformDeclaration::Edge {
            relationship_kind,
            mapping,
            scope,
            source_table,
        } => edge_transform(&relationship_kind, &mapping, scope, &source_table, ontology),
        TransformDeclaration::Rust(name) => Ok(TransformSpec::Rust(name)),
    }
}

fn build_node_transform(transform_declaration: &NodeTransformDeclaration) -> TransformSpec {
    let node_destination =
        prefixed_table_name(&transform_declaration.destination_table, *SCHEMA_VERSION);
    TransformSpec::DataFusion(vec![Transformation {
        sql: node_transform_sql(&node_columns(&transform_declaration.fields)),
        destination_table: node_destination,
        dict_encode_columns: low_cardinality_columns(&transform_declaration.storage_columns),
    }])
}

fn edge_transform(
    relationship_kind: &str,
    mapping: &EdgeMapping,
    scope: EtlScope,
    source_table: &str,
    ontology: &Ontology,
) -> Result<TransformSpec, ontology::OntologyError> {
    let denormalized = standalone_edge_denormalized_columns(relationship_kind, mapping, ontology);
    let filters = vec![
        EdgeFilter::IsNotNull(mapping.source.field.clone()),
        EdgeFilter::IsNotNull(mapping.target.field.clone()),
    ];
    Ok(TransformSpec::DataFusion(edge_transformations(
        relationship_kind,
        mapping,
        scope == EtlScope::Namespaced,
        filters,
        denormalized,
        source_table,
        ontology,
    )?))
}

fn edge_transformations(
    relationship_kind: &str,
    mapping: &EdgeMapping,
    namespaced: bool,
    mut filters: Vec<EdgeFilter>,
    denormalized: Vec<DenormalizedColumnProjection>,
    source_table: &str,
    ontology: &Ontology,
) -> Result<Vec<Transformation>, ontology::OntologyError> {
    let (source_kind, source_filter) = resolve_node_ref_kind(&mapping.source, || {
        ontology.get_edge_source_types(relationship_kind)
    });
    let (target_kind, target_filter) = resolve_node_ref_kind(&mapping.target, || {
        ontology.get_edge_all_target_types(relationship_kind)
    });
    filters.extend(source_filter);
    filters.extend(target_filter);

    let source_kind_sql = edge_kind_sql(&source_kind);
    let target_kind_sql = edge_kind_sql(&target_kind);
    let routes = ontology.edge_routes_for_mapping(mapping);
    if routes.is_empty() {
        return Err(ontology::OntologyError::Validation(format!(
            "pipeline mapping materializes no declared '{relationship_kind}' variant"
        )));
    }

    let mut variants_by_table: BTreeMap<&str, Vec<(String, String)>> = BTreeMap::new();
    for route in &routes {
        variants_by_table
            .entry(&route.destination_table)
            .or_default()
            .push((route.source_kind.clone(), route.target_kind.clone()));
    }
    let split_route = variants_by_table.len() > 1;

    variants_by_table
        .into_iter()
        .map(|(table, variants)| {
            let mut filters = filters.clone();
            if split_route {
                filters.push(EdgeFilter::VariantIn {
                    source_kind: source_kind_sql.clone(),
                    target_kind: target_kind_sql.clone(),
                    variants,
                });
            }
            let meta = edge_table_metadata(table, ontology);
            Ok(Transformation {
                sql: build_edge_transform_sql(
                    &quote_ident(&mapping.source.field),
                    &source_kind_sql,
                    relationship_kind,
                    &quote_ident(&mapping.target.field),
                    &target_kind_sql,
                    namespaced,
                    &denormalized,
                    &filters,
                    &meta.sort_key,
                    source_table,
                ),
                destination_table: prefixed_table_name(table, *SCHEMA_VERSION),
                dict_encode_columns: meta.dict_columns,
            })
        })
        .collect()
}

fn standalone_edge_denormalized_columns(
    relationship_kind: &str,
    mapping: &EdgeMapping,
    ontology: &Ontology,
) -> Vec<DenormalizedColumnProjection> {
    let mut projections = Vec::new();
    for (node_ref, direction) in [
        (&mapping.source, DenormDirection::Source),
        (&mapping.target, DenormDirection::Target),
    ] {
        let NodeRefKind::Literal(node_kind) = &node_ref.kind else {
            continue;
        };
        for (property_name, input_field) in &node_ref.property_inputs {
            if let Some(property) = ontology.denormalized_properties().iter().find(|property| {
                property.relationship_kind == relationship_kind
                    && property.direction == direction
                    && property.node_kind == *node_kind
                    && property.property_name == *property_name
            }) {
                projections.push(DenormalizedColumnProjection {
                    source_column: input_field.clone(),
                    edge_column: property.edge_column.clone(),
                    tag_key: property.tag_key.clone(),
                    enum_mapping: property.enum_values.clone(),
                });
            }
        }
    }
    projections
}

fn resolve_node_ref_kind(
    node_ref: &NodeRef,
    resolve_allowed_types: impl FnOnce() -> Vec<String>,
) -> (EdgeKind, Option<EdgeFilter>) {
    match &node_ref.kind {
        NodeRefKind::Literal(node_type) => (EdgeKind::Literal(node_type.clone()), None),
        NodeRefKind::Derived { column, mapping } => {
            let mut filter_types = resolve_allowed_types();
            for raw in mapping.keys() {
                if !filter_types.iter().any(|t| t == raw) {
                    filter_types.push(raw.clone());
                }
            }
            let filter = if filter_types.is_empty() {
                None
            } else {
                Some(EdgeFilter::TypeIn {
                    column: column.clone(),
                    types: filter_types,
                })
            };
            let kind = EdgeKind::Column {
                column: column.clone(),
                mapping: mapping.clone(),
            };
            (kind, filter)
        }
    }
}

fn node_columns(fields: &[ontology::Field]) -> Vec<NodeColumn> {
    fields
        .iter()
        .filter_map(|field| {
            let col = field.column_name()?;
            if field.data_type == DataType::Enum
                && field.enum_type == EnumType::Int
                && let Some(values) = &field.enum_values
            {
                return Some(NodeColumn::IntEnum {
                    source: col.to_string(),
                    target: field.name.clone(),
                    values: values.clone(),
                    nullable: field.nullable,
                });
            }
            Some(if col == field.name {
                NodeColumn::Identity(field.name.clone())
            } else {
                NodeColumn::Rename {
                    source: col.to_string(),
                    target: field.name.clone(),
                }
            })
        })
        .collect()
}

fn node_transform_sql(columns: &[NodeColumn]) -> String {
    let mut select_list: Vec<String> = columns.iter().map(node_column_sql).collect();
    select_list.push(quote_ident(VERSION_COLUMN));
    select_list.push(quote_ident(DELETED_COLUMN));
    format!("SELECT {} FROM {SOURCE_DATA_TABLE}", select_list.join(", "))
}

fn node_column_sql(column: &NodeColumn) -> String {
    match column {
        NodeColumn::Identity(name) => quote_ident(name),
        NodeColumn::Rename { source, target } => {
            format!("{} AS {}", quote_ident(source), quote_ident(target))
        }
        NodeColumn::IntEnum {
            source,
            target,
            values,
            nullable,
        } => {
            let (source, target) = (quote_ident(source), quote_ident(target));
            let cases: Vec<String> = values
                .iter()
                .map(|(key, value)| format!("WHEN {source} = {key} THEN '{value}'"))
                .collect();
            let null_case = if *nullable {
                format!("WHEN {source} IS NULL THEN NULL ")
            } else {
                format!("WHEN {source} IS NULL THEN '' ")
            };
            format!(
                "CASE {null_case}{} ELSE 'unknown' END AS {target}",
                cases.join(" ")
            )
        }
    }
}

struct EdgeTableMetadata {
    sort_key: Vec<String>,
    dict_columns: HashSet<String>,
}

fn edge_table_metadata(table: &str, ontology: &Ontology) -> EdgeTableMetadata {
    let sort_key = ontology
        .sort_key_for_table(table)
        .map(|keys| keys.to_vec())
        .unwrap_or_default();
    let dict_columns = ontology
        .edge_table_config(table)
        .map(|config| low_cardinality_columns(&config.storage.columns))
        .unwrap_or_default();
    EdgeTableMetadata {
        sort_key,
        dict_columns,
    }
}

fn low_cardinality_columns(columns: &[ontology::StorageColumn]) -> HashSet<String> {
    columns
        .iter()
        .filter(|col| col.ch_type.starts_with("LowCardinality"))
        .map(|col| col.name.clone())
        .collect()
}

fn edge_kind_sql(kind: &EdgeKind) -> String {
    match kind {
        EdgeKind::Literal(value) => format!("'{value}'"),
        EdgeKind::Column { column, mapping } if mapping.is_empty() => quote_ident(column),
        EdgeKind::Column { column, mapping } => {
            let column = quote_ident(column);
            let cases: Vec<String> = mapping
                .iter()
                .map(|(from, to)| format!("WHEN {column} = '{from}' THEN '{to}'"))
                .collect();
            format!("CASE {} ELSE {column} END", cases.join(" "))
        }
    }
}

fn edge_filter_sql(filter: &EdgeFilter) -> String {
    match filter {
        EdgeFilter::IsNotNull(column) => format!("({} IS NOT NULL)", quote_ident(column)),
        EdgeFilter::TypeIn { column, types } => {
            let types_list = types
                .iter()
                .map(|t| format!("'{t}'"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{} IN ({types_list})", quote_ident(column))
        }
        EdgeFilter::VariantIn {
            source_kind,
            target_kind,
            variants,
        } => format!(
            "({})",
            variants
                .iter()
                .map(|(source, target)| {
                    format!("({source_kind} = '{source}' AND {target_kind} = '{target}')")
                })
                .collect::<Vec<_>>()
                .join(" OR ")
        ),
    }
}

fn edge_filters_sql(filters: &[EdgeFilter]) -> Option<String> {
    if filters.is_empty() {
        return None;
    }
    Some(
        filters
            .iter()
            .map(edge_filter_sql)
            .collect::<Vec<_>>()
            .join(" AND "),
    )
}

#[allow(
    clippy::too_many_arguments,
    reason = "SQL builder takes each edge-transform input as a distinct typed parameter"
)]
fn build_edge_transform_sql(
    source_id: &str,
    source_kind: &str,
    relationship_kind: &str,
    target_id: &str,
    target_kind: &str,
    namespaced: bool,
    denormalized: &[DenormalizedColumnProjection],
    filters: &[EdgeFilter],
    sort_key: &[String],
    source_table: &str,
) -> String {
    let select_list = edge_select_list(
        source_id,
        source_kind,
        relationship_kind,
        target_id,
        target_kind,
        namespaced,
        denormalized,
        source_table,
    );
    let mut sql = format!("SELECT {} FROM {SOURCE_DATA_TABLE}", select_list.join(", "));
    if let Some(where_sql) = edge_filters_sql(filters) {
        let del = quote_ident(DELETED_COLUMN);
        sql.push_str(&format!(" WHERE ({del} = true OR ({where_sql}))"));
    }
    if !sort_key.is_empty() {
        sql.push_str(" ORDER BY ");
        let sort_key: Vec<String> = sort_key
            .iter()
            .map(String::as_str)
            .map(quote_ident)
            .collect();
        sql.push_str(&sort_key.join(", "));
    }
    sql
}

#[allow(
    clippy::too_many_arguments,
    reason = "edge select list takes each column expression explicitly"
)]
fn edge_select_list(
    source_id: &str,
    source_kind: &str,
    relationship_kind: &str,
    target_id: &str,
    target_kind: &str,
    namespaced: bool,
    denormalized: &[DenormalizedColumnProjection],
    source_table: &str,
) -> Vec<String> {
    let traversal_path = if namespaced {
        quote_ident("traversal_path")
    } else {
        "'0/' AS traversal_path".to_string()
    };

    let del = quote_ident(DELETED_COLUMN);
    let mut cols = vec![
        traversal_path,
        format!("'{source_table}' AS source_table"),
        r#"CAST("_origin_id" AS BIGINT) AS origin_id"#.to_string(),
        "CAST(0 AS BIGINT) AS origin_sub_id".to_string(),
        format!(
            "CASE WHEN {del} THEN CAST(0 AS BIGINT) ELSE CAST({source_id} AS BIGINT) END AS source_id"
        ),
        format!("CASE WHEN {del} THEN '' ELSE {source_kind} END AS source_kind"),
        format!("CASE WHEN {del} THEN '' ELSE '{relationship_kind}' END AS relationship_kind"),
        format!(
            "CASE WHEN {del} THEN CAST(0 AS BIGINT) ELSE CAST({target_id} AS BIGINT) END AS target_id"
        ),
        format!("CASE WHEN {del} THEN '' ELSE {target_kind} END AS target_kind"),
        quote_ident(VERSION_COLUMN),
        quote_ident(DELETED_COLUMN),
    ];

    let mut tag_groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for d in denormalized {
        let tag_expr = match &d.enum_mapping {
            Some(mapping) => {
                let cases: Vec<String> = mapping
                    .iter()
                    .map(|(key, value)| {
                        format!(
                            "WHEN {} = {} THEN '{}'",
                            quote_ident(&d.source_column),
                            key,
                            value.replace('\'', "''")
                        )
                    })
                    .collect();
                format!(
                    "CASE WHEN {col} IS NULL THEN '{key}:null' ELSE concat('{key}:', CASE {cases} ELSE CAST({col} AS VARCHAR) END) END",
                    key = d.tag_key,
                    cases = cases.join(" "),
                    col = quote_ident(&d.source_column)
                )
            }
            None => format!(
                "CASE WHEN {col} IS NULL THEN '{key}:null' ELSE concat('{key}:', CAST({col} AS VARCHAR)) END",
                key = d.tag_key,
                col = quote_ident(&d.source_column)
            ),
        };
        tag_groups
            .entry(d.edge_column.clone())
            .or_default()
            .push(tag_expr);
    }

    for col_name in &["source_tags", "target_tags"] {
        let expr = match tag_groups.remove(*col_name) {
            Some(tag_exprs) => format!(
                "CASE WHEN {del} THEN CAST([] AS VARCHAR[]) ELSE CAST([{}] AS VARCHAR[]) END",
                tag_exprs.join(", ")
            ),
            None => "CAST([] AS VARCHAR[])".to_string(),
        };
        cols.push(format!("{expr} AS {col_name}"));
    }

    cols
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_ontology() -> Ontology {
        Ontology::load_embedded().expect("should load ontology")
    }

    #[test]
    fn node_transform_handles_rename_and_enum() {
        let mut values = BTreeMap::new();
        values.insert(0, "active".to_string());
        values.insert(1, "blocked".to_string());

        let columns = vec![
            NodeColumn::Identity("id".to_string()),
            NodeColumn::Rename {
                source: "admin".to_string(),
                target: "is_admin".to_string(),
            },
            NodeColumn::IntEnum {
                source: "state".to_string(),
                target: "state".to_string(),
                values,
                nullable: false,
            },
        ];

        let sql = node_transform_sql(&columns);
        assert!(sql.contains(r#""admin" AS "is_admin""#), "sql: {sql}");
        assert!(
            sql.contains(r#"WHEN "state" = 0 THEN 'active'"#),
            "sql: {sql}"
        );
        assert!(
            sql.contains(r#"ELSE 'unknown' END AS "state""#),
            "sql: {sql}"
        );
    }

    #[test]
    fn node_transform_preserves_nullable_int_enum_nulls() {
        let mut values = BTreeMap::new();
        values.insert(1, "script_failure".to_string());

        let columns = vec![NodeColumn::IntEnum {
            source: "failure_reason".to_string(),
            target: "failure_reason".to_string(),
            values,
            nullable: true,
        }];

        let sql = node_transform_sql(&columns);
        assert!(sql.contains(r#"WHEN "failure_reason" IS NULL THEN NULL"#));
        assert!(sql.contains(r#"WHEN "failure_reason" = 1 THEN 'script_failure'"#));
        assert!(sql.contains(r#"ELSE 'unknown' END AS "failure_reason""#));
    }

    #[test]
    fn standalone_edge_property_inputs_select_denormalized_tag_fields() {
        let ontology = test_ontology();
        let pipeline = ontology
            .get_edge_etl("TRIGGERS_PIPELINE")
            .and_then(|pipelines| pipelines.first())
            .expect("TRIGGERS_PIPELINE pipeline");
        let mapping = pipeline
            .transform
            .edges()
            .first()
            .expect("TRIGGERS_PIPELINE edge mapping");

        let projections =
            standalone_edge_denormalized_columns("TRIGGERS_PIPELINE", mapping, &ontology);

        assert!(projections.iter().any(|projection| {
            projection.source_column == "job_when"
                && projection.edge_column == "source_tags"
                && projection.tag_key == "when"
        }));
        assert!(projections.iter().any(|projection| {
            projection.source_column == "pipeline_source"
                && projection.edge_column == "target_tags"
                && projection.tag_key == "source"
        }));
    }

    // DuckDB resolves `<string column> = <int literal>` by casting the column,
    // so an ordinal comparison against a string enum fails the cast at runtime.
    #[test]
    fn string_enum_denormalized_tag_never_compares_against_int_ordinals() {
        let ontology = test_ontology();
        let pipeline = ontology
            .get_edge_etl("TRIGGERS_PIPELINE")
            .and_then(|pipelines| pipelines.first())
            .expect("TRIGGERS_PIPELINE pipeline");
        let mapping = pipeline
            .transform
            .edges()
            .first()
            .expect("TRIGGERS_PIPELINE edge mapping");

        let projections =
            standalone_edge_denormalized_columns("TRIGGERS_PIPELINE", mapping, &ontology);
        let job_when = projections
            .iter()
            .find(|projection| projection.source_column == "job_when")
            .expect("Job.when denormalized onto TRIGGERS_PIPELINE");

        assert!(
            job_when.enum_mapping.is_none(),
            "Job.when is enum_type: string, mapping: {:?}",
            job_when.enum_mapping
        );

        let sql = edge_select_list(
            "source_job_id",
            "'Job'",
            "TRIGGERS_PIPELINE",
            "pipeline_id",
            "'Pipeline'",
            true,
            &projections,
            "siphon_ci_sources_pipelines",
        )
        .join(", ");
        assert!(!sql.contains(r#""job_when" = 0"#), "sql: {sql}");
        assert!(
            sql.contains(r#"concat('when:', CAST("job_when" AS VARCHAR))"#),
            "sql: {sql}"
        );
    }

    #[test]
    fn edge_transform_source_keyed_with_type_mapping() {
        let mut mapping = BTreeMap::new();
        mapping.insert("Issue".to_string(), "WorkItem".to_string());
        mapping.insert("Epic".to_string(), "WorkItem".to_string());

        let edge = EdgeMapping {
            source: NodeRef {
                field: "source_id".to_string(),
                property_inputs: indexmap::IndexMap::new(),
                enrich: false,
                kind: NodeRefKind::Derived {
                    column: "source_type".to_string(),
                    mapping,
                },
            },
            target: NodeRef {
                field: "target_id".to_string(),
                kind: NodeRefKind::Literal("Label".to_string()),
                property_inputs: indexmap::IndexMap::new(),
                enrich: false,
            },
            label: "HAS_LABEL".to_string(),
        };

        let TransformSpec::DataFusion(mut transforms) = edge_transform(
            "HAS_LABEL",
            &edge,
            EtlScope::Namespaced,
            "siphon_label_links",
            &test_ontology(),
        )
        .unwrap() else {
            panic!("expected DataFusion transform");
        };
        let sql = transforms.pop().unwrap().sql;
        assert!(
            sql.contains("'siphon_label_links' AS source_table"),
            "sql: {sql}"
        );
        assert!(
            sql.contains(r#"WHEN "source_type" = 'Issue' THEN 'WorkItem'"#),
            "sql: {sql}"
        );
        assert!(sql.contains(r#"ELSE "source_type" END"#), "sql: {sql}");
    }
}
