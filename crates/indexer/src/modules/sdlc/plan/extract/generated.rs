use ontology::sql_template;
use ontology::{DataType, EtlScope, constants::TRAVERSAL_PATH_COLUMN};

use super::super::build::PlanError;
use super::lookup::PointLookupJoin;
use super::{ClickHouseExtractDeclaration, ExtractSpec, SourceColumn};

struct SelectColumn {
    expression: String,
    output: String,
}

pub(in crate::modules::sdlc) fn compile_generated_extract(
    declaration: &ClickHouseExtractDeclaration,
    filter: Option<&str>,
) -> Result<ExtractSpec, PlanError> {
    let filter = resolve_filter(declaration, filter)?;
    let sql = if declaration.lookup_joins.is_empty() {
        render_single_table_sql(
            declaration,
            &declaration
                .source_columns
                .iter()
                .map(SelectColumn::typed)
                .collect::<Vec<_>>(),
            filter.as_deref(),
        )
    } else {
        render_with_lookups(
            declaration,
            &declaration.source_columns,
            &declaration.lookup_joins,
            filter.as_deref(),
        )
    };
    declaration.build_spec(sql)
}

fn resolve_filter(
    declaration: &ClickHouseExtractDeclaration,
    filter: Option<&str>,
) -> Result<Option<String>, PlanError> {
    let Some(filter) = filter else {
        return Ok(None);
    };
    let rendered = sql_template::render(
        filter,
        sql_template::context! {
            version_column => declaration.version,
            deleted_column => declaration.deleted,
        },
    )
    .map_err(|e| {
        PlanError::MalformedTemplate(format!("filter for '{}': {e}", declaration.entity))
    })?;
    Ok(Some(rendered))
}

impl SelectColumn {
    fn typed(column: &SourceColumn) -> Self {
        let name = &column.name;
        let expression = match column.data_type {
            DataType::Uuid => format!("toString({name}) AS {name}"),
            // Postgres `date` exceeds ClickHouse `Date32` (1900..2299); one bad row poisons the Arrow batch.
            DataType::Date => format!(
                "if({name} >= toDate('1900-01-01') AND {name} <= toDate('2299-12-31'), {name}, NULL) AS {name}"
            ),
            _ if column.binary => format!("if(isValidUTF8({name}), {name}, hex({name})) AS {name}"),
            _ => name.clone(),
        };
        Self {
            expression,
            output: name.clone(),
        }
    }
}

fn origin_id_expr(order_by: &[String]) -> String {
    let has_id = order_by.iter().any(|c| c == "id");
    let has_partition = order_by.iter().any(|c| c == "partition_id");
    if has_id && !has_partition {
        "toInt64(id) AS _origin_id".to_string()
    } else {
        let pk_cols: Vec<&str> = order_by
            .iter()
            .filter(|c| c.as_str() != TRAVERSAL_PATH_COLUMN)
            .map(String::as_str)
            .collect();
        format!(
            "toInt64(bitAnd(sipHash64({}), toUInt64(9223372036854775807))) AS _origin_id",
            pk_cols.join(", ")
        )
    }
}

fn render_single_table_sql(
    declaration: &ClickHouseExtractDeclaration,
    columns: &[SelectColumn],
    filter: Option<&str>,
) -> String {
    let mut select_columns = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for column in columns {
        if seen.insert(column.output.clone()) {
            select_columns.push(column.expression.clone());
        }
    }
    for column in &declaration.order_by {
        if seen.insert(column.clone()) {
            select_columns.push(column.clone());
        }
    }
    if declaration.is_edge {
        select_columns.push(origin_id_expr(&declaration.order_by));
    }
    select_columns.push(format!("{} AS _version", declaration.version));
    select_columns.push(format!("{} AS _deleted", declaration.deleted));

    let mut where_clause =
        if declaration.scope == EtlScope::Namespaced && seen.contains(TRAVERSAL_PATH_COLUMN) {
            "startsWith(traversal_path, {traversal_path:String})".to_string()
        } else {
            "1=1".to_string()
        };
    if let Some(filter) = filter {
        if declaration.is_edge {
            where_clause = format!(
                "{where_clause} AND ({} = true OR ({filter}))",
                declaration.deleted
            );
        } else {
            where_clause = format!("{where_clause} AND ({filter})");
        }
    }

    keyset_page(
        &select_columns.join(", "),
        &declaration.table,
        &where_clause,
        &declaration.order_by,
    )
}

fn keyset_page(select: &str, table: &str, where_clause: &str, order_by: &[String]) -> String {
    let keys = order_by.join(", ");
    let page_filter = format!("{where_clause} {{{{filters}}}}");
    format!(
        "SELECT {select} FROM {table} WHERE {page_filter} \
         AND ({keys}) IN (SELECT {keys} FROM {table} WHERE {page_filter} \
         ORDER BY {keys} LIMIT {{{{batch_size}}}} WITH TIES) \
         ORDER BY {keys} LIMIT {{{{batch_size}}}} WITH TIES"
    )
}

fn render_with_lookups(
    declaration: &ClickHouseExtractDeclaration,
    batch_columns: &[SourceColumn],
    joins: &[PointLookupJoin],
    filter: Option<&str>,
) -> String {
    let version = &declaration.version;
    let deleted = &declaration.deleted;
    let source = &declaration.table;

    let mut where_clause = "startsWith(traversal_path, {traversal_path:String})".to_string();
    if let Some(filter) = filter {
        if declaration.is_edge {
            where_clause.push_str(&format!(" AND ({deleted} = true OR ({filter}))"));
        } else {
            where_clause.push_str(&format!(" AND ({filter})"));
        }
    }

    let mut batch_select: Vec<String> = batch_columns
        .iter()
        .map(|c| SelectColumn::typed(c).expression)
        .collect();
    if declaration.is_edge {
        batch_select.push(origin_id_expr(&declaration.order_by));
    }
    batch_select.push(format!("{version} AS _version"));
    batch_select.push(format!("{deleted} AS _deleted"));

    let mut ctes = vec![format!(
        "_batch AS ({})",
        keyset_page(
            &batch_select.join(", "),
            source,
            &where_clause,
            &declaration.order_by,
        ),
    )];

    let mut final_cols: Vec<String> = batch_columns
        .iter()
        .map(|c| {
            let name = &c.name;
            format!("_batch.{name} AS {name}")
        })
        .collect();
    if declaration.is_edge {
        final_cols.push("_batch._origin_id AS _origin_id".to_string());
    }
    final_cols.push("_batch._version AS _version".to_string());
    final_cols.push("_batch._deleted AS _deleted".to_string());

    let mut join_clauses: Vec<String> = Vec::new();
    for join in joins {
        let alias = &join.internal_alias;
        let table = &join.source_table;
        let key = &join.source_id_column;

        let mut select_cols = vec![format!("{key} AS id")];
        select_cols.extend(join.output_fields.iter().map(|field| {
            let source_column = &field.source_column;
            format!("argMax({source_column}, {version}) AS {source_column}")
        }));
        let path_scope = if join.has_traversal_path {
            "\n    AND startsWith(traversal_path, {traversal_path:String})"
        } else {
            ""
        };
        let live_filter = if declaration.is_edge {
            " WHERE _deleted = false"
        } else {
            ""
        };
        ctes.push(format!(
            "{alias} AS (SELECT\n    {}\n  FROM {table}\n  WHERE {key} IN (SELECT\n      DISTINCT {}\n    FROM _batch{live_filter}){path_scope}\n  GROUP BY {key}\n  HAVING argMax({deleted}, {version}) = false)",
            select_cols.join(",\n    "),
            join.batch_id_column,
        ));
        join_clauses.push(format!(
            "LEFT JOIN {alias} ON _batch.{} = {alias}.id",
            join.batch_id_column
        ));
        for field in &join.output_fields {
            let source_column = &field.source_column;
            let output_field = &field.output_field;
            final_cols.push(format!("{alias}.{source_column} AS {output_field}"));
        }
    }

    let from_clause = if join_clauses.is_empty() {
        "FROM _batch".to_string()
    } else {
        format!("FROM _batch\n{}", join_clauses.join("\n"))
    };
    let sql = format!(
        "WITH\n  {}\nSELECT\n  {}\n{from_clause}\nORDER BY {}",
        ctes.join(",\n  "),
        final_cols.join(",\n  "),
        declaration.order_by.join(", "),
    );
    sql
}
