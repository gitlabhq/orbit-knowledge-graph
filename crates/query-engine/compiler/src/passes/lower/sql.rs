use ontology::constants::*;

use crate::ast::*;
use crate::constants::union_arm_alias;
use crate::error::{QueryError, Result};
use crate::input::*;
use crate::passes::plan::filters::{NullAsEpoch, denorm_tag_values};
use crate::passes::plan::predicates::Column;
use crate::passes::plan::{BoundFilter, EdgeSource, FkEdges, FkKey};

pub(crate) fn latest_row_dedup(
    alias: &str,
    sort_key: &[String],
) -> (Vec<OrderExpr>, Option<(u32, Vec<Expr>)>) {
    let keys: Vec<_> = sort_key
        .iter()
        .map(|column| Expr::col(alias, column))
        .collect();
    let mut order: Vec<_> = keys.iter().cloned().map(OrderExpr::asc).collect();
    order.push(OrderExpr::desc(Expr::col(alias, VERSION_COLUMN)));
    (order, Some((1, keys)))
}

pub fn filter_to_expr(alias: &str, prop: &str, bound: &BoundFilter) -> Expr {
    filter_expression(
        &Column::new(alias, prop),
        &bound.filter,
        bound.data_type.as_ref(),
        bound.in_sort_key,
        bound.text_indexed,
        bound.null_as_epoch,
        false,
    )
}

fn epoch(data_type: ontology::DataType) -> Expr {
    let value = match data_type {
        ontology::DataType::Date => "1970-01-01",
        _ => "1970-01-01 00:00:00",
    };
    Expr::param(parameter_type(Some(&data_type)), value)
}

pub(super) fn null_if_epoch(value: Expr, data_type: ontology::DataType) -> Expr {
    Expr::func(Function::NullIf, vec![value, epoch(data_type)])
}

fn not_epoch(value: Expr, data_type: ontology::DataType) -> Expr {
    Expr::binary(Op::Ne, value, epoch(data_type))
}

fn read(column: Expr, null_as_epoch: Option<ontology::DataType>) -> Expr {
    match null_as_epoch {
        Some(data_type) => null_if_epoch(column, data_type),
        None => column,
    }
}

pub(crate) fn filter_expression(
    column: &Column,
    filter: &InputFilter,
    data_type: Option<&ontology::DataType>,
    in_sort_key: bool,
    text_indexed: bool,
    null_as_epoch: NullAsEpoch,
    negated: bool,
) -> Expr {
    let (alias, prop) = (column.source.as_str(), column.name.as_str());
    let raw = Expr::col(alias, prop);

    if let Some((rhs_alias, rhs_prop)) = &filter.rhs_column {
        let rhs = read(Expr::col(rhs_alias, rhs_prop), null_as_epoch.rhs);
        return comparison(
            read(raw, null_as_epoch.column),
            filter.op.unwrap_or(FilterOp::Eq),
            rhs,
        )
        .expect("validated property comparison");
    }

    let col = read(raw.clone(), null_as_epoch.column.filter(|_| negated));

    let val = || filter.value.clone().unwrap_or(serde_json::Value::Null);
    let typed = |v: serde_json::Value| -> Expr { Expr::param(parameter_type(data_type), v) };

    let op = filter.op.unwrap_or(FilterOp::Eq);
    let expression = match op {
        FilterOp::IsNull if let Some(epoch_type) = null_as_epoch.column => {
            return Expr::eq(raw, epoch(epoch_type));
        }
        FilterOp::IsNotNull if let Some(epoch_type) = null_as_epoch.column => {
            return not_epoch(raw, epoch_type);
        }
        op @ (FilterOp::Eq
        | FilterOp::Ne
        | FilterOp::Gt
        | FilterOp::Gte
        | FilterOp::Lt
        | FilterOp::Lte) => comparison(col, op, typed(val())).expect("comparison operator"),
        FilterOp::In => Expr::in_list(
            col,
            parameter_type(data_type),
            filter
                .value
                .as_ref()
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default(),
        )
        .expect("validated non-empty IN list"),
        FilterOp::IsNull => Expr::unary(Op::IsNull, col),
        FilterOp::IsNotNull => Expr::unary(Op::IsNotNull, col),
        op => {
            let fold = |expr: Expr| {
                if in_sort_key {
                    expr
                } else {
                    Expr::func(Function::Lower, vec![expr])
                }
            };
            let needle = fold(Expr::param(
                SqlType::String,
                filter.value_str().unwrap_or(""),
            ));
            let col = fold(col);
            let mode = match op {
                FilterOp::Contains => TextMatch::Contains,
                FilterOp::TokenMatch => TextMatch::TokenMatch,
                FilterOp::AllTokens => TextMatch::AllTokens,
                FilterOp::AnyTokens => TextMatch::AnyTokens,
                FilterOp::StartsWith => return Expr::func(Function::StartsWith, vec![col, needle]),
                FilterOp::EndsWith => return Expr::func(Function::EndsWith, vec![col, needle]),
                _ => unreachable!(),
            };
            Expr::TextSearch {
                mode,
                value: Box::new(col),
                query: Box::new(needle),
            }
        }
    };
    let expression = match null_as_epoch.column {
        Some(epoch_type) if !negated => Expr::and(expression, not_epoch(raw, epoch_type)),
        _ => expression,
    };
    if text_indexed && matches!(op, FilterOp::Eq | FilterOp::In) {
        let values = match val() {
            serde_json::Value::Array(values) => values,
            value => vec![value],
        };
        Expr::and(
            expression,
            lowered_match(Expr::col(alias, prop), values, parameter_type(data_type)),
        )
    } else {
        expression
    }
}

fn lowered_match(column: Expr, values: Vec<serde_json::Value>, data_type: SqlType) -> Expr {
    let lower = |expr| Expr::func(Function::Lower, vec![expr]);
    let mut candidates: Vec<_> = values
        .into_iter()
        .map(|value| lower(Expr::param(data_type, value)))
        .collect();
    if candidates.len() == 1 {
        Expr::eq(lower(column), candidates.remove(0))
    } else {
        Expr::binary(
            Op::In,
            lower(column),
            Expr::func(Function::Tuple, candidates),
        )
    }
}

pub fn comparison(left: Expr, operator: FilterOp, right: Expr) -> Result<Expr> {
    let operator = match operator {
        FilterOp::Eq => Op::Eq,
        FilterOp::Ne => Op::Ne,
        FilterOp::Gt => Op::Gt,
        FilterOp::Gte => Op::Ge,
        FilterOp::Lt => Op::Lt,
        FilterOp::Lte => Op::Le,
        _ => {
            return Err(QueryError::Lowering("invalid property comparison".into()));
        }
    };
    Ok(Expr::binary(operator, left, right))
}

pub fn id_list_predicate(alias: &str, col: &str, ids: &[i64]) -> Expr {
    if ids.len() == 1 {
        Expr::eq(Expr::col(alias, col), Expr::int(ids[0]))
    } else {
        Expr::col_in(
            alias,
            col,
            SqlType::Int64,
            ids.iter().map(|id| serde_json::Value::from(*id)).collect(),
        )
        .unwrap_or_else(|| Expr::param(SqlType::Bool, false))
    }
}

pub fn id_range_predicate(alias: &str, range: &InputIdRange) -> Expr {
    Expr::and(
        Expr::binary(
            Op::Ge,
            Expr::col(alias, DEFAULT_PRIMARY_KEY),
            Expr::int(range.start),
        ),
        Expr::binary(
            Op::Le,
            Expr::col(alias, DEFAULT_PRIMARY_KEY),
            Expr::int(range.end),
        ),
    )
}

pub fn parameter_type(dt: Option<&ontology::DataType>) -> SqlType {
    match dt {
        Some(ontology::DataType::String | ontology::DataType::Enum | ontology::DataType::Uuid) => {
            SqlType::String
        }
        Some(ontology::DataType::Int) => SqlType::Int64,
        Some(ontology::DataType::Float) => SqlType::Float64,
        Some(ontology::DataType::Bool) => SqlType::Bool,
        Some(ontology::DataType::Date) => SqlType::Date,
        Some(ontology::DataType::DateTime) => SqlType::Timestamp {
            precision: 6,
            timezone: Some(TimeZone::Utc),
        },
        None => SqlType::String,
    }
}

pub fn deleted_false(alias: &str) -> Expr {
    Expr::eq(
        Expr::col(alias, DELETED_COLUMN),
        Expr::param(SqlType::Bool, false),
    )
}

pub fn rel_kind_filter(alias: &str, types: &[String]) -> Option<Expr> {
    if crate::passes::normalize::is_wildcard(types) {
        return None;
    }
    if types.len() == 1 {
        Some(Expr::eq(
            Expr::col(alias, RELATIONSHIP_KIND_COLUMN),
            Expr::string(&types[0]),
        ))
    } else {
        Expr::col_in(
            alias,
            RELATIONSHIP_KIND_COLUMN,
            SqlType::String,
            types
                .iter()
                .map(|t| serde_json::Value::String(t.clone()))
                .collect(),
        )
    }
}

pub fn denorm_tag_expr(
    edge_alias: &str,
    tag_col: &str,
    tag_key: &str,
    filter: &InputFilter,
) -> Option<Expr> {
    denorm_tag_values(tag_key, filter).map(|values| tag_membership(edge_alias, tag_col, &values))
}

pub(crate) fn tag_membership(alias: &str, column: &str, values: &[String]) -> Expr {
    if let [value] = values {
        Expr::func(
            Function::ArrayContains,
            vec![Expr::col(alias, column), Expr::string(value)],
        )
    } else {
        Expr::func(
            Function::ArrayContainsAny,
            vec![
                Expr::col(alias, column),
                Expr::func(Function::Array, values.iter().map(Expr::string).collect()),
            ],
        )
    }
}

pub fn fk_edge_rows(source: &FkEdges, alias: &str) -> TableRef {
    let holder = union_arm_alias(alias);
    let key_edge = |key: &FkKey| {
        let id = Expr::col(&holder, DEFAULT_PRIMARY_KEY);
        let fk = Expr::col(&holder, &key.fk_column);
        let discriminator = key.discriminator.as_ref().and_then(|(column, values)| {
            Expr::col_in(
                &holder,
                column,
                SqlType::String,
                values
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            )
        });
        let held = Expr::and_all([Some(Expr::unary(Op::IsNotNull, fk.clone())), discriminator])
            .expect("an FK key always has a null check");
        let (source_id, target_id) = match key.holder_is_source {
            true => (id, fk),
            false => (fk, id),
        };
        (
            held,
            [
                Expr::string(&key.relationship),
                source_id,
                Expr::string(&key.source_kind),
                target_id,
                Expr::string(&key.target_kind),
            ],
        )
    };
    let edges: Vec<_> = source.keys.iter().map(key_edge).collect();
    let traversal_path = match source.holder_has_traversal_path {
        true => Expr::col(&holder, TRAVERSAL_PATH_COLUMN),
        false => Expr::string(""),
    };
    let names = [
        RELATIONSHIP_KIND_COLUMN,
        SOURCE_ID_COLUMN,
        SOURCE_KIND_COLUMN,
        TARGET_ID_COLUMN,
        TARGET_KIND_COLUMN,
    ];
    let mut select = vec![SelectExpr::new(traversal_path, TRAVERSAL_PATH_COLUMN)];
    let where_clause = Expr::or_all(edges.iter().map(|(held, _)| Some(held.clone())));
    match edges.as_slice() {
        [(_, columns)] => select.extend(
            columns
                .iter()
                .zip(names)
                .map(|(value, name)| SelectExpr::new(value.clone(), name)),
        ),
        _ => {
            let row = Expr::ident(FK_EDGE_ROW);
            let tuples = edges
                .into_iter()
                .map(|(held, columns)| {
                    Expr::func(
                        Function::Tuple,
                        std::iter::once(held).chain(columns).collect(),
                    )
                })
                .collect();
            let held_only = Expr::func(
                Function::ArrayFilter,
                vec![
                    Expr::lambda(
                        FK_EDGE_ROW,
                        Expr::func(
                            Function::TupleElement,
                            vec![Expr::ident(FK_EDGE_ROW), Expr::int(1)],
                        ),
                    ),
                    Expr::func(Function::Array, tuples),
                ],
            );
            select.push(SelectExpr::new(
                Expr::func(Function::Unnest, vec![held_only]),
                FK_EDGE_ROW,
            ));
            select.extend(names.iter().zip(2..).map(|(name, index)| {
                SelectExpr::new(
                    Expr::func(Function::TupleElement, vec![row.clone(), Expr::int(index)]),
                    *name,
                )
            }));
        }
    }
    for tags in [SOURCE_TAGS_COLUMN, TARGET_TAGS_COLUMN] {
        select.push(SelectExpr::new(Expr::func(Function::Array, vec![]), tags));
    }
    select.push(SelectExpr::col(&holder, DELETED_COLUMN));
    let query = Query {
        select,
        from: TableRef::scan_final(&source.holder_table, &holder),
        where_clause,
        ..Default::default()
    };
    TableRef::Subquery {
        query: Box::new(query),
        alias: alias.to_string(),
    }
}

const FK_EDGE_ROW: &str = "_orbit_fk_edge";

pub fn edge_source_scan(source: &EdgeSource, alias: &str, final_: bool) -> TableRef {
    match source {
        EdgeSource::Table(table) if final_ => TableRef::scan_final(table, alias),
        EdgeSource::Table(table) => TableRef::scan(table, alias),
        EdgeSource::Fk(fk) => fk_edge_rows(fk, alias),
    }
}

pub fn sources_for_kinds(sources: &[EdgeSource], kinds: &[String]) -> Vec<EdgeSource> {
    sources
        .iter()
        .filter_map(|source| match source {
            EdgeSource::Fk(fk) => {
                let mut fk = fk.clone();
                fk.keys.retain(|key| kinds.contains(&key.relationship));
                (!fk.keys.is_empty()).then_some(EdgeSource::Fk(fk))
            }
            table => Some(table.clone()),
        })
        .collect()
}

pub fn final_edge_table_scan(sources: &[EdgeSource], alias: &str) -> TableRef {
    edge_table_scan_filtered(sources, alias, true, |_| Vec::new()).0
}

pub fn edge_table_scan_filtered(
    sources: &[EdgeSource],
    alias: &str,
    final_: bool,
    arm_where: impl Fn(&str) -> Vec<Expr>,
) -> (TableRef, Vec<Expr>) {
    if let [source] = sources {
        return (edge_source_scan(source, alias, final_), arm_where(alias));
    }
    let inner_alias = union_arm_alias(alias);
    let columns: Vec<_> = EDGE_RESERVED_COLUMNS
        .iter()
        .chain([&DELETED_COLUMN])
        .map(|column| SelectExpr::col(&inner_alias, *column))
        .collect();
    let arms = sources
        .iter()
        .map(|source| Query {
            select: columns.clone(),
            from: edge_source_scan(source, &inner_alias, final_),
            where_clause: Expr::conjoin(arm_where(&inner_alias)),
            ..Default::default()
        })
        .collect();
    (TableRef::union_all(arms, alias), Vec::new())
}

pub fn dedup_query(
    alias: &str,
    table: &str,
    select: Vec<SelectExpr>,
    scan_where: Vec<Expr>,
) -> Query {
    Query {
        select,
        from: TableRef::scan_final(table, alias),
        where_clause: Expr::conjoin(scan_where),
        ..Default::default()
    }
}

pub fn dedup_subquery(
    alias: &str,
    table: &str,
    select: Vec<SelectExpr>,
    scan_where: Vec<Expr>,
) -> (TableRef, Expr) {
    let query = dedup_query(alias, table, select, scan_where);
    (
        TableRef::Subquery {
            query: Box::new(query),
            alias: alias.to_string(),
        },
        deleted_false(alias),
    )
}
