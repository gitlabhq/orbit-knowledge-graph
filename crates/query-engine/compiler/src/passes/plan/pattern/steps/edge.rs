use ontology::constants::*;
use query_data_model::OrbitQueryModel;

use super::super::relations::select_edge_layouts;
use super::super::{EdgeRelation, FkEdgeRoute, Pattern};
use super::{IdSet, RelationBuilder};
use crate::constants::*;
use crate::error::{QueryError, Result};
use crate::input::{FilterOp, InputFilter};
use crate::passes::plan::filters::NullAsEpoch;
use crate::passes::plan::graph::{ReadOwner, ReadScope, RelationGraph, RelationId, RelationRef};
use crate::passes::plan::predicates::*;
use crate::passes::plan::sort_key;

impl<M: OrbitQueryModel + ?Sized> RelationBuilder<'_, M> {
    pub(super) fn add_edge(&mut self, index: usize, relation: &EdgeRelation) -> Result<()> {
        let pattern = self.pattern;
        let alias = &relation.alias;
        let endpoints = [&relation.from_node, &relation.to_node];
        for node in endpoints {
            if self.ids(node).is_none() && pattern.has_selective_uncovered_filter(node) {
                self.node_ids(node)?;
            }
        }
        let endpoint_ids: Vec<(&String, IdSet)> = endpoints
            .into_iter()
            .filter_map(|node| Some((node, self.ids(node)?.clone())))
            .collect();
        let mut physical = relation.clone();
        if relation.max_hops == 1 {
            let narrowed: Vec<&str> = endpoint_ids
                .iter()
                .filter_map(|(node, _)| relation.endpoint_column(node))
                .collect();
            select_edge_layouts(pattern.model, &mut physical.edge_tables, &narrowed);
        }
        let mut predicates = self.edge_predicates(&physical);
        for (node, ids) in &endpoint_ids {
            if let Some(column) = relation.endpoint_column(node) {
                predicates.push(membership(Column::new(alias, column), ids.clone()));
            }
        }
        for node in endpoints {
            if pattern.nodes[node].joined
                || !pattern.has_uncovered_filter(&pattern.nodes[node])
                || endpoint_ids.iter().any(|(bound, _)| *bound == node)
            {
                continue;
            }
            let ids = self.node_ids(node)?;
            let column = relation.endpoint_column(node).expect("relation endpoint");
            predicates.push(membership(Column::new(alias, column), ids));
        }
        let mut source = if relation.max_hops > 1 {
            self.multi_hop_source(&physical)?
        } else {
            self.edge_source(&physical, predicates)?
        };
        self.bind_relation_ids(index, relation, source);
        if relation.max_hops == 1 && pattern.relations.len() > 1 {
            source = self.graph.bind(source, alias);
        }
        self.join_edge(relation, source)?;
        self.push_edge_outputs(relation);
        Ok(())
    }

    fn edge_predicates(&mut self, relation: &EdgeRelation) -> Vec<Predicate> {
        let pattern = self.pattern;
        let alias = &relation.alias;
        let endpoints = [&relation.from_node, &relation.to_node];
        let (source_node, target_node) = relation.stored_endpoints();
        let mut predicates: Vec<Predicate> = relationship_kinds(alias, &relation.rel_types)
            .into_iter()
            .collect();
        predicates.extend(pattern.entity_kind(alias, source_node, SOURCE_ID_COLUMN));
        predicates.extend(pattern.entity_kind(alias, target_node, TARGET_ID_COLUMN));
        predicates.push(live(alias));
        predicates.extend(
            pattern
                .edge_column_filters(relation)
                .into_iter()
                .map(|(property, filter)| property_filter(alias, property, filter)),
        );
        predicates.extend(
            relation
                .filters
                .iter()
                .map(|(property, filter)| property_filter(alias, property, filter)),
        );
        for node in endpoints {
            for (filter_index, (property, filter)) in pattern.nodes[node].filters.iter().enumerate()
            {
                let tag = (node.clone(), property.clone(), filter_index);
                if self.tagged.contains(&tag) {
                    continue;
                }
                if let Some(predicate) = pattern.denorm_tag(relation, node, filter, alias) {
                    predicates.push(predicate);
                    self.tagged.insert(tag);
                }
            }
        }
        for node in endpoints {
            let column = relation.endpoint_column(node).expect("relation endpoint");
            predicates.extend(pattern.nodes[node].id_predicates(Column::new(alias, column)));
        }
        predicates
    }

    fn edge_source(
        &mut self,
        relation: &EdgeRelation,
        predicates: Vec<Predicate>,
    ) -> Result<RelationId> {
        let pattern = self.pattern;
        let alias = &relation.alias;
        if !relation.fk_routes.is_empty() {
            return current_edge_rows(&mut self.graph, pattern, relation, alias, predicates);
        }
        if pattern.aggregate() && pattern.relations.len() == 1 {
            let Some(table) = relation.single_edge_table() else {
                if pattern.model.supports_selective_latest_rows()
                    && predicates.iter().any(Predicate::is_selective)
                {
                    return current_edge_rows(
                        &mut self.graph,
                        pattern,
                        relation,
                        alias,
                        predicates,
                    );
                }
                let rows = plain_edge_rows(&mut self.graph, relation, true)?;
                return Ok(self.graph.filter(rows, predicates));
            };
            let key = sort_key(pattern.model, table)?;
            if pattern.model.supports_selective_latest_rows()
                && predicates
                    .iter()
                    .any(|p| p.is_selective() && !p.filters_sort_key(key, true))
            {
                return current_edge_rows(&mut self.graph, pattern, relation, alias, predicates);
            }
            let rows = plain_edge_rows(&mut self.graph, relation, false)?;
            let identity = predicates
                .iter()
                .filter(|predicate| predicate.filters_sort_key(key, true))
                .cloned()
                .collect();
            let rows = self.graph.filter(rows, identity);
            return Ok(self.graph.latest(rows, alias, key.to_vec(), predicates));
        }
        if relation.single_edge_table().is_some()
            || pattern.model.supports_selective_latest_rows()
                && predicates.iter().any(Predicate::is_selective)
        {
            return current_edge_rows(&mut self.graph, pattern, relation, alias, predicates);
        }
        let rows = plain_edge_rows(&mut self.graph, relation, true)?;
        Ok(self.graph.filter(rows, predicates))
    }

    fn join_edge(&mut self, relation: &EdgeRelation, source: RelationId) -> Result<()> {
        let alias = &relation.alias;
        let (start, end) = relation.direction.edge_columns();
        let endpoints = [(&relation.from_node, start), (&relation.to_node, end)];
        if let Some(previous) = self.root.take() {
            let (node, column, binding) = endpoints
                .iter()
                .find_map(|(node, column)| {
                    self.binding(node)
                        .cloned()
                        .map(|binding| (*node, *column, binding))
                })
                .ok_or_else(|| QueryError::Lowering("stored relation is disconnected".into()))?;
            let join_predicates = endpoints
                .iter()
                .filter(|(other, _)| *other != node)
                .filter_map(|(other, other_column)| {
                    let other = self.binding(other)?;
                    Some(column_eq(
                        Column::new(&other.alias, &other.column),
                        Column::new(alias, *other_column),
                    ))
                })
                .collect();
            self.root = Some(self.graph.join(
                previous,
                source.alias(alias),
                (
                    Column::new(&binding.alias, &binding.column),
                    Column::new(alias, column),
                ),
                join_predicates,
            ));
        } else {
            self.root = Some(source);
        }
        for (node, column) in endpoints {
            if self.binding(node).is_none() {
                self.set_binding(node, alias, column, None, None);
            }
        }
        Ok(())
    }

    fn push_edge_outputs(&mut self, relation: &EdgeRelation) {
        let alias = relation.alias.as_str();
        let column = |name: &str| OutputValue::Column(Column::new(alias, name));
        self.push_relation_outputs(
            relation,
            [
                column(RELATIONSHIP_KIND_COLUMN),
                column(SOURCE_ID_COLUMN),
                column(SOURCE_KIND_COLUMN),
                column(TARGET_ID_COLUMN),
                column(TARGET_KIND_COLUMN),
            ],
        );
        if relation.max_hops > 1 && !self.pattern.aggregate() {
            self.outputs.push(Projection::new(
                column(path_nodes_column()),
                relation.path_nodes_column(),
            ));
        }
    }
}

pub(super) fn current_edge_rows<M: OrbitQueryModel + ?Sized>(
    graph: &mut RelationGraph,
    pattern: &Pattern<'_, M>,
    relation: &EdgeRelation,
    alias: &str,
    predicates: Vec<Predicate>,
) -> Result<RelationId> {
    if !relation.fk_routes.is_empty() {
        return mixed_or_fk_edge_rows(graph, pattern, relation, alias, predicates);
    }
    let model = pattern.model;
    let owner = ReadOwner::Relationship(relation.input_index);
    if let Some(table) = relation.single_edge_table() {
        return Ok(graph.current_rows(
            table,
            alias,
            owner,
            sort_key(model, table)?,
            predicates,
            ReadScope::Edge,
        ));
    }
    edge_union(
        graph,
        &relation.edge_tables,
        alias,
        alias,
        |graph, table| {
            Ok(graph.current_rows(
                table,
                alias,
                owner.clone(),
                sort_key(model, table)?,
                predicates.clone(),
                ReadScope::Edge,
            ))
        },
    )
}

fn fk_route_matches(route: &FkEdgeRoute, predicates: &[Predicate]) -> bool {
    for pred in predicates {
        match pred {
            Predicate::EntityKind { column, entity } => {
                if column.name == SOURCE_KIND_COLUMN && route.source_kind != *entity {
                    return false;
                }
                if column.name == TARGET_KIND_COLUMN && route.target_kind != *entity {
                    return false;
                }
            }
            Predicate::RelationshipKinds { kinds, .. } => {
                if !kinds.is_empty() && !kinds.iter().any(|k| k == &route.relationship) {
                    return false;
                }
            }
            Predicate::Property { column, filter, .. }
                if column.name == RELATIONSHIP_KIND_COLUMN =>
            {
                match filter.op {
                    Some(FilterOp::Eq) => {
                        if let Some(v) = filter.value.as_ref().and_then(serde_json::Value::as_str)
                            && v != route.relationship
                        {
                            return false;
                        }
                    }
                    Some(FilterOp::Ne) => {
                        if filter.value.as_ref().and_then(serde_json::Value::as_str)
                            == Some(route.relationship.as_str())
                        {
                            return false;
                        }
                    }
                    Some(FilterOp::In) => {
                        if let Some(arr) =
                            filter.value.as_ref().and_then(serde_json::Value::as_array)
                            && !arr.is_empty()
                            && !arr
                                .iter()
                                .any(|v| v.as_str() == Some(route.relationship.as_str()))
                        {
                            return false;
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    true
}

fn pushdown_fk_predicates(
    route: &FkEdgeRoute,
    arm_alias: &str,
    predicates: &[Predicate],
) -> Vec<Predicate> {
    let (src_col, tgt_col) = if route.holder_is_source {
        (DEFAULT_PRIMARY_KEY, route.fk_column.as_str())
    } else {
        (route.fk_column.as_str(), DEFAULT_PRIMARY_KEY)
    };
    let mut arm = vec![
        live(arm_alias),
        Predicate::Property {
            column: Column::new(arm_alias, &route.fk_column),
            filter: InputFilter {
                op: Some(FilterOp::Ne),
                value: Some(serde_json::json!(0)),
                rhs_column: None,
                from_temporal_literal: false,
            },
            data_type: Some(ontology::DataType::Int),
            selective: false,
            in_sort_key: false,
            text_indexed: false,
            unique: false,
            immutable: false,
            foreign_key: true,
            null_as_epoch: NullAsEpoch {
                column: None,
                rhs: None,
            },
        },
    ];
    if let Some((disc_col, disc_vals)) = &route.type_discriminator
        && !disc_vals.is_empty()
    {
        let filter = if disc_vals.len() == 1 {
            InputFilter {
                op: Some(FilterOp::Eq),
                value: Some(serde_json::Value::String(disc_vals[0].clone())),
                rhs_column: None,
                from_temporal_literal: false,
            }
        } else {
            InputFilter {
                op: Some(FilterOp::In),
                value: Some(serde_json::Value::Array(
                    disc_vals
                        .iter()
                        .cloned()
                        .map(serde_json::Value::String)
                        .collect(),
                )),
                rhs_column: None,
                from_temporal_literal: false,
            }
        };
        arm.push(Predicate::Property {
            column: Column::new(arm_alias, disc_col),
            filter,
            data_type: Some(ontology::DataType::String),
            selective: false,
            in_sort_key: false,
            text_indexed: false,
            unique: false,
            immutable: false,
            foreign_key: false,
            null_as_epoch: NullAsEpoch {
                column: None,
                rhs: None,
            },
        });
    }
    for pred in predicates {
        match pred {
            Predicate::Ids { column, values } => {
                if column.name == SOURCE_ID_COLUMN {
                    arm.push(Predicate::Ids {
                        column: Column::new(arm_alias, src_col),
                        values: values.clone(),
                    });
                } else if column.name == TARGET_ID_COLUMN {
                    arm.push(Predicate::Ids {
                        column: Column::new(arm_alias, tgt_col),
                        values: values.clone(),
                    });
                }
            }
            Predicate::IdRange { column, start, end } => {
                if column.name == SOURCE_ID_COLUMN {
                    arm.push(Predicate::IdRange {
                        column: Column::new(arm_alias, src_col),
                        start: *start,
                        end: *end,
                    });
                } else if column.name == TARGET_ID_COLUMN {
                    arm.push(Predicate::IdRange {
                        column: Column::new(arm_alias, tgt_col),
                        start: *start,
                        end: *end,
                    });
                }
            }
            Predicate::Membership {
                columns,
                relation,
                keys,
            } if columns.len() == 1 => {
                if columns[0].name == SOURCE_ID_COLUMN {
                    arm.push(Predicate::Membership {
                        columns: vec![Column::new(arm_alias, src_col)],
                        relation: *relation,
                        keys: keys.clone(),
                    });
                } else if columns[0].name == TARGET_ID_COLUMN {
                    arm.push(Predicate::Membership {
                        columns: vec![Column::new(arm_alias, tgt_col)],
                        relation: *relation,
                        keys: keys.clone(),
                    });
                }
            }
            _ => {}
        }
    }
    arm
}

fn mixed_or_fk_edge_rows<M: OrbitQueryModel + ?Sized>(
    graph: &mut RelationGraph,
    pattern: &Pattern<'_, M>,
    relation: &EdgeRelation,
    alias: &str,
    predicates: Vec<Predicate>,
) -> Result<RelationId> {
    let model = pattern.model;
    let owner = ReadOwner::Relationship(relation.input_index);
    let mut routes: Vec<RelationRef> = Vec::new();

    for (i, fk_route) in relation.fk_routes.iter().enumerate() {
        if !fk_route_matches(fk_route, &predicates) {
            continue;
        }
        let arm_alias = format!("{alias}_fk_{i}");
        let arm_predicates = pushdown_fk_predicates(fk_route, &arm_alias, &predicates);
        let scope = if fk_route.holder_has_tp {
            ReadScope::HighFanOut
        } else {
            ReadScope::Unscoped
        };
        let rows = graph.current_rows(
            &fk_route.holder_table,
            &arm_alias,
            owner.clone(),
            sort_key(model, &fk_route.holder_table)?,
            arm_predicates,
            scope,
        );
        let (src_col, tgt_col) = if fk_route.holder_is_source {
            (DEFAULT_PRIMARY_KEY, fk_route.fk_column.as_str())
        } else {
            (fk_route.fk_column.as_str(), DEFAULT_PRIMARY_KEY)
        };
        let tp_val = if fk_route.holder_has_tp {
            OutputValue::Column(Column::new(&arm_alias, TRAVERSAL_PATH_COLUMN))
        } else {
            OutputValue::Text(String::new())
        };
        let outputs = vec![
            Projection::new(tp_val, TRAVERSAL_PATH_COLUMN),
            Projection::new(
                OutputValue::Text(fk_route.relationship.clone()),
                RELATIONSHIP_KIND_COLUMN,
            ),
            Projection::new(
                OutputValue::Column(Column::new(&arm_alias, src_col)),
                SOURCE_ID_COLUMN,
            ),
            Projection::new(
                OutputValue::Text(fk_route.source_kind.clone()),
                SOURCE_KIND_COLUMN,
            ),
            Projection::new(
                OutputValue::Column(Column::new(&arm_alias, tgt_col)),
                TARGET_ID_COLUMN,
            ),
            Projection::new(
                OutputValue::Text(fk_route.target_kind.clone()),
                TARGET_KIND_COLUMN,
            ),
            Projection::col(&arm_alias, DELETED_COLUMN),
        ];
        routes.push(graph.project(rows, outputs).into());
    }

    for table in &relation.edge_table_routes {
        let mut arm_preds: Vec<Predicate> = predicates
            .iter()
            .filter(|p| !matches!(p, Predicate::RelationshipKinds { .. }))
            .cloned()
            .collect();
        if !relation.edge_table_kinds.is_empty() {
            arm_preds.extend(relationship_kinds(alias, &relation.edge_table_kinds));
        }
        let rows = graph.current_rows(
            table,
            alias,
            owner.clone(),
            sort_key(model, table)?,
            arm_preds,
            ReadScope::Edge,
        );
        let outputs: Vec<Projection> = EDGE_RESERVED_COLUMNS
            .iter()
            .chain([&DELETED_COLUMN])
            .map(|column| Projection::col(alias, column))
            .collect();
        routes.push(graph.project(rows, outputs).into());
    }

    if routes.is_empty() {
        let fallback = relation
            .edge_tables
            .first()
            .map(String::as_str)
            .unwrap_or_else(|| model.default_edge_table());
        return Ok(graph.current_rows(
            fallback,
            alias,
            owner,
            sort_key(model, fallback)?,
            predicates,
            ReadScope::Edge,
        ));
    }

    let union = graph.union_all(routes, alias);
    Ok(graph.filter(union, predicates))
}

fn plain_edge_rows(
    graph: &mut RelationGraph,
    relation: &EdgeRelation,
    final_: bool,
) -> Result<RelationId> {
    let alias = &relation.alias;
    let owner = ReadOwner::Relationship(relation.input_index);
    if let Some(table) = relation.single_edge_table() {
        let read = graph.read(table, alias, final_);
        return Ok(graph.owned(read, owner, alias));
    }
    let route_alias = union_arm_alias(alias);
    edge_union(
        graph,
        &relation.edge_tables,
        alias,
        &route_alias,
        |graph, table| {
            let read = graph.read(table, &route_alias, final_);
            Ok(graph.owned(read, owner.clone(), &route_alias))
        },
    )
}

fn edge_union(
    graph: &mut RelationGraph,
    tables: &[String],
    alias: &str,
    route_alias: &str,
    mut route: impl FnMut(&mut RelationGraph, &str) -> Result<RelationId>,
) -> Result<RelationId> {
    let mut routes = Vec::new();
    for table in tables {
        let rows = route(graph, table)?;
        let outputs = EDGE_RESERVED_COLUMNS
            .iter()
            .chain([&SOURCE_TAGS_COLUMN, &TARGET_TAGS_COLUMN, &DELETED_COLUMN])
            .map(|column| Projection::col(route_alias, column))
            .collect();
        routes.push(graph.project(rows, outputs).into());
    }
    Ok(graph.union_all(routes, alias))
}
