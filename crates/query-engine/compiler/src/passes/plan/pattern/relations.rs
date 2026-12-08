use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};

use query_data_model::OrbitQueryModel;

use super::{EdgeRelation, Fk, FkEdgeRoute, NodePlan};
use crate::constants::{EDGE_PATH_NODES_SUFFIX, edge_column_prefix, edge_relation_alias};
use crate::error::{QueryError, Result};
use crate::input::*;
use crate::passes::plan::filters::{FilterOwner, ordered_filters};

impl EdgeRelation {
    pub(super) fn reversed(&self) -> Self {
        let mut relation = self.clone();
        std::mem::swap(&mut relation.from_node, &mut relation.to_node);
        relation.direction = match relation.direction {
            Direction::Outgoing => Direction::Incoming,
            Direction::Incoming => Direction::Outgoing,
            Direction::Both => Direction::Both,
        };
        relation
    }

    pub fn single_edge_table(&self) -> Option<&str> {
        let [table] = self.edge_tables.as_slice() else {
            return None;
        };
        Some(table)
    }

    pub fn column_prefix(&self) -> String {
        edge_column_prefix(self.input_index, self.max_hops > 1)
    }

    pub fn path_nodes_column(&self) -> String {
        format!("{}{EDGE_PATH_NODES_SUFFIX}", self.column_prefix())
    }

    pub(super) fn endpoint_column(&self, node: &str) -> Option<&'static str> {
        let (start, end) = self.direction.edge_columns();
        if self.from_node == node {
            Some(start)
        } else if self.to_node == node {
            Some(end)
        } else {
            None
        }
    }

    pub(super) fn stored_endpoints(&self) -> (&str, &str) {
        self.direction
            .stored_order(self.from_node.as_str(), self.to_node.as_str())
    }

    pub(super) fn other_end(&self, node: &str) -> &str {
        if self.from_node == node {
            &self.to_node
        } else {
            &self.from_node
        }
    }
}

pub(super) fn build_relations<M>(
    input: &Input,
    model: &M,
    nodes: &HashMap<String, NodePlan>,
) -> Vec<EdgeRelation>
where
    M: OrbitQueryModel + ?Sized,
{
    input
        .relationships
        .iter()
        .enumerate()
        .map(|(input_index, relationship)| {
            let (source_node, target_node) = relationship
                .direction
                .stored_order(&relationship.from, &relationship.to);
            let source = input.entity_of(source_node).unwrap_or_default();
            let target = input.entity_of(target_node).unwrap_or_default();
            let mut edge_tables = if relationship.hops.max > 1 {
                model.relationship_tables(&relationship.types)
            } else {
                let mut tables =
                    model.relationship_tables_between(&relationship.types, source, target);
                if relationship.direction == Direction::Both {
                    tables.extend(model.relationship_tables_between(
                        &relationship.types,
                        target,
                        source,
                    ));
                    tables.sort();
                    tables.dedup();
                }
                tables
            };
            if edge_tables.is_empty() {
                edge_tables = model.relationship_tables(&relationship.types);
            }
            if edge_tables.is_empty() {
                edge_tables.push(model.default_edge_table().to_string());
            }
            let (start, end) = relationship.direction.edge_columns();
            let pinned: Vec<&str> = [(&relationship.from, start), (&relationship.to, end)]
                .into_iter()
                .filter(|(node, _)| {
                    relationship.hops.max == 1
                        && nodes.get(node.as_str()).is_some_and(NodePlan::is_pinned)
                })
                .map(|(_, column)| column)
                .collect();
            select_edge_layouts(model, &mut edge_tables, &pinned);
            let fk = (relationship.hops.max == 1
                && relationship.filters.is_empty()
                && !input.references(&PredicateTarget::Relationship(input_index))
                && relationship.direction != Direction::Both)
                .then(|| {
                    let foreign_key = model.foreign_key(&relationship.types, source, target)?;
                    let column = model.property_column(foreign_key.property)?.to_string();
                    model.property_column(foreign_key.referenced_key)?;
                    let type_discriminator =
                        foreign_key
                            .type_discriminator
                            .as_ref()
                            .and_then(|(prop, values)| {
                                Some((model.property_column(*prop)?.to_string(), values.clone()))
                            });
                    let node = match foreign_key.holder {
                        query_data_model::Endpoint::Source => source_node.clone(),
                        query_data_model::Endpoint::Target => target_node.clone(),
                    };
                    model.entity_table(input.entity_of(&node)?)?;
                    Some(Fk {
                        node,
                        column,
                        type_discriminator,
                    })
                })
                .flatten();
            let (fk_routes, edge_table_routes, edge_table_kinds) = if fk.is_some() {
                (Vec::new(), edge_tables.clone(), Vec::new())
            } else {
                collect_virtual_and_edge_routes(
                    model,
                    &relationship.types,
                    model.graph().entity_id(source),
                    model.graph().entity_id(target),
                    relationship.direction,
                    relationship.hops.max > 1,
                )
            };
            let filters = ordered_filters(
                &relationship.filters,
                FilterOwner::Tables(&edge_tables),
                model,
            );
            EdgeRelation {
                input_index,
                rel_types: relationship.types.clone(),
                relationships: relationship
                    .types
                    .iter()
                    .filter_map(|kind| model.graph().relationship_id(kind))
                    .collect(),
                alias: edge_relation_alias(input_index),
                source_entity: model.graph().entity_id(source),
                target_entity: model.graph().entity_id(target),
                from_node: relationship.from.clone(),
                to_node: relationship.to.clone(),
                direction: relationship.direction,
                min_hops: relationship.hops.min,
                max_hops: relationship.hops.max,
                filters,
                edge_tables,
                edge_table_routes,
                edge_table_kinds,
                fk_routes,
                fk,
            }
        })
        .collect()
}

pub(super) fn select_edge_layouts(
    model: &(impl OrbitQueryModel + ?Sized),
    tables: &mut [String],
    endpoints: &[&str],
) {
    if endpoints.is_empty() {
        return;
    }
    for table in tables {
        let selected = std::iter::once(table.as_str())
            .chain(model.equivalent_layouts(table))
            .min_by_key(|layout| {
                model.table_sort_key(layout).map_or(usize::MAX, |key| {
                    endpoints
                        .iter()
                        .filter_map(|endpoint| key.iter().position(|column| column == endpoint))
                        .min()
                        .unwrap_or(usize::MAX)
                })
            });
        if let Some(selected) = selected {
            *table = selected.to_string();
        }
    }
}

pub(super) fn linearize_relations(
    relations: &mut [EdgeRelation],
    nodes: &HashMap<String, NodePlan>,
) -> Result<()> {
    if relations.is_empty() {
        return Ok(());
    }
    let first = relations
        .iter()
        .enumerate()
        .min_by_key(|(index, relation)| (Reverse(relation_selectivity(relation, nodes)), *index))
        .map(|(index, _)| index)
        .unwrap_or_default();
    relations.swap(0, first);
    let first = &relations[0];
    let mut reached = HashSet::from([first.from_node.clone(), first.to_node.clone()]);
    for index in 1..relations.len() {
        let last = &relations[index - 1];
        let connected_to_last = |candidate: usize| {
            [
                &relations[candidate].from_node,
                &relations[candidate].to_node,
            ]
            .into_iter()
            .any(|node| node == &last.from_node || node == &last.to_node)
        };
        let next = (index..relations.len())
            .filter(|candidate| {
                reached.contains(&relations[*candidate].from_node)
                    || reached.contains(&relations[*candidate].to_node)
            })
            .min_by_key(|candidate| {
                (
                    Reverse(relation_selectivity(&relations[*candidate], nodes)),
                    Reverse(connected_to_last(*candidate)),
                    *candidate,
                )
            })
            .ok_or_else(|| {
                QueryError::Validation("relationships must form a connected tree".into())
            })?;
        relations[index..=next].rotate_right(1);
        reached.insert(relations[index].from_node.clone());
        reached.insert(relations[index].to_node.clone());
    }
    Ok(())
}

fn relation_selectivity(relation: &EdgeRelation, nodes: &HashMap<String, NodePlan>) -> u8 {
    let endpoint = [&relation.from_node, &relation.to_node]
        .into_iter()
        .filter_map(|node| nodes.get(node))
        .map(|node| {
            if node.is_pinned() {
                2
            } else if node.filters.iter().any(|(_, filter)| filter.is_selective()) {
                1
            } else {
                0
            }
        })
        .max()
        .unwrap_or_default();
    endpoint.max(u8::from(
        relation
            .filters
            .iter()
            .any(|(_, filter)| filter.is_selective()),
    ))
}

fn collect_virtual_and_edge_routes<M: OrbitQueryModel + ?Sized>(
    model: &M,
    rel_types: &[String],
    source_entity: Option<query_data_model::EntityId>,
    target_entity: Option<query_data_model::EntityId>,
    direction: Direction,
    multi_hop: bool,
) -> (Vec<FkEdgeRoute>, Vec<String>, Vec<String>) {
    let graph = model.graph();
    let allowed_rels: Vec<query_data_model::RelationshipId> = if rel_types.is_empty() {
        graph.relationships().map(|r| r.id).collect()
    } else {
        rel_types
            .iter()
            .filter_map(|name| graph.relationship_id(name))
            .collect()
    };

    let all_variants: Vec<(
        query_data_model::RelationshipId,
        query_data_model::RelationshipVariantId,
    )> = allowed_rels
        .iter()
        .flat_map(|&rel_id| {
            graph
                .relationship(rel_id)
                .variants
                .iter()
                .copied()
                .map(move |vid| (rel_id, vid))
        })
        .collect();

    let matching_variants: Vec<(
        query_data_model::RelationshipId,
        query_data_model::RelationshipVariantId,
    )> = if multi_hop {
        let reach = |start: query_data_model::EntityId, forward: bool, undirected: bool| {
            let mut visited = HashSet::from([start]);
            let mut queue = std::collections::VecDeque::from([start]);
            while let Some(curr) = queue.pop_front() {
                for &(_, vid) in &all_variants {
                    let v = graph.variant(vid);
                    if (forward || undirected) && v.source == curr && visited.insert(v.target) {
                        queue.push_back(v.target);
                    }
                    if (!forward || undirected) && v.target == curr && visited.insert(v.source) {
                        queue.push_back(v.source);
                    }
                }
            }
            visited
        };
        let undirected = direction == Direction::Both;
        let fwd = source_entity.map(|s| reach(s, true, undirected));
        let bwd = target_entity.map(|t| reach(t, false, undirected));
        all_variants
            .into_iter()
            .filter(|&(_, vid)| {
                let v = graph.variant(vid);
                if undirected {
                    let ok_fwd = fwd
                        .as_ref()
                        .is_none_or(|set| set.contains(&v.source) && set.contains(&v.target));
                    let ok_bwd = bwd
                        .as_ref()
                        .is_none_or(|set| set.contains(&v.source) && set.contains(&v.target));
                    ok_fwd && ok_bwd
                } else {
                    let ok_fwd = fwd.as_ref().is_none_or(|set| set.contains(&v.source));
                    let ok_bwd = bwd.as_ref().is_none_or(|set| set.contains(&v.target));
                    ok_fwd && ok_bwd
                }
            })
            .collect()
    } else {
        all_variants
            .into_iter()
            .filter(|&(_, vid)| {
                let v = graph.variant(vid);
                let fwd = source_entity.is_none_or(|s| v.source == s)
                    && target_entity.is_none_or(|t| v.target == t);
                let rev = direction == Direction::Both
                    && source_entity.is_none_or(|s| v.target == s)
                    && target_entity.is_none_or(|t| v.source == t);
                fwd || rev
            })
            .collect()
    };

    let mut fk_routes = Vec::new();
    let mut edge_tables = std::collections::BTreeSet::new();
    let mut edge_kinds = std::collections::BTreeSet::new();
    for (rel_id, vid) in matching_variants {
        let Some(route) = model.variant_route_by_id(vid) else {
            continue;
        };
        let variant = graph.variant(vid);
        let rel_name = &graph.relationship(rel_id).name;
        if let Some(fk) = &route.foreign_key {
            let holder_is_source = fk.holder == query_data_model::Endpoint::Source;
            let holder_entity = if holder_is_source {
                variant.source
            } else {
                variant.target
            };
            let holder_name = &graph.entity(holder_entity).name;
            let Some(holder_table) = model.entity_table(holder_name) else {
                continue;
            };
            let Some(fk_column) = model.property_column(fk.property) else {
                continue;
            };
            let type_discriminator = fk.type_discriminator.as_ref().and_then(|(prop, values)| {
                Some((model.property_column(*prop)?.to_string(), values.clone()))
            });
            fk_routes.push(FkEdgeRoute {
                relationship: rel_name.clone(),
                source_kind: graph.entity(variant.source).name.clone(),
                target_kind: graph.entity(variant.target).name.clone(),
                holder_table: holder_table.to_string(),
                holder_is_source,
                fk_column: fk_column.to_string(),
                holder_has_tp: model.entity_has_traversal_path(holder_name),
                type_discriminator,
            });
        } else {
            edge_tables.insert(route.table.clone());
            edge_kinds.insert(rel_name.clone());
        }
    }

    (
        fk_routes,
        edge_tables.into_iter().collect(),
        edge_kinds.into_iter().collect(),
    )
}
