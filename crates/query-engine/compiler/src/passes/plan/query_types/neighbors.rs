use ontology::constants::*;
use query_data_model::{DenormalizedDirection, Endpoint, OrbitQueryModel, RelationshipId};

use super::EdgeTableConfig;
use crate::constants::neighbor_edge_alias;
use crate::error::{QueryError, Result};
use crate::input::*;
use crate::passes::plan::filters::{BoundFilter, denormalized_facts, lowerable_denorm};
use crate::passes::plan::{NodePlan, Plan};

#[derive(Clone)]
pub struct CenterFkArm {
    pub relationship: String,
    pub neighbor_entity: String,
    pub is_outgoing: bool,
    pub fk_column: String,
    pub type_discriminator: Option<(String, Vec<String>)>,
    pub neighbor_uses_center_path: bool,
}

#[derive(Clone)]
pub struct RemoteFkArm {
    pub relationship: String,
    pub neighbor_entity: String,
    pub neighbor_table: String,
    pub neighbor_sort_key: Vec<String>,
    pub neighbor_has_tp: bool,
    pub is_outgoing: bool,
    pub fk_column: String,
    pub type_discriminator: Option<(String, Vec<String>)>,
    pub scope_preserving: bool,
}

pub struct Neighbors {
    pub center: String,
    pub direction: Direction,
    pub edge: EdgeTableConfig,
    pub has_non_denorm: bool,
    pub fused_table: Option<String>,
    pub final_edge_tables: Vec<String>,
    pub outgoing_kinds: Vec<String>,
    pub incoming_kinds: Vec<String>,
    pub has_edge_outgoing: bool,
    pub has_edge_incoming: bool,
    pub incoming_scope_preserving: Vec<String>,
    pub incoming_cross_scope: Vec<String>,
    pub outgoing_scope_preserving: Vec<String>,
    pub outgoing_cross_scope: Vec<String>,
    pub outgoing_neighbor_paths: Vec<(String, String)>,
    pub incoming_neighbor_paths: Vec<(String, String)>,
    pub center_sort_key: Vec<String>,
    pub center_fk_arms: Vec<CenterFkArm>,
    pub remote_fk_arms: Vec<RemoteFkArm>,
}

pub(crate) fn plan<M: OrbitQueryModel + ?Sized>(
    input: &Input,
    model: &M,
) -> Result<Plan<Neighbors>> {
    let config = input
        .neighbors
        .as_ref()
        .ok_or_else(|| QueryError::Lowering("neighbors config missing".into()))?;
    let [center_node] = input.nodes.as_slice() else {
        return Err(QueryError::Lowering(
            "neighbors query requires exactly one node".into(),
        ));
    };
    let center_entity = center_node
        .entity
        .as_deref()
        .ok_or_else(|| QueryError::Lowering("neighbors center has no entity".into()))?;
    let center_entity_id = model
        .entity(center_entity)
        .map(|entity| entity.id)
        .ok_or_else(|| QueryError::Lowering("neighbors center entity is unknown".into()))?;
    let center = NodePlan::resolve(center_node, model)?;
    let denormalized = denormalized_facts(input, model);

    let relationships: Vec<&str> = if config.rel_types.is_empty() {
        model
            .graph()
            .relationships()
            .map(|relationship| relationship.name.as_str())
            .collect()
    } else {
        config.rel_types.iter().map(String::as_str).collect()
    };

    let want_outgoing = config.direction != Direction::Incoming;
    let want_incoming = config.direction != Direction::Outgoing;

    let mut center_fk_arms: Vec<CenterFkArm> = Vec::new();
    let mut remote_fk_arms: Vec<RemoteFkArm> = Vec::new();
    let mut edge_out_rels: Vec<&str> = Vec::new();
    let mut edge_in_rels: Vec<&str> = Vec::new();
    let mut edge_out_tables: Vec<String> = Vec::new();
    let mut edge_in_tables: Vec<String> = Vec::new();

    let graph = model.graph();
    for &rel_name in &relationships {
        let Some(rel_id) = graph.relationship_id(rel_name) else {
            continue;
        };
        for &variant_id in &graph.relationship(rel_id).variants {
            let variant = graph.variant(variant_id);
            let Some(route) = model.variant_route_by_id(variant_id) else {
                continue;
            };
            let source_name = &graph.entity(variant.source).name;
            let target_name = &graph.entity(variant.target).name;

            for (is_outgoing, matches_dir, center_side) in [
                (
                    true,
                    want_outgoing && variant.source == center_entity_id,
                    Endpoint::Source,
                ),
                (
                    false,
                    want_incoming && variant.target == center_entity_id,
                    Endpoint::Target,
                ),
            ] {
                if !matches_dir {
                    continue;
                }
                let neighbor_id = if is_outgoing {
                    variant.target
                } else {
                    variant.source
                };
                let neighbor_name = &graph.entity(neighbor_id).name;

                if let Some(fk) = &route.foreign_key {
                    let Some(fk_col) = model.property_column(fk.property) else {
                        continue;
                    };
                    let type_discriminator =
                        fk.type_discriminator.as_ref().and_then(|(prop, vals)| {
                            Some((model.property_column(*prop)?.to_string(), vals.clone()))
                        });
                    let scope = model.variant_scope(rel_name, source_name, target_name);
                    if fk.holder == center_side {
                        let neighbor_uses_center_path = scope.is_some_and(|s| {
                            if is_outgoing {
                                s.edge_path_is_target_path()
                            } else {
                                s.edge_path_is_source_path()
                            }
                        });
                        center_fk_arms.push(CenterFkArm {
                            relationship: rel_name.to_string(),
                            neighbor_entity: neighbor_name.clone(),
                            is_outgoing,
                            fk_column: fk_col.to_string(),
                            type_discriminator,
                            neighbor_uses_center_path,
                        });
                    } else {
                        let Some(neighbor_table) = model.entity_table(neighbor_name) else {
                            continue;
                        };
                        let neighbor_has_tp = model.entity_has_traversal_path(neighbor_name);
                        let scope_preserving = scope.is_some_and(|s| {
                            if is_outgoing {
                                s.propagates_to_source(rel_name, source_name)
                                    || s.edge_path_is_source_path()
                            } else {
                                s.is_scope_preserving()
                            }
                        });
                        let neighbor_sort_key =
                            super::super::sort_key(model, neighbor_table)?.to_vec();
                        remote_fk_arms.push(RemoteFkArm {
                            relationship: rel_name.to_string(),
                            neighbor_entity: neighbor_name.clone(),
                            neighbor_table: neighbor_table.to_string(),
                            neighbor_sort_key,
                            neighbor_has_tp,
                            is_outgoing,
                            fk_column: fk_col.to_string(),
                            type_discriminator,
                            scope_preserving,
                        });
                    }
                } else if is_outgoing {
                    if !edge_out_rels.contains(&rel_name) {
                        edge_out_rels.push(rel_name);
                    }
                    if !edge_out_tables.contains(&route.table) {
                        edge_out_tables.push(route.table.clone());
                    }
                } else {
                    if !edge_in_rels.contains(&rel_name) {
                        edge_in_rels.push(rel_name);
                    }
                    if !edge_in_tables.contains(&route.table) {
                        edge_in_tables.push(route.table.clone());
                    }
                }
            }
        }
    }

    edge_out_tables.sort();
    edge_out_tables.dedup();
    edge_in_tables.sort();
    edge_in_tables.dedup();

    let outgoing_relationships: Vec<RelationshipId> = edge_out_rels
        .iter()
        .filter_map(|rel| graph.relationship_id(rel))
        .collect();
    let incoming_relationships: Vec<RelationshipId> = edge_in_rels
        .iter()
        .filter_map(|rel| graph.relationship_id(rel))
        .collect();

    let has_any_outgoing = !edge_out_rels.is_empty()
        || center_fk_arms.iter().any(|a| a.is_outgoing)
        || remote_fk_arms.iter().any(|a| a.is_outgoing);
    let has_any_incoming = !edge_in_rels.is_empty()
        || center_fk_arms.iter().any(|a| !a.is_outgoing)
        || remote_fk_arms.iter().any(|a| !a.is_outgoing);

    let direction = match (config.direction, !has_any_outgoing, !has_any_incoming) {
        (Direction::Both, false, true) => Direction::Outgoing,
        (Direction::Both, true, false) => Direction::Incoming,
        (direction, _, _) => direction,
    };

    let neighbor_paths = |source: bool| {
        let mut pairs = Vec::new();
        let rels = if source {
            &edge_out_rels
        } else {
            &edge_in_rels
        };
        for &relationship in rels {
            let Some(rel_id) = graph.relationship_id(relationship) else {
                continue;
            };
            for &variant_id in &graph.relationship(rel_id).variants {
                if model
                    .variant_route_by_id(variant_id)
                    .is_none_or(|r| r.foreign_key.is_some())
                {
                    continue;
                }
                let variant = graph.variant(variant_id);
                let (center_id, neighbor) = if source {
                    (variant.source, variant.target)
                } else {
                    (variant.target, variant.source)
                };
                if center_id != center_entity_id {
                    continue;
                }
                let source_name = &graph.entity(variant.source).name;
                let target_name = &graph.entity(variant.target).name;
                let owned = model
                    .variant_scope(relationship, source_name, target_name)
                    .is_some_and(|scope| {
                        if source {
                            scope.edge_path_is_target_path()
                        } else {
                            scope.edge_path_is_source_path()
                        }
                    });
                if owned {
                    pairs.push((
                        relationship.to_string(),
                        graph.entity(neighbor).name.clone(),
                    ));
                }
            }
        }
        pairs
    };

    let split_by_path = |kinds: &[&str], center_is_target: bool| {
        let (mut carrying, mut rest) = (Vec::new(), Vec::new());
        for &relationship in kinds {
            let Some(rel_id) = graph.relationship_id(relationship) else {
                continue;
            };
            let mut found = false;
            let mut carries = true;
            for &variant_id in &graph.relationship(rel_id).variants {
                if model
                    .variant_route_by_id(variant_id)
                    .is_none_or(|r| r.foreign_key.is_some())
                {
                    continue;
                }
                let variant = graph.variant(variant_id);
                let matches = if center_is_target {
                    variant.target == center_entity_id
                } else {
                    variant.source == center_entity_id
                };
                if !matches {
                    continue;
                }
                found = true;
                let source = &graph.entity(variant.source).name;
                let target = &graph.entity(variant.target).name;
                carries &= model
                    .variant_scope(relationship, source, target)
                    .is_some_and(|scope| {
                        if center_is_target {
                            scope.is_scope_preserving()
                        } else {
                            scope.propagates_to_source(relationship, source)
                                || scope.edge_path_is_source_path()
                        }
                    });
            }
            match found && carries {
                true => carrying.push(relationship.to_string()),
                false => rest.push(relationship.to_string()),
            }
        }
        (carrying, rest)
    };

    let (incoming_scope_preserving, incoming_cross_scope) = split_by_path(&edge_in_rels, true);
    let (outgoing_scope_preserving, outgoing_cross_scope) = split_by_path(&edge_out_rels, false);

    let covered = |filter: &BoundFilter,
                   direction: DenormalizedDirection,
                   relationships: &[RelationshipId]| {
        relationships.is_empty()
            || lowerable_denorm(filter, direction, &denormalized).is_some_and(|facts| {
                relationships.iter().all(|relationship| {
                    model
                        .relationship_routes(
                            model.graph().relationship(*relationship).name.as_str(),
                        )
                        .into_iter()
                        .any(|route| {
                            route.source_entities().any(|source| {
                                route.target_entities().any(|target| {
                                    facts.variants.contains(&(*relationship, source, target))
                                })
                            })
                        })
                })
            })
    };
    let has_fk_arms = !center_fk_arms.is_empty() || !remote_fk_arms.is_empty();
    let has_non_denorm = center.id_range.is_some()
        || (!center.filters.is_empty() && has_fk_arms)
        || center.filters.iter().any(|(_, filter)| {
            (direction != Direction::Incoming
                && !covered(
                    filter,
                    DenormalizedDirection::Source,
                    &outgoing_relationships,
                ))
                || (direction != Direction::Outgoing
                    && !covered(
                        filter,
                        DenormalizedDirection::Target,
                        &incoming_relationships,
                    ))
        });

    let mut edge = EdgeTableConfig::from_model(model, &config.rel_types);
    if !edge_out_tables.is_empty() {
        edge.outgoing_tables = edge_out_tables.clone();
    }
    if !edge_in_tables.is_empty() {
        edge.incoming_tables = edge_in_tables.clone();
    }
    let mut tables = edge_out_tables.clone();
    tables.extend(edge_in_tables.iter().cloned());
    tables.sort();
    tables.dedup();
    let final_edge_tables: Vec<String> = tables
        .iter()
        .filter(|t| !model.in_sort_key(t, SOURCE_ID_COLUMN))
        .cloned()
        .collect();
    let fused_table = (direction == Direction::Both
        && !has_non_denorm
        && !has_fk_arms
        && center.node_ids.len() != 1
        && center.uses_default_pk()
        && tables.len() == 1
        && model.in_sort_key(&tables[0], ontology::constants::SOURCE_ID_COLUMN))
    .then(|| tables.remove(0));

    let outgoing_kinds: Vec<String> = edge_out_rels.iter().map(|s| (*s).to_string()).collect();
    let incoming_kinds: Vec<String> = edge_in_rels.iter().map(|s| (*s).to_string()).collect();

    let mut plan = Plan::new(Neighbors {
        center: center.alias.clone(),
        direction,
        edge,
        has_non_denorm,
        fused_table,
        final_edge_tables,
        has_edge_outgoing: !edge_out_rels.is_empty(),
        has_edge_incoming: !edge_in_rels.is_empty(),
        outgoing_kinds,
        incoming_kinds,
        incoming_scope_preserving,
        incoming_cross_scope,
        outgoing_scope_preserving,
        outgoing_cross_scope,
        outgoing_neighbor_paths: neighbor_paths(true),
        incoming_neighbor_paths: neighbor_paths(false),
        center_sort_key: match center.table.as_deref() {
            Some(table) => super::super::sort_key(model, table)?.to_vec(),
            None => Vec::new(),
        },
        center_fk_arms,
        remote_fk_arms,
    });
    plan.node_edge_mappings.insert(
        center.alias.clone(),
        (
            neighbor_edge_alias().to_string(),
            SOURCE_ID_COLUMN.to_string(),
        ),
    );
    plan.nodes.insert(center.alias.clone(), center);
    plan.denormalized = denormalized;
    Ok(plan)
}
