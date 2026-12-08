use query_data_model::{Endpoint, OrbitQueryModel};

use super::EdgeTableConfig;
use crate::error::{QueryError, Result};
use crate::input::*;
use crate::passes::plan::{NodePlan, Plan};

#[derive(Clone)]
pub struct PathFkEdge {
    pub relationship: String,
    pub source_kind: String,
    pub target_kind: String,
    pub holder_table: String,
    pub holder_sort_key: Vec<String>,
    pub holder_is_source: bool,
    pub fk_column: String,
    pub holder_has_tp: bool,
    pub type_discriminator: Option<(String, Vec<String>)>,
}

pub struct PathFinding {
    pub start: String,
    pub end: String,
    pub max_depth: u32,
    pub forward_depth: u32,
    pub backward_depth: u32,
    pub edge: EdgeTableConfig,
    pub fk_edges: Vec<PathFkEdge>,
    pub scoped_by_tp: bool,
}

pub(crate) fn plan<M: OrbitQueryModel + ?Sized>(
    input: &Input,
    model: &M,
) -> Result<Plan<PathFinding>> {
    let path = input
        .path
        .as_ref()
        .ok_or_else(|| QueryError::Lowering("path config missing".into()))?;
    let node = |alias: &str| {
        input
            .node(alias)
            .ok_or_else(|| QueryError::Lowering(format!("node '{alias}' not found")))
    };
    let start_node = node(&path.from)?;
    let end_node = node(&path.to)?;
    let start = NodePlan::resolve(start_node, model)?;
    let end = NodePlan::resolve(end_node, model)?;

    let graph = model.graph();
    let rel_names: Vec<&str> = if path.rel_types.is_empty() {
        graph.relationships().map(|rel| rel.name.as_str()).collect()
    } else {
        path.rel_types.iter().map(String::as_str).collect()
    };

    let mut fk_edges = Vec::new();
    let mut edge_tables = std::collections::BTreeSet::new();
    for &rel_name in &rel_names {
        let Some(rel_id) = graph.relationship_id(rel_name) else {
            continue;
        };
        for &variant_id in &graph.relationship(rel_id).variants {
            let Some(route) = model.variant_route_by_id(variant_id) else {
                continue;
            };
            let variant = graph.variant(variant_id);
            let source_kind = graph.entity(variant.source).name.clone();
            let target_kind = graph.entity(variant.target).name.clone();
            if let Some(fk) = &route.foreign_key {
                let Some(fk_col) = model.property_column(fk.property) else {
                    continue;
                };
                let holder_is_source = fk.holder == Endpoint::Source;
                let holder_kind = if holder_is_source {
                    &source_kind
                } else {
                    &target_kind
                };
                let Some(holder_table) = model.entity_table(holder_kind) else {
                    continue;
                };
                let holder_has_tp = model.entity_has_traversal_path(holder_kind);
                let holder_sort_key = super::super::sort_key(model, holder_table)?.to_vec();
                let holder_table = holder_table.to_string();
                let fk_column = fk_col.to_string();
                let type_discriminator = fk.type_discriminator.as_ref().and_then(|(prop, vals)| {
                    Some((model.property_column(*prop)?.to_string(), vals.clone()))
                });
                fk_edges.push(PathFkEdge {
                    relationship: rel_name.to_string(),
                    source_kind,
                    target_kind,
                    holder_table,
                    holder_sort_key,
                    holder_is_source,
                    fk_column,
                    holder_has_tp,
                    type_discriminator,
                });
            } else {
                edge_tables.insert(route.table.clone());
            }
        }
    }

    let mut edge = EdgeTableConfig::from_model(model, &path.rel_types);
    edge.tables = edge_tables.into_iter().collect();

    let max_depth = path.max_depth;
    let mut plan = Plan::new(PathFinding {
        start: start.alias.clone(),
        end: end.alias.clone(),
        max_depth,
        forward_depth: max_depth / 2 + max_depth % 2,
        backward_depth: if max_depth >= 2 { max_depth / 2 } else { 0 },
        edge,
        fk_edges,
        scoped_by_tp: start.has_traversal_path && end.has_traversal_path,
    });
    plan.nodes.insert(start.alias.clone(), start);
    plan.nodes.insert(end.alias.clone(), end);
    Ok(plan)
}
