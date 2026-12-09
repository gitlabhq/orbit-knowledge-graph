pub mod aggregation;
pub mod hydration;
pub mod neighbors;
pub mod pathfinding;
pub mod traversal;

use std::collections::BTreeSet;

use ontology::constants::{SOURCE_ID_COLUMN, TARGET_ID_COLUMN};
use query_data_model::OrbitQueryModel;

use super::edges::{EdgeSource, edge_sources, select_edge_layouts};

pub struct EdgeTableConfig {
    pub rel_type_filter: Option<Vec<String>>,
    pub source_kinds: Vec<String>,
    pub target_kinds: Vec<String>,
    pub outgoing_sources: Vec<EdgeSource>,
    pub incoming_sources: Vec<EdgeSource>,
}

impl EdgeTableConfig {
    pub fn from_model(model: &(impl OrbitQueryModel + ?Sized), rel_types: &[String]) -> Self {
        let mut source_kinds = BTreeSet::new();
        let mut target_kinds = BTreeSet::new();
        for rt in rel_types {
            if let Some(route) = model.relationship_route(rt) {
                source_kinds.extend(
                    route
                        .source_entities()
                        .map(|entity| model.graph().entity(entity).name.clone()),
                );
                target_kinds.extend(
                    route
                        .target_entities()
                        .map(|entity| model.graph().entity(entity).name.clone()),
                );
            }
        }
        let sources = edge_sources(model, rel_types, |_| true);
        Self {
            rel_type_filter: if rel_types.is_empty() {
                None
            } else {
                Some(rel_types.to_vec())
            },
            source_kinds: source_kinds.into_iter().collect(),
            target_kinds: target_kinds.into_iter().collect(),
            outgoing_sources: endpoint_layouts(model, sources.clone(), SOURCE_ID_COLUMN),
            incoming_sources: endpoint_layouts(model, sources, TARGET_ID_COLUMN),
        }
    }
}

pub fn endpoint_layouts(
    model: &(impl OrbitQueryModel + ?Sized),
    mut sources: Vec<EdgeSource>,
    endpoint: &str,
) -> Vec<EdgeSource> {
    select_edge_layouts(model, &mut sources, &[endpoint]);
    sources
}
