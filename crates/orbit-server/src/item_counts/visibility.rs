use ontology::Ontology;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::{DEFAULT_PATH_ACCESS_LEVEL, SecurityContext};

use crate::status_query::{AuthorizedEntityPaths, PathFilter, PathFilterPlan};

pub struct Visibility {
    pub entities: Vec<VisibleEntity>,
}

pub struct VisibleEntity {
    pub name: String,
    pub table: String,
    scope_plans: Vec<PathFilterPlan>,
}

impl VisibleEntity {
    pub fn is_visible_in(&self, index: usize) -> bool {
        self.scope_plans[index] != PathFilterPlan::NoVisiblePaths
    }

    pub fn filter_in(&self, index: usize) -> Option<&PathFilter> {
        match &self.scope_plans[index] {
            PathFilterPlan::Filtered(filter) => Some(filter),
            PathFilterPlan::Unfiltered | PathFilterPlan::NoVisiblePaths => None,
        }
    }
}

impl Visibility {
    pub fn entities_in_scope(&self, index: usize) -> Vec<&VisibleEntity> {
        self.entities
            .iter()
            .filter(|entity| entity.is_visible_in(index))
            .collect()
    }
}

pub fn get_visibility(
    ontology: &Ontology,
    security_context: &SecurityContext,
    scopes: &[&TraversalPath],
) -> Visibility {
    let entities = ontology
        .nodes()
        .filter(|node| node.has_traversal_path)
        .filter_map(|node| {
            let required_role = node
                .redaction
                .as_ref()
                .map(|redaction| redaction.required_role.as_access_level())
                .unwrap_or(DEFAULT_PATH_ACCESS_LEVEL);
            let visibility = node
                .redaction
                .as_ref()
                .and_then(|redaction| redaction.internal_visibility);
            let paths = AuthorizedEntityPaths::new(security_context, visibility, required_role);
            let scope_plans: Vec<PathFilterPlan> = scopes
                .iter()
                .map(|scope| paths.filter_for_single_path(scope))
                .collect();
            scope_plans
                .iter()
                .any(|plan| *plan != PathFilterPlan::NoVisiblePaths)
                .then(|| VisibleEntity {
                    name: node.name.clone(),
                    table: node.destination_table.clone(),
                    scope_plans,
                })
        })
        .collect();
    Visibility { entities }
}
