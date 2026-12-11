use std::collections::HashMap;

use ontology::Ontology;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::passes::internal_visibility;
use query_engine::compiler::{DEFAULT_PATH_ACCESS_LEVEL, QueryType, SecurityContext};

pub struct Visibility {
    pub scope_groups: Vec<Vec<usize>>,
    pub entities: Vec<VisibleEntity>,
}

pub struct VisibleEntity {
    pub name: String,
    pub table: String,
    pub scope_group: usize,
    pub use_internal_visibility: bool,
}

impl Visibility {
    pub fn entities_in_scope(&self, index: usize) -> Vec<&VisibleEntity> {
        self.entities
            .iter()
            .filter(|entity| self.scope_groups[entity.scope_group].contains(&index))
            .collect()
    }
}

pub fn get_visibility(
    ontology: &Ontology,
    security_context: &SecurityContext,
    scopes: &[&TraversalPath],
) -> Visibility {
    let mut scope_groups: Vec<Vec<usize>> = Vec::new();
    let mut group_by_key: HashMap<(u32, bool), usize> = HashMap::new();
    let internal_active = internal_visibility::is_active(security_context);
    let org_prefix = format!("{}/", security_context.org_id);
    let entities = ontology
        .nodes()
        .filter(|node| node.has_traversal_path)
        .filter_map(|node| {
            let required_role = node
                .redaction
                .as_ref()
                .map(|redaction| redaction.required_role.as_access_level())
                .unwrap_or(DEFAULT_PATH_ACCESS_LEVEL);
            let use_internal_visibility = internal_active
                && required_role <= DEFAULT_PATH_ACCESS_LEVEL
                && internal_visibility::capability_bit_for_table(
                    &node.destination_table,
                    Some(QueryType::Aggregation),
                )
                .is_some();
            let scope_group = *group_by_key
                .entry((required_role, use_internal_visibility))
                .or_insert_with(|| {
                    let paths_with_role = security_context.paths_at_least(required_role);
                    scope_groups.push(
                        (0..scopes.len())
                            .filter(|&index| {
                                scopes[index].is_within_scope(&paths_with_role)
                                    || (use_internal_visibility
                                        && scopes[index].as_str().starts_with(&org_prefix))
                            })
                            .collect(),
                    );
                    scope_groups.len() - 1
                });
            (!scope_groups[scope_group].is_empty()).then(|| VisibleEntity {
                name: node.name.clone(),
                table: node.destination_table.clone(),
                scope_group,
                use_internal_visibility,
            })
        })
        .collect();
    Visibility {
        scope_groups,
        entities,
    }
}
