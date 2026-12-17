use std::collections::HashMap;

use ontology::InternalVisibility;
use ontology::Ontology;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::{DEFAULT_PATH_ACCESS_LEVEL, SecurityContext};

use crate::status_query::PathFilter;

pub struct Visibility {
    pub scope_groups: Vec<Vec<usize>>,
    pub entities: Vec<VisibleEntity>,
}

pub struct VisibleEntity {
    pub name: String,
    pub table: String,
    pub scope_group: usize,
    pub scope_filters: HashMap<usize, PathFilter>,
}

impl Visibility {
    pub fn entities_in_scope(&self, index: usize) -> Vec<&VisibleEntity> {
        self.entities
            .iter()
            .filter(|entity| {
                self.scope_groups[entity.scope_group].contains(&index)
                    || entity.scope_filters.contains_key(&index)
            })
            .collect()
    }
}

fn scope_filters(
    visibility: Option<InternalVisibility>,
    required_role: u32,
    security_context: &SecurityContext,
    scopes: &[&TraversalPath],
    member_scopes: &[usize],
) -> HashMap<usize, PathFilter> {
    let within =
        |scope: &TraversalPath, path: &&TraversalPath| path.as_str().starts_with(scope.as_str());
    let exacts = match visibility {
        Some(visibility @ (InternalVisibility::Group | InternalVisibility::Project)) => {
            security_context.exact_paths_for(visibility, required_role)
        }
        _ => Vec::new(),
    };
    let prefixes = security_context.prefix_paths_at_least(required_role);
    scopes
        .iter()
        .enumerate()
        .filter(|(index, _)| !member_scopes.contains(index))
        .filter_map(|(index, scope)| {
            let filter = PathFilter {
                prefixes: prefixes
                    .iter()
                    .filter(|path| within(scope, path))
                    .map(|path| (*path).clone())
                    .collect(),
                exacts: exacts
                    .iter()
                    .filter(|path| within(scope, path))
                    .map(|path| (*path).clone())
                    .collect(),
            };
            (!filter.is_empty()).then_some((index, filter))
        })
        .collect()
}

pub fn get_visibility(
    ontology: &Ontology,
    security_context: &SecurityContext,
    scopes: &[&TraversalPath],
) -> Visibility {
    let mut scope_groups: Vec<Vec<usize>> = Vec::new();
    let mut group_by_role: HashMap<u32, usize> = HashMap::new();
    let entities = ontology
        .nodes()
        .filter(|node| node.has_traversal_path)
        .filter_map(|node| {
            let required_role = node
                .redaction
                .as_ref()
                .map(|redaction| redaction.required_role.as_access_level())
                .unwrap_or(DEFAULT_PATH_ACCESS_LEVEL);
            let scope_group = *group_by_role.entry(required_role).or_insert_with(|| {
                let paths_with_role = security_context.prefix_paths_at_least(required_role);
                scope_groups.push(
                    (0..scopes.len())
                        .filter(|&index| scopes[index].is_within_scope(&paths_with_role))
                        .collect(),
                );
                scope_groups.len() - 1
            });
            let scope_filters = scope_filters(
                node.redaction
                    .as_ref()
                    .and_then(|redaction| redaction.internal_visibility),
                required_role,
                security_context,
                scopes,
                &scope_groups[scope_group],
            );
            (!scope_groups[scope_group].is_empty() || !scope_filters.is_empty()).then(|| {
                VisibleEntity {
                    name: node.name.clone(),
                    table: node.destination_table.clone(),
                    scope_group,
                    scope_filters,
                }
            })
        })
        .collect();
    Visibility {
        scope_groups,
        entities,
    }
}
