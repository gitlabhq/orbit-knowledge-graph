//! Field-level access restriction.
//!
//! Rejects selecting, filtering, ordering, and aggregating on `admin_only`
//! fields when the caller is not an instance administrator. Also rejects aggregation queries in which a
//! globally-scoped node (no `traversal_path` column) is not reachable through
//! `relationships` or `path` from a `traversal_path`-scoped node, since
//! aggregation bypasses the Rails redaction layer that protects other query
//! types. Rejects entities whose minimum access level no authorized path
//! meets. Runs before lowering.
use crate::error::{QueryError, Result};
use crate::input::{ColumnSelection, Input, QueryType};
use crate::types::{DEFAULT_PATH_ACCESS_LEVEL, SecurityContext};
#[cfg(test)]
use ontology::Ontology;
use std::collections::HashSet;

fn enforce_aggregation_scope(
    input: &Input,
    model: &(impl query_data_model::OrbitQueryModel + ?Sized),
) -> Result<()> {
    let is_scoped = |entity: &str| model.entity_has_traversal_path(entity);

    let mut reachable: HashSet<&str> = input
        .nodes
        .iter()
        .filter(|n| n.entity.as_deref().is_some_and(is_scoped))
        .map(|n| n.id.as_str())
        .collect();

    if reachable.is_empty() {
        return Err(QueryError::Restrict(
            "aggregation requires at least one node scoped by traversal_path \
             (e.g. Group, Project, Note); aggregating on globally-scoped entities \
             such as User alone is not permitted"
                .into(),
        ));
    }

    let edges: Vec<(&str, &str)> = input
        .relationships
        .iter()
        .map(|r| (r.from.as_str(), r.to.as_str()))
        .chain(input.path.iter().map(|p| (p.from.as_str(), p.to.as_str())))
        .collect();

    loop {
        let before = reachable.len();
        for &(a, b) in &edges {
            if reachable.contains(a) {
                reachable.insert(b);
            }
            if reachable.contains(b) {
                reachable.insert(a);
            }
        }
        if reachable.len() == before {
            break;
        }
    }

    if let Some(orphan) = input
        .nodes
        .iter()
        .find(|n| !reachable.contains(n.id.as_str()))
    {
        return Err(QueryError::Restrict(format!(
            "aggregation node \"{}\" is globally-scoped and must be connected to a \
             traversal_path-scoped node via \"relationships\" or \"path\"",
            orphan.id
        )));
    }

    Ok(())
}

fn enforce_entity_access_levels(
    input: &Input,
    model: &(impl query_data_model::OrbitQueryModel + ?Sized),
    security_ctx: &SecurityContext,
) -> Result<()> {
    for node in &input.nodes {
        let Some(entity) = node.entity.as_deref() else {
            continue;
        };
        let Some(min_role) = model
            .entity_minimum_access_level(entity)
            .filter(|level| *level > DEFAULT_PATH_ACCESS_LEVEL)
        else {
            continue;
        };
        if security_ctx.paths_at_least(min_role).is_empty() {
            return Err(QueryError::Authorization(format!(
                "{entity} requires access level {min_role} on at least one authorized path"
            )));
        }
    }
    Ok(())
}

fn check_field(
    model: &(impl query_data_model::OrbitQueryModel + ?Sized),
    alias: &str,
    entity: Option<&str>,
    property: &str,
    usage: &str,
) -> Result<()> {
    let Some(entity) = entity else {
        return Err(QueryError::Restrict(format!(
            "{usage} on node \"{alias}\": the node has no entity, so administrator access cannot be checked"
        )));
    };
    if model.admin_only(entity, property) {
        return Err(QueryError::Restrict(format!(
            "{usage} for {entity}: field requires administrator access"
        )));
    }
    Ok(())
}

pub fn restrict(
    input: &Input,
    model: &(impl query_data_model::OrbitQueryModel + ?Sized),
    security_ctx: &SecurityContext,
) -> Result<()> {
    enforce_entity_access_levels(input, model, security_ctx)?;

    if security_ctx.admin {
        return Ok(());
    }

    if matches!(input.query_type, QueryType::Aggregation) {
        enforce_aggregation_scope(input, model)?;
    }

    for node in &input.nodes {
        for (prop, filters) in &node.filters {
            check_field(
                model,
                &node.id,
                node.entity.as_deref(),
                prop,
                &format!("filter on \"{prop}\""),
            )?;
            for (rhs_node, rhs_prop) in filters.iter().filter_map(|f| f.rhs_column.as_ref()) {
                check_field(
                    model,
                    rhs_node,
                    input.entity_of(rhs_node),
                    rhs_prop,
                    &format!("filter on \"{rhs_prop}\""),
                )?;
            }
        }
        match &node.columns {
            Some(ColumnSelection::All) => {
                return Err(QueryError::PipelineInvariant(
                    "restrict requires expanded columns; normalization must run first".into(),
                ));
            }
            Some(ColumnSelection::List(columns)) => {
                for column in columns {
                    check_field(
                        model,
                        &node.id,
                        node.entity.as_deref(),
                        column,
                        &format!("column \"{column}\""),
                    )?;
                }
            }
            None => {}
        }
    }

    if let Some(ob) = &input.order_by {
        let usage = format!("order_by on \"{}\"", ob.property);
        check_field(
            model,
            &ob.node,
            input.entity_of(&ob.node),
            &ob.property,
            &usage,
        )?;
    }

    for agg in &input.aggregation.metrics {
        if let Some(prop) = agg.expr.property() {
            let usage = format!("aggregation on \"{prop}\"");
            let node = agg.expr.node();
            check_field(model, node, input.entity_of(node), prop, &usage)?;
        }
    }

    for (node, property) in crate::input::property_groups(&input.aggregation.group_by) {
        check_field(
            model,
            node,
            input.entity_of(node),
            property,
            &format!("group_by on \"{property}\""),
        )?;
    }

    for predicate in input.conditions() {
        for (node_id, prop) in predicate.node_properties() {
            check_field(
                model,
                node_id,
                input.entity_of(node_id),
                prop,
                &format!("filter on \"{prop}\""),
            )?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::input::{InputNode, QueryType};

    use ontology::DataType;

    fn apply(input: &Input, ontology: &Ontology, context: &SecurityContext) -> Result<()> {
        let model = crate::data_model::clickhouse(
            std::sync::Arc::new(ontology.clone()),
            crate::testkit::query_settings(),
        )
        .unwrap();
        restrict(input, model.as_ref(), context)
    }

    fn ontology() -> Ontology {
        Ontology::new()
            .with_nodes(["User", "Group"])
            .with_fields(
                "User",
                [
                    ("username", DataType::String),
                    ("is_admin", DataType::Bool),
                    ("is_auditor", DataType::Bool),
                    ("state", DataType::String),
                ],
            )
            .with_fields("Group", [("traversal_path", DataType::String)])
            .modify_field("User", "is_admin", |f| f.admin_only = true)
            .unwrap()
            .modify_field("User", "is_auditor", |f| f.admin_only = true)
            .unwrap()
    }

    use crate::testkit::non_admin_ctx;

    #[test]
    // unit-test: normalize always expands * before restrict runs, so the PipelineInvariant error for an unexpanded wildcard is reachable only from a hand-built Input
    fn unexpanded_wildcard_fails_closed() {
        let input = Input {
            query_type: QueryType::Traversal,
            nodes: vec![InputNode {
                id: "_u".into(),
                entity: Some("User".into()),
                columns: Some(ColumnSelection::All),
                ..Default::default()
            }],
            ..Input::default()
        };
        let error = apply(&input, &ontology(), &non_admin_ctx()).unwrap_err();
        assert!(error.to_string().contains("normalization"), "{error}");
    }

    #[test]
    // unit-test: GQL neighbors rejects a filtered or projected unlabeled endpoint at parse and the JSON schema requires entity, so only a hand-built Input reaches this fail-closed branch
    fn non_admin_fields_on_entityless_node_fail_closed() {
        let input = Input {
            query_type: QueryType::Traversal,
            nodes: vec![InputNode {
                id: "_u".into(),
                entity: None,
                columns: Some(ColumnSelection::List(vec!["is_admin".into()])),
                ..Default::default()
            }],
            ..Input::default()
        };
        let error = apply(&input, &ontology(), &non_admin_ctx()).unwrap_err();
        assert!(matches!(error, QueryError::Restrict(_)), "{error}");
    }
}
