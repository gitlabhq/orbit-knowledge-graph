use std::collections::{HashMap, HashSet};

mod materialized;

use crate::VariantRoute;

use super::{ClickHouseBindings, EntityLayout, TableLayout, layout::ClickHouse};
use crate::implementations::derive_property_backend_facts;
use crate::{
    DataModelError, DenormalizedCatalog, DenormalizedDirection, DenormalizedKey,
    DenormalizedProperty, Endpoint, EntityId, ForeignKey, GraphCatalog, PathColumn,
    PropertyRealization, TraversalPathLookup,
};
use crate::{Mapping, Relational};

impl Mapping<Relational<ClickHouse>> for ClickHouseBindings {
    fn derive(
        graph: &GraphCatalog,
        storage: &Relational<ClickHouse>,
    ) -> Result<Self, DataModelError> {
        let mut entities = std::iter::repeat_with(|| None)
            .take(graph.entities().count())
            .collect::<Vec<_>>();
        let mut property_facts = derive_property_backend_facts(&storage.metadata.entities, graph)?;
        let mut tables = HashMap::new();

        for node in &storage.metadata.entities {
            let table = storage.require_table(&node.table)?;
            let entity_id =
                graph
                    .entity_id(&node.name)
                    .ok_or_else(|| DataModelError::UnknownReference {
                        kind: "entity",
                        name: node.name.clone(),
                    })?;
            let mut default_properties = Vec::new();
            for (name, _) in &node.properties {
                let property_id = graph.property_id(entity_id, name).ok_or_else(|| {
                    DataModelError::UnknownReference {
                        kind: "property",
                        name: format!("{}.{}", node.name, name),
                    }
                })?;
                if node.default_properties.contains(name) {
                    default_properties.push(property_id);
                }
            }
            if let Some(property) =
                graph.property_id(entity_id, ontology::constants::DEFAULT_PRIMARY_KEY)
            {
                property_facts[property.index()]
                    .realization
                    .get_or_insert_with(|| PropertyRealization::Stored {
                        column: ontology::constants::DEFAULT_PRIMARY_KEY.to_string(),
                    });
            }
            entities[entity_id.index()] = Some(EntityLayout {
                table: node.table.clone(),
                has_traversal_path: node.has_traversal_path,
                global: node.global,
                high_fan_out: node.high_fan_out,
                default_properties,
            });
            tables.insert(
                node.table.clone(),
                TableLayout::from_storage(
                    table,
                    Some(entity_id),
                    (!node.global)
                        .then(|| PathColumn {
                            name: ontology::constants::TRAVERSAL_PATH_COLUMN.to_string(),
                            entity: Some(entity_id),
                        })
                        .into_iter()
                        .collect(),
                ),
            );
        }

        for table_name in storage
            .graph_tables()
            .iter()
            .map(|table| table.name.as_str())
            .filter(|name| {
                !storage
                    .metadata
                    .entities
                    .iter()
                    .any(|entity| entity.table == *name)
            })
        {
            tables.insert(
                table_name.to_string(),
                TableLayout::from_storage(
                    storage.require_table(table_name)?,
                    None,
                    vec![PathColumn {
                        name: ontology::constants::TRAVERSAL_PATH_COLUMN.to_string(),
                        entity: None,
                    }],
                ),
            );
        }

        let mut relationships = vec![Vec::new(); graph.relationships().count()];
        let mut variant_routes = vec![None; graph.variants().count()];
        for relationship in graph.relationships() {
            for edge in storage
                .edge_routes()
                .iter()
                .filter(|edge| edge.relationship == relationship.name)
            {
                if edge.source.is_empty() || edge.target.is_empty() {
                    continue;
                }
                let source = graph.entity_id(&edge.source).ok_or_else(|| {
                    DataModelError::UnknownReference {
                        kind: "source entity",
                        name: edge.source.clone(),
                    }
                })?;
                let target = graph.entity_id(&edge.target).ok_or_else(|| {
                    DataModelError::UnknownReference {
                        kind: "target entity",
                        name: edge.target.clone(),
                    }
                })?;
                let variant_id = graph
                    .variant_id(relationship.id, source, target)
                    .ok_or_else(|| {
                        DataModelError::Invalid(format!(
                            "missing variant {}({}->{})",
                            relationship.name, edge.source, edge.target
                        ))
                    })?;
                let foreign_key = edge.foreign_key.as_deref().and_then(|column| {
                    let (holder, holder_entity, property, referenced) = match edge.fk_on {
                        Some(ontology::FkOwner::Source) => (
                            Endpoint::Source,
                            source,
                            graph.property_id(source, column)?,
                            target,
                        ),
                        Some(ontology::FkOwner::Target) => (
                            Endpoint::Target,
                            target,
                            graph.property_id(target, column)?,
                            source,
                        ),
                        None => match graph.property_id(source, column) {
                            Some(property) => (Endpoint::Source, source, property, target),
                            None => (
                                Endpoint::Target,
                                target,
                                graph.property_id(target, column)?,
                                source,
                            ),
                        },
                    };
                    let type_discriminator = edge.fk_type_column.as_deref().and_then(|col| {
                        let disc_prop = graph.property_id(holder_entity, col)?;
                        Some((disc_prop, edge.fk_type_values.clone()))
                    });
                    Some(ForeignKey {
                        holder,
                        property,
                        referenced_key: graph
                            .property_id(referenced, ontology::constants::DEFAULT_PRIMARY_KEY)?,
                        type_discriminator,
                    })
                });
                if let Some(foreign_key) = &foreign_key {
                    property_facts[foreign_key.property.index()].foreign_key = true;
                }
                variant_routes[variant_id.index()] = Some(VariantRoute {
                    table: edge.table.clone(),
                    foreign_key,
                });
            }
            relationships[relationship.id.index()] = storage
                .relationship_tables(&relationship.name)
                .into_iter()
                .flatten()
                .cloned()
                .collect();
        }

        let mut denormalized = HashMap::new();
        for property in &storage.metadata.denormalized {
            let entity = graph.entity_id(&property.node_kind).ok_or_else(|| {
                DataModelError::UnknownReference {
                    kind: "entity",
                    name: property.node_kind.clone(),
                }
            })?;
            let Some(property_id) = graph.property_id(entity, &property.property_name) else {
                continue;
            };
            let direction = match property.direction {
                ontology::DenormDirection::Source => DenormalizedDirection::Source,
                ontology::DenormDirection::Target => DenormalizedDirection::Target,
            };
            let Some(relationship) = graph.relationship_id(&property.relationship_kind) else {
                continue;
            };
            let variants: HashSet<_> = graph
                .relationship(relationship)
                .variants
                .iter()
                .filter(|variant| {
                    variant_routes[variant.index()]
                        .as_ref()
                        .is_some_and(|route| route.foreign_key.is_none())
                })
                .map(|variant| graph.variant(*variant))
                .filter(|variant| match property.direction {
                    ontology::DenormDirection::Source => variant.source == entity,
                    ontology::DenormDirection::Target => variant.target == entity,
                })
                .map(|variant| (relationship, variant.source, variant.target))
                .collect();
            denormalized
                .entry(DenormalizedKey {
                    property: property_id,
                    direction,
                })
                .and_modify(|layout: &mut DenormalizedProperty| {
                    layout.variants.extend(&variants);
                })
                .or_insert_with(|| DenormalizedProperty {
                    edge_column: property.edge_column.clone(),
                    tag_key: property.tag_key.clone(),
                    variants,
                    nullable: property.nullable,
                });
        }

        let mut traversal_path_lookups = HashMap::new();
        for lookup in &storage.metadata.traversal_path_lookups {
            let entity = graph.entity_id(&lookup.entity).ok_or_else(|| {
                DataModelError::UnknownReference {
                    kind: "entity",
                    name: lookup.entity.clone(),
                }
            })?;
            let property = graph
                .property_id(entity, &lookup.key_column)
                .ok_or_else(|| DataModelError::UnknownReference {
                    kind: "property",
                    name: format!("{}.{}", lookup.entity, lookup.key_column),
                })?;
            traversal_path_lookups.insert(
                (entity, lookup.kind),
                TraversalPathLookup {
                    table: lookup.source_table.clone(),
                    property,
                },
            );
        }

        for join in storage.joins() {
            let path_columns = join
                .sources
                .iter()
                .filter_map(|source| {
                    Some(PathColumn {
                        name: source.path_column.clone()?,
                        entity: entities.iter().enumerate().find_map(|(entity, layout)| {
                            (layout.as_ref()?.table == source.table).then_some(EntityId(entity))
                        }),
                    })
                })
                .collect();
            let layout =
                TableLayout::from_storage(storage.require_table(&join.table)?, None, path_columns);
            tables.insert(join.table.clone(), layout);
        }

        let materialized_joins = storage
            .joins()
            .iter()
            .map(|join| materialized::derive(join, graph))
            .collect::<Result<Vec<_>, _>>()?;
        for copy in storage.copies() {
            let source =
                tables
                    .get(&copy.source)
                    .ok_or_else(|| DataModelError::UnknownReference {
                        kind: "copy source",
                        name: copy.source.clone(),
                    })?;
            let physical = storage.require_table(&copy.table)?;
            let layout =
                TableLayout::from_storage(physical, source.entity, source.path_columns.clone());
            tables.insert(layout.name.clone(), layout);
        }
        Ok(ClickHouseBindings {
            materialized_joins,
            reordered_layouts: storage.copies().to_vec(),
            default_edge_table: storage.metadata.default_edge_table.clone(),
            entities,
            relationships,
            variant_routes,
            property_facts,
            tables,
            denormalized: DenormalizedCatalog::new(denormalized),
            traversal_path_lookups,
        })
    }
}
