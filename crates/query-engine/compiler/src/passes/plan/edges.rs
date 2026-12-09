use crate::input::{Direction, InputRelationship};
use query_data_model::{
    Endpoint, EntityId, ForeignKey, OrbitQueryModel, RelationshipVariant, RelationshipVariantId,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum EdgeSource {
    Table(String),
    Fk(FkEdges),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FkEdges {
    pub holder_table: String,
    pub holder_has_traversal_path: bool,
    pub keys: Vec<FkKey>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FkKey {
    pub fk_column: String,
    pub holder_is_source: bool,
    pub relationship: String,
    pub source_kind: String,
    pub target_kind: String,
    pub discriminator: Option<(String, Vec<String>)>,
}

impl EdgeSource {
    pub fn table(&self) -> Option<&str> {
        match self {
            Self::Table(table) => Some(table),
            Self::Fk(_) => None,
        }
    }

    pub fn schema_table<'a>(&'a self, model: &'a (impl OrbitQueryModel + ?Sized)) -> &'a str {
        match self {
            Self::Table(table) => table,
            Self::Fk(_) => model.default_edge_table(),
        }
    }
}

impl std::fmt::Display for EdgeSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Table(table) => f.write_str(table),
            Self::Fk(fk) => fk.fmt(f),
        }
    }
}

impl std::fmt::Display for FkEdges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let columns: Vec<&str> = self.keys.iter().map(|key| key.fk_column.as_str()).collect();
        write!(f, "{}.{}", self.holder_table, columns.join("|"))
    }
}

pub fn edge_sources(
    model: &(impl OrbitQueryModel + ?Sized),
    relationships: &[String],
    keep: impl Fn(&RelationshipVariant) -> bool,
) -> Vec<EdgeSource> {
    let all = relationships.is_empty() || relationships.iter().any(|kind| kind == "*");
    let graph = model.graph();
    let mut sources: Vec<EdgeSource> = graph
        .relationships()
        .filter(|relationship| all || relationships.contains(&relationship.name))
        .flat_map(|relationship| relationship.variants.iter().copied())
        .filter(|id| keep(graph.variant(*id)))
        .filter_map(|id| variant_source(model, id))
        .collect();
    sources.sort();
    sources.dedup();
    let mut grouped: Vec<EdgeSource> = Vec::new();
    for source in sources {
        match (grouped.last_mut(), source) {
            (Some(EdgeSource::Fk(holder)), EdgeSource::Fk(next))
                if holder.holder_table == next.holder_table =>
            {
                holder.keys.extend(next.keys);
            }
            (_, source) => grouped.push(source),
        }
    }
    grouped
}

pub fn relationship_sources(
    model: &(impl OrbitQueryModel + ?Sized),
    relationship: &InputRelationship,
    source: Option<EntityId>,
    target: Option<EntityId>,
) -> Vec<EdgeSource> {
    let between = |from, to, variant: &RelationshipVariant| {
        Some(variant.source) == from && Some(variant.target) == to
    };
    let sources = match relationship.hops.max {
        1 => edge_sources(model, &relationship.types, |variant| {
            between(source, target, variant)
                || relationship.direction == Direction::Both && between(target, source, variant)
        }),
        _ => Vec::new(),
    };
    match sources.is_empty() {
        true => edge_sources(model, &relationship.types, |_| true),
        false => sources,
    }
}

fn variant_source(
    model: &(impl OrbitQueryModel + ?Sized),
    id: RelationshipVariantId,
) -> Option<EdgeSource> {
    let route = model.variant_route_by_id(id)?;
    let Some(foreign_key) = &route.foreign_key else {
        return Some(EdgeSource::Table(route.table.clone()));
    };
    fk_edges(model, model.graph().variant(id), foreign_key).map(EdgeSource::Fk)
}

fn fk_edges(
    model: &(impl OrbitQueryModel + ?Sized),
    variant: &RelationshipVariant,
    foreign_key: &ForeignKey,
) -> Option<FkEdges> {
    let graph = model.graph();
    let holder_is_source = foreign_key.holder == Endpoint::Source;
    let holder = graph.entity(match holder_is_source {
        true => variant.source,
        false => variant.target,
    });
    let discriminator = match &foreign_key.type_discriminator {
        Some((property, values)) => Some((
            model.property_column(*property)?.to_string(),
            values.clone(),
        )),
        None => None,
    };
    Some(FkEdges {
        holder_table: model.entity_table(&holder.name)?.to_string(),
        holder_has_traversal_path: model.entity_has_traversal_path(&holder.name),
        keys: vec![FkKey {
            fk_column: model.property_column(foreign_key.property)?.to_string(),
            holder_is_source,
            relationship: graph.relationship(variant.relationship).name.clone(),
            source_kind: graph.entity(variant.source).name.clone(),
            target_kind: graph.entity(variant.target).name.clone(),
            discriminator,
        }],
    })
}

pub fn select_edge_layouts(
    model: &(impl OrbitQueryModel + ?Sized),
    sources: &mut [EdgeSource],
    endpoints: &[&str],
) {
    for table in sources.iter_mut().filter_map(|source| match source {
        EdgeSource::Table(table) => Some(table),
        EdgeSource::Fk(_) => None,
    }) {
        let selected = std::iter::once(table.as_str())
            .chain(model.equivalent_layouts(table))
            .min_by_key(|layout| {
                let key = model.table_sort_key(layout).unwrap_or_default();
                let position = |column: &str| {
                    key.iter()
                        .position(|key| key == column)
                        .unwrap_or(usize::MAX)
                };
                (
                    endpoints.iter().map(|endpoint| position(endpoint)).min(),
                    position(ontology::constants::RELATIONSHIP_KIND_COLUMN),
                )
            });
        if let Some(selected) = selected {
            *table = selected.to_string();
        }
    }
}
