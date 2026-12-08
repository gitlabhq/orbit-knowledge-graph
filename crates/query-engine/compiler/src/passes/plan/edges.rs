use ontology::constants::EDGE_RESERVED_COLUMNS;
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

    pub fn column_type(
        &self,
        model: &(impl OrbitQueryModel + ?Sized),
        column: &str,
    ) -> Option<ontology::DataType> {
        let table = match self {
            Self::Table(table) => table,
            Self::Fk(_) if EDGE_RESERVED_COLUMNS.contains(&column) => model.default_edge_table(),
            Self::Fk(_) => return None,
        };
        model.table_column_type(table, column)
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

pub fn variant_between(
    source: Option<EntityId>,
    target: Option<EntityId>,
) -> impl Fn(&RelationshipVariant) -> bool {
    move |variant| Some(variant.source) == source && Some(variant.target) == target
}

pub fn is_fk_variant(model: &(impl OrbitQueryModel + ?Sized), id: RelationshipVariantId) -> bool {
    model
        .variant_route_by_id(id)
        .is_some_and(|route| route.foreign_key.is_some())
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
