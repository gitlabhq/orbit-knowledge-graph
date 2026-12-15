mod catalog;
mod ids;

pub use catalog::{Entity, GraphCatalog, Property, Relationship, RelationshipVariant};
pub use ids::{EntityId, PropertyId, RelationshipId, RelationshipVariantId};

use crate::{DataModelError, Layout, Mapping};

pub struct DataModel<S, M: Mapping<S>, A, C> {
    graph: GraphCatalog,
    layout: Layout<S, M>,
    authorization: A,
    settings: C,
}

impl<S, M: Mapping<S>, A, C> DataModel<S, M, A, C> {
    pub fn build(
        graph: GraphCatalog,
        schema: S,
        authorization: A,
        settings: C,
    ) -> Result<Self, DataModelError> {
        let layout = Layout::build(&graph, schema)?;
        Ok(Self {
            graph,
            layout,
            authorization,
            settings,
        })
    }

    pub fn settings(&self) -> &C {
        &self.settings
    }

    pub fn graph(&self) -> &GraphCatalog {
        &self.graph
    }

    pub fn layout(&self) -> &Layout<S, M> {
        &self.layout
    }

    pub fn backend(&self) -> &M {
        self.layout.mapping()
    }

    pub fn authorization(&self) -> &A {
        &self.authorization
    }
}
