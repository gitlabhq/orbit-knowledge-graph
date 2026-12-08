use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

use compiler::{CompileSource, CompileTarget};
use pipeline::{PipelineError, PipelineObserver, PipelineStage, QueryPipelineContext};

pub struct CompilationStage<M>(PhantomData<M>);

impl<M> Default for CompilationStage<M> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<M: CompileTarget + Send + Sync + 'static> PipelineStage for CompilationStage<M> {
    type Input = ();
    type Output = ();

    async fn execute(
        &self,
        ctx: &mut QueryPipelineContext,
        obs: &mut dyn PipelineObserver,
    ) -> Result<Self::Output, PipelineError> {
        let t = Instant::now();
        let data_model = ctx
            .server_extensions
            .get::<Arc<M>>()
            .ok_or_else(|| PipelineError::custom("query data model missing"))
            .inspect_err(|e| obs.record_error(e))?;
        let source = match ctx.phases.get::<compiler::gql::ParsedQuery>() {
            Some(query) => CompileSource::Parsed(Box::new(query.clone())),
            None => CompileSource::Raw(&ctx.query_json, ctx.frontend),
        };
        let compiled = M::compile(source, data_model, ctx.security_context.as_ref())
            .map_err(PipelineError::from)
            .inspect_err(|e| obs.record_error(e))?;

        let query_type: &str = compiled.query_type.into();
        obs.set_query_type(query_type);
        obs.set_compiled(&compiled);
        obs.compiled(t.elapsed());

        ctx.compiled = Some(Arc::new(compiled));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use compiler::Frontend;
    use ontology::Ontology;
    use pipeline::NoOpObserver;
    use query_data_model::ClickHouseDataModel;

    #[tokio::test]
    // unit-test: a compilation stage wired without its data model is a server wiring error; every scenario wires the stage correctly, so the error path has no query form
    async fn a_stage_without_its_data_model_fails() {
        let mut ctx = QueryPipelineContext {
            frontend: Frontend::JsonDsl,
            query_json: r#"{"query_type":"traversal","nodes":[{"id":"d","entity":"Definition","node_ids":[1],"columns":["name"]}]}"#.to_string(),
            compiled: None,
            ontology: Arc::new(Ontology::load_embedded().unwrap()),
            security_context: None,
            server_extensions: Default::default(),
            phases: Default::default(),
        };

        let error = CompilationStage::<ClickHouseDataModel>::default()
            .execute(&mut ctx, &mut NoOpObserver)
            .await
            .unwrap_err();

        assert!(error.to_string().contains("query data model missing"));
    }
}
