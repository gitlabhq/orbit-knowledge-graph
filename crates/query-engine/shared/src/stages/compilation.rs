use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

use compiler::{CompileSource, CompileTarget, QueryError};
use pipeline::{PipelineError, PipelineObserver, PipelineStage, QueryPipelineContext};
use settings::QuerySettings;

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
            None => CompileSource::Raw(&ctx.query, ctx.frontend),
        };
        let security_context = ctx.security_context.as_ref();
        let settings = ctx
            .server_extensions
            .get::<Arc<QuerySettings>>()
            .ok_or_else(|| PipelineError::custom("query settings missing"))
            .inspect_err(|e| obs.record_error(e))?;
        let compiled = M::compile(source, data_model, security_context, settings)
            .inspect_err(|e| {
                let missing_context =
                    security_context.is_none() && matches!(e, QueryError::Security(_));
                if !missing_context {
                    obs.compiler_rejected(e);
                }
            })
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
    use std::sync::Mutex;
    use std::time::Duration;

    use compiler::{Frontend, RejectionReason, SecurityContext};
    use ontology::Ontology;
    use pipeline::NoOpObserver;
    use query_data_model::ClickHouseDataModel;

    use super::*;

    #[derive(Default)]
    struct RejectionLog(Mutex<Vec<RejectionReason>>);

    impl PipelineObserver for RejectionLog {
        fn set_query_type(&mut self, _query_type: &'static str) {}
        fn compiled(&mut self, _elapsed: Duration) {}
        fn executed(&mut self, _elapsed: Duration, _batch_count: usize) {}
        fn authorized(&mut self, _elapsed: Duration) {}
        fn hydrated(&mut self, _elapsed: Duration) {}
        fn record_error(&self, _error: &PipelineError) {}
        fn compiler_rejected(&self, error: &QueryError) {
            self.0.lock().unwrap().push(error.rejection_reason());
        }
        fn finish(&self, _row_count: usize, _redacted_count: usize) {}
    }

    fn context(query: &str, security_context: Option<SecurityContext>) -> QueryPipelineContext {
        let ontology = Arc::new(Ontology::load_embedded().unwrap());
        let mut server_extensions = pipeline::TypeMap::default();
        server_extensions.insert(compiler::data_model::clickhouse(Arc::clone(&ontology)).unwrap());
        server_extensions.insert(Arc::new(settings::QuerySettings::default()));
        QueryPipelineContext {
            frontend: Frontend::Gql,
            query: query.to_string(),
            compiled: None,
            ontology,
            security_context,
            server_extensions,
            phases: Default::default(),
        }
    }

    #[tokio::test]
    // unit-test: the rejection metric is an observer side effect that fixtures do not record
    async fn compiler_rejections_reach_the_observer_with_their_reason() {
        for (query, expected) in [
            ("not a query", RejectionReason::Parse),
            (
                "MATCH (x:NotARealEntity) RETURN x.id",
                RejectionReason::Ontology,
            ),
        ] {
            let security_context = SecurityContext::new(1, vec!["1/".into()]).unwrap();
            let mut ctx = context(query, Some(security_context));
            let obs = &mut RejectionLog::default();

            let error = CompilationStage::<ClickHouseDataModel>::default()
                .execute(&mut ctx, obs)
                .await
                .unwrap_err();

            let PipelineError::Compile { reason, .. } = error else {
                panic!("expected a compile error, got {error:?}");
            };
            assert_eq!(reason, expected, "{query}");
            assert_eq!(*obs.0.lock().unwrap(), [expected], "{query}");
        }
    }

    #[tokio::test]
    // unit-test: fixtures always supply a security context, so its absence has no query form
    async fn missing_security_context_is_not_a_compiler_rejection() {
        let mut ctx = context("not a query", None);
        let obs = &mut RejectionLog::default();

        let error = CompilationStage::<ClickHouseDataModel>::default()
            .execute(&mut ctx, obs)
            .await
            .unwrap_err();

        assert!(
            matches!(
                error,
                PipelineError::Compile {
                    reason: RejectionReason::Security,
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(obs.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    // unit-test: a compilation stage wired without its data model is a server wiring error; every scenario wires the stage correctly, so the error path has no query form
    async fn a_stage_without_its_data_model_fails() {
        let mut ctx = QueryPipelineContext {
            frontend: Frontend::Gql,
            query: "MATCH (d:Definition {id: 1}) RETURN d.name".to_string(),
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
