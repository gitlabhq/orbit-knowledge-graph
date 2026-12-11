pub mod analytics;
pub mod ast;
pub mod constants;
pub mod data_model;
pub mod error;
pub mod input;
pub(crate) mod query_limits;

pub mod tp_bounds;
pub mod types;

pub mod config;
pub mod passes;

pub use ast::ddl;
pub use ast::{Expr, JoinType, Node, Op, OrderExpr, Query, SelectExpr, TableRef};
pub use constants::{
    EDGE_DST_KIND_SUFFIX, EDGE_DST_SUFFIX, EDGE_KIND_SUFFIX, EDGE_SRC_KIND_SUFFIX, EDGE_SRC_SUFFIX,
    edge_kinds_column, hydration_node_alias, internal_column_prefix, neighbor_id_column,
    neighbor_is_outgoing_column, neighbor_type_column, path_column, relationship_type_column,
};
pub use error::{QueryError, RejectionReason, Result};
pub use input::{
    ColumnSelection, DynamicColumnMode, FilterOp, Input, InputFilter, InputNode, QueryType,
};
pub use ontology::{Ontology, OntologyError};
pub use query_data_model::EntityAuthConfig;

pub use analytics::ExecMetrics;
pub use passes::codegen::{
    CompiledQueryContext, ParamValue, ParameterizedQuery, SqlDialect,
    clickhouse::emit_simple_query, codegen,
    ddl::duckdb::emit_create_table as emit_duckdb_create_table, ddl::duckdb::generate_local_ddl,
    ddl::generate_local_tables,
};
pub use passes::frontend::{Frontend, gql};
pub use passes::hydrate::{
    DynamicEntityColumns, HydrationKind, HydrationPlan, HydrationTemplate, VirtualColumnRequest,
    generate_hydration_plan,
};
pub use passes::normalize::build_entity_auth;
pub use passes::plan::HydrationCompileOptions;
pub use passes::result_contract::{EdgeMeta, RedactionNode, ResultContext};
pub use types::{AccessLevel, AuthorizedPath, DEFAULT_PATH_ACCESS_LEVEL, Realm, SecurityContext};

use std::sync::Arc;

use ::settings::QuerySettings;
use config::CompilerCtx as _;

pub(crate) fn finish<C: config::Pipeline>(
    ctx: &mut C,
    observer: &mut impl config::PhaseObserver,
) -> Result<CompiledQueryContext> {
    config::run_observed(ctx, observer).and_then(|()| {
        ctx.take_output().ok_or_else(|| {
            error::QueryError::PipelineInvariant("pipeline did not produce output".into())
        })
    })
}

#[must_use = "the compiled query context should be used"]
pub fn compile(
    raw: &str,
    fe: Frontend,
    ontology: &Arc<Ontology>,
    ctx: &SecurityContext,
    settings: &Arc<QuerySettings>,
) -> Result<CompiledQueryContext> {
    let data_model = data_model::clickhouse(Arc::clone(ontology))
        .map_err(|error| QueryError::PipelineInvariant(error.to_string()))?;
    compile_model(raw, fe, &data_model, Some(ctx), settings)
}

pub enum CompileSource<'a> {
    Raw(&'a str, Frontend),
    Parsed(Box<gql::ParsedQuery>),
}

impl CompileSource<'_> {
    pub(crate) fn frontend(&self) -> Frontend {
        match self {
            Self::Raw(_, fe) => *fe,
            Self::Parsed(_) => Frontend::Gql,
        }
    }

    pub(crate) fn load(self, ctx: &mut impl config::CompilerCtx) {
        match self {
            Self::Raw(raw, _) => ctx.set_raw(raw.to_string()),
            Self::Parsed(query) => query.load(ctx),
        }
    }
}

pub trait CompileTarget: Sized {
    fn phases(fe: Frontend) -> config::PhaseTable;

    fn compile_observed(
        source: CompileSource,
        model: &Arc<Self>,
        security: Option<&SecurityContext>,
        settings: &Arc<QuerySettings>,
        observer: &mut impl config::PhaseObserver,
    ) -> Result<CompiledQueryContext>;

    fn compile(
        source: CompileSource,
        model: &Arc<Self>,
        security: Option<&SecurityContext>,
        settings: &Arc<QuerySettings>,
    ) -> Result<CompiledQueryContext> {
        Self::compile_observed(source, model, security, settings, &mut config::NoObserver)
    }
}

pub fn compile_model<M: CompileTarget>(
    raw: &str,
    fe: Frontend,
    model: &Arc<M>,
    security: Option<&SecurityContext>,
    settings: &Arc<QuerySettings>,
) -> Result<CompiledQueryContext> {
    M::compile(CompileSource::Raw(raw, fe), model, security, settings)
}

pub fn local_data_model(
    ontology: &Arc<Ontology>,
) -> Result<Arc<query_data_model::DuckDbDataModel>> {
    let mut ontology = ontology.as_ref().clone();
    ontology.remove_data_model_optimizations();
    data_model::duckdb(Arc::new(ontology))
        .map_err(|error| QueryError::PipelineInvariant(error.to_string()))
}

/// Compile a graph query into DuckDB SQL for local execution.
///
/// Collapses edge tables to the local single-table layout before compiling.
/// No security or hydration phases — local mode trusts all data.
#[must_use = "the compiled query context should be used"]
pub fn compile_local(
    raw: &str,
    fe: Frontend,
    ontology: &Arc<Ontology>,
    settings: &Arc<QuerySettings>,
) -> Result<CompiledQueryContext> {
    compile_model(raw, fe, &local_data_model(ontology)?, None, settings)
}

pub fn validate_normalize(raw: &str, fe: Frontend, ontology: &Arc<Ontology>) -> Result<Input> {
    let data_model = data_model::clickhouse(Arc::clone(ontology))
        .map_err(|error| QueryError::PipelineInvariant(error.to_string()))?;
    let (result, input) = match fe {
        Frontend::Gql => {
            let mut ctx = config::ValidateNormalizeGqlCtx::new(data_model);
            ctx.set_raw(raw.to_string());
            (
                config::run_observed(&mut ctx, &mut config::NoObserver),
                ctx.take_input(),
            )
        }
    };
    result.and_then(|()| {
        input.ok_or_else(|| {
            error::QueryError::PipelineInvariant("validate_normalize produced no input".into())
        })
    })
}

pub fn compile_input(
    input: Input,
    options: HydrationCompileOptions,
    ontology: &Arc<Ontology>,
    ctx: &SecurityContext,
    settings: &Arc<QuerySettings>,
) -> Result<CompiledQueryContext> {
    let data_model = data_model::clickhouse(Arc::clone(ontology))
        .map_err(|error| QueryError::PipelineInvariant(error.to_string()))?;
    compile_input_model(input, options, &data_model, ctx, settings)
}

pub fn compile_input_model(
    input: Input,
    options: HydrationCompileOptions,
    data_model: &Arc<query_data_model::ClickHouseDataModel>,
    ctx: &SecurityContext,
    settings: &Arc<QuerySettings>,
) -> Result<CompiledQueryContext> {
    let mut ctx =
        config::ChHydrationCtx::new(ctx.clone(), Arc::clone(settings), Arc::clone(data_model));
    ctx.set_input(input);
    ctx.set_hydration_options(options);
    config::run_observed(&mut ctx, &mut config::NoObserver).and_then(|()| {
        ctx.take_output().ok_or_else(|| {
            error::QueryError::PipelineInvariant("pipeline did not produce output".into())
        })
    })
}

#[cfg(test)]
pub(crate) mod testkit {
    use std::sync::Arc;

    use settings::QuerySettings;

    use crate::types::SecurityContext;

    pub fn non_admin_ctx() -> SecurityContext {
        SecurityContext::new(1, vec!["1/".into()]).unwrap()
    }

    pub fn query_settings() -> Arc<QuerySettings> {
        Arc::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::LazyLock;

    static ONTOLOGY: LazyLock<Arc<Ontology>> =
        LazyLock::new(|| Arc::new(Ontology::load_embedded().expect("ontology must load")));

    #[test]
    // unit-test: the fixture harness always supplies a security context, so compile_model with None on a ClickHouse model returning Error::Security is unreachable from YAML
    fn compile_targets_select_the_pipeline_by_data_model() {
        let query = "MATCH (d:Definition {id: 1}) RETURN d.name";
        let clickhouse = data_model::clickhouse(Arc::clone(&ONTOLOGY)).unwrap();
        let duckdb = data_model::duckdb(Arc::clone(&ONTOLOGY)).unwrap();

        let error = compile_model(
            query,
            Frontend::Gql,
            &clickhouse,
            None,
            &testkit::query_settings(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("security context is required"));
        assert!(matches!(error, QueryError::Security(_)));
        let local = compile_model(
            query,
            Frontend::Gql,
            &duckdb,
            None,
            &testkit::query_settings(),
        )
        .unwrap();
        assert_eq!(local.base.dialect, SqlDialect::DuckDb);
        let remote = compile_model(
            query,
            Frontend::Gql,
            &clickhouse,
            Some(&testkit::non_admin_ctx()),
            &testkit::query_settings(),
        )
        .unwrap();
        assert_eq!(remote.base.dialect, SqlDialect::ClickHouse);
    }
}
