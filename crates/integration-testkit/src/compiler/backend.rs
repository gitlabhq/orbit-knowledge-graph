use std::sync::Arc;

use query_data_model::{ClickHouseDataModel, DuckDbDataModel};
use query_engine::compiler;

use super::{Compiled, Expectations, Models, Scenario, clickhouse, hydration_input};
use crate::scenario::Backend;
use compiler::config::{self, CompilerCtx, PhaseObserver, PhaseTable, Pipeline};
use compiler::{CompileSource, CompileTarget, CompiledQueryContext, Frontend};

struct Observer<'a, 'b> {
    expectations: &'a Expectations<'b>,
    failures: Vec<String>,
}

impl PhaseObserver for Observer<'_, '_> {
    fn phase<C: Pipeline>(&mut self, phase: &'static str, ctx: &C) {
        self.failures
            .extend(self.expectations.check_phase(phase, ctx));
    }

    fn finished<C: Pipeline>(&mut self, result: &compiler::Result<()>, ctx: &mut C) {
        let expectations = self.expectations;
        match (result, expectations.rejection) {
            (Ok(()), Some(_)) => self.failures.push(format!(
                "{}: expected a rejection, but the query compiled",
                expectations.label
            )),
            (Err(error), Some(rejection)) => self.failures.extend(rejection.check(
                expectations.frontend,
                ctx.current_phase(),
                error,
                expectations.label,
            )),
            (Err(error), None) => self
                .failures
                .push(format!("{}: {error}", expectations.label)),
            (Ok(()), None) => {
                if let Some(output) = ctx.output() {
                    self.failures.extend(expectations.backend.check_output(
                        expectations.models,
                        output,
                        expectations.label,
                    ));
                }
            }
        }
    }
}

fn observe(
    expectations: &Expectations,
    phases: PhaseTable,
    compile: impl FnOnce(&mut Observer) -> Option<CompiledQueryContext>,
) -> Compiled {
    let failures = expectations.unknown_targets(phases);
    if !failures.is_empty() {
        return (failures, None);
    }
    let mut observer = Observer {
        expectations,
        failures,
    };
    let output = compile(&mut observer);
    (observer.failures, output)
}

fn security(scenario: &Scenario) -> compiler::SecurityContext {
    crate::query_scenario::build_security(&scenario.security)
}

impl Backend {
    pub(super) fn compile(
        self,
        scenario: &Scenario,
        models: &Models,
        language: &str,
        raw: &str,
        expectations: &Expectations,
    ) -> Compiled {
        let label = expectations.label;
        match (
            self,
            language.parse::<Frontend>(),
            scenario.hydration.as_ref(),
        ) {
            (Self::ClickHouse, Ok(Frontend::Gql), Some(setup)) => {
                let (input, options) = match hydration_input(setup, raw, models.remote.as_ref()) {
                    Ok(prepared) => prepared,
                    Err(error) => return (vec![format!("{label}: {error}")], None),
                };
                observe(expectations, config::ChHydrationCtx::PHASES, |observer| {
                    let mut ctx = config::ChHydrationCtx::new(
                        security(scenario),
                        Arc::clone(&models.settings),
                        Arc::clone(&models.remote),
                    );
                    ctx.set_input(input);
                    ctx.set_hydration_options(options);
                    config::run_observed(&mut ctx, observer).ok()?;
                    ctx.take_output()
                })
            }
            (Self::ClickHouse, Ok(frontend), None) => observe(
                expectations,
                ClickHouseDataModel::phases(frontend),
                |observer| {
                    ClickHouseDataModel::compile_observed(
                        CompileSource::Raw(raw, frontend),
                        &models.remote,
                        Some(&security(scenario)),
                        &models.settings,
                        observer,
                    )
                    .ok()
                },
            ),
            (Self::DuckDb, Ok(frontend), None) => observe(
                expectations,
                DuckDbDataModel::phases(frontend),
                |observer| {
                    DuckDbDataModel::compile_observed(
                        CompileSource::Raw(raw, frontend),
                        &models.local,
                        None,
                        &models.settings,
                        observer,
                    )
                    .ok()
                },
            ),
            _ => (
                vec![format!("{label}: no {self} pipeline for this fixture")],
                None,
            ),
        }
    }

    pub(super) fn settings(
        self,
        config: &settings::QueryConfig,
    ) -> Result<Vec<(String, String)>, String> {
        match self {
            Self::ClickHouse => config
                .to_clickhouse_settings()
                .map_err(|error| error.to_string()),
            Self::DuckDb => Err("DuckDB has no query settings".into()),
        }
    }

    pub(super) fn check_output(
        self,
        models: &Models,
        output: &compiler::CompiledQueryContext,
        label: &str,
    ) -> Vec<String> {
        let sql = output.base.render();
        match self {
            Self::DuckDb => models
                .local_database
                .query_arrow(&sql)
                .err()
                .map(|error| format!("{label}: DuckDB rejects the SQL: {error}\n{sql}"))
                .into_iter()
                .collect(),
            Self::ClickHouse => match clickhouse::check_cte_reads(&output.ast, &sql) {
                Ok(reads) => {
                    if reads.reads_other {
                        models.reads_other_cte.set(true);
                    }
                    reads
                        .failures
                        .into_iter()
                        .map(|read| format!("{label}: {read}"))
                        .collect()
                }
                Err(error) => vec![format!("{label}: {error}")],
            },
        }
    }

    pub(super) fn index_exists(self, models: &Models, table: &str, index: &str) -> bool {
        match self {
            Self::ClickHouse => models
                .remote
                .layout()
                .schema()
                .table(table)
                .is_some_and(|table| table.options.indexes.iter().any(|item| item.name == index)),
            Self::DuckDb => false,
        }
    }
}
