use std::sync::Arc;

use compiler::{AccessLevel, AuthorizedPath, Frontend, SecurityContext, compile_model};
use named_queries::{BindingValues, Language, NamedQueries};
use ontology::Ontology;
use query_data_model::ClickHouseDataModel;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::render::{RenderedQuery, render_playbook};
use crate::schema::{Playbook, PlaybookError};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepCheck {
    pub id: String,
    pub kind: String,
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckReport {
    pub name: String,
    pub version: String,
    pub ok: bool,
    pub steps: Vec<StepCheck>,
    pub errors: Vec<String>,
}

pub struct CheckEnv {
    pub named_queries: NamedQueries,
    pub data_model: Arc<ClickHouseDataModel>,
}

impl CheckEnv {
    pub fn load_default() -> Result<Self, PlaybookError> {
        Ok(Self {
            named_queries: NamedQueries::load_embedded()
                .map_err(|e| PlaybookError::Invalid(e.to_string()))?,
            data_model: compiler::data_model::clickhouse(
                Arc::new(
                    Ontology::load_embedded().map_err(|e| PlaybookError::Invalid(e.to_string()))?,
                ),
                orbit_server_config::AppConfig::embedded_defaults().query,
            )
            .map_err(|e| PlaybookError::Invalid(e.to_string()))?,
        })
    }

    pub fn check(&self, playbook: &Playbook) -> CheckReport {
        check_playbook(playbook, &self.named_queries, &self.data_model)
    }
}

pub fn check_playbook(
    playbook: &Playbook,
    named_queries: &NamedQueries,
    data_model: &Arc<ClickHouseDataModel>,
) -> CheckReport {
    let mut errors: Vec<String> = playbook
        .validate_structure(None)
        .err()
        .map(|e| e.to_string())
        .into_iter()
        .collect();
    let fail = |errors| CheckReport {
        name: playbook.name.clone(),
        version: playbook.version.clone(),
        ok: false,
        steps: Vec::new(),
        errors,
    };

    let rendered = match render_playbook(playbook, &playbook.example_inputs(), false) {
        Ok(r) => r,
        Err(e) => {
            errors.push(e.to_string());
            return fail(errors);
        }
    };
    let ctx = match SecurityContext::new_with_roles(
        1,
        vec![AuthorizedPath::new("1/", AccessLevel::Owner as u32)],
    ) {
        Ok(c) => c,
        Err(e) => {
            errors.push(e.to_string());
            return fail(errors);
        }
    };

    let bindings = BindingValues { current_user_id: 1 };
    let mut steps = Vec::with_capacity(rendered.steps.len());
    for step in &rendered.steps {
        let (kind, res) = match &step.query {
            RenderedQuery::Named { name, parameters } => {
                let env = if parameters.is_empty() {
                    json!({ "name": name })
                } else {
                    json!({ "name": name, "parameters": parameters })
                };
                let r = named_queries
                    .render_request(&env.to_string(), Language::Gql, &bindings)
                    .map_err(|e| format!("step `{}` ({name}): {e}", step.id))
                    .and_then(|q| {
                        compile_model(&q.text, Frontend::Gql, data_model, Some(&ctx))
                            .map(|_| "ok".into())
                            .map_err(|e| format!("step `{}` ({name}): {e}", step.id))
                    });
                (format!("named:{name}"), r)
            }
            RenderedQuery::Gql { query } => {
                let r = compile_model(query, Frontend::Gql, data_model, Some(&ctx))
                    .map(|_| "ok".into())
                    .map_err(|e| format!("step `{}`: {e}", step.id));
                ("gql".into(), r)
            }
        };
        match res {
            Ok(detail) => steps.push(StepCheck {
                id: step.id.clone(),
                kind,
                ok: true,
                detail,
            }),
            Err(msg) => {
                errors.push(msg.clone());
                steps.push(StepCheck {
                    id: step.id.clone(),
                    kind,
                    ok: false,
                    detail: msg,
                });
            }
        }
    }

    CheckReport {
        name: playbook.name.clone(),
        version: playbook.version.clone(),
        ok: errors.is_empty(),
        steps,
        errors,
    }
}
