use std::sync::Arc;

use compiler::{AccessLevel, AuthorizedPath, Frontend, SecurityContext, compile};
use named_queries::{BindingValues, Language, NamedQueries};
use ontology::Ontology;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::render::{RenderedQuery, render_playbook_all_steps};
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
    pub ontology: Arc<Ontology>,
}

impl CheckEnv {
    pub fn load_default() -> Result<Self, PlaybookError> {
        let named_queries = NamedQueries::load_embedded().map_err(|e| PlaybookError::Invalid {
            name: "check".into(),
            message: format!("failed to load embedded named queries: {e}"),
        })?;
        let ontology = Arc::new(
            Ontology::load_embedded().map_err(|e| PlaybookError::Invalid {
                name: "check".into(),
                message: format!("failed to load embedded ontology: {e}"),
            })?,
        );
        Ok(Self {
            named_queries,
            ontology,
        })
    }

    pub fn check(&self, playbook: &Playbook) -> CheckReport {
        check_playbook(playbook, &self.named_queries, &self.ontology)
    }
}

pub fn check_playbook_with_defaults(playbook: &Playbook) -> Result<CheckReport, PlaybookError> {
    let env = CheckEnv::load_default()?;
    Ok(env.check(playbook))
}

pub fn check_playbook(
    playbook: &Playbook,
    named_queries: &NamedQueries,
    ontology: &Arc<Ontology>,
) -> CheckReport {
    let mut errors = Vec::new();
    let mut steps = Vec::new();

    if let Err(err) = playbook.validate_structure(None) {
        errors.push(err.to_string());
    }

    let examples = playbook.example_inputs();
    let rendered = match render_playbook_all_steps(playbook, &examples) {
        Ok(rendered) => rendered,
        Err(err) => {
            errors.push(err.to_string());
            return CheckReport {
                name: playbook.name.clone(),
                version: playbook.version.clone(),
                ok: false,
                steps,
                errors,
            };
        }
    };

    let security_ctx = match SecurityContext::new_with_roles(
        1,
        vec![AuthorizedPath::new("1/", AccessLevel::Owner as u32)],
    ) {
        Ok(ctx) => ctx,
        Err(err) => {
            errors.push(format!("failed to construct check security context: {err}"));
            return CheckReport {
                name: playbook.name.clone(),
                version: playbook.version.clone(),
                ok: false,
                steps,
                errors,
            };
        }
    };

    let bindings = BindingValues { current_user_id: 1 };

    for step in &rendered.steps {
        match &step.query {
            RenderedQuery::Named { name, parameters } => {
                let envelope = build_named_envelope(name, parameters);
                match named_queries.render_request_language(&envelope, Language::Gql, &bindings) {
                    Ok(rendered_q) => {
                        match compile(&rendered_q.text, Frontend::Gql, ontology, &security_ctx) {
                            Ok(_) => steps.push(StepCheck {
                                id: step.id.clone(),
                                kind: format!("named:{name}"),
                                ok: true,
                                detail: "validated parameters and compiled against ontology".into(),
                            }),
                            Err(err) => {
                                let msg = format!(
                                    "step `{}` (named `{name}`): compiled query failed: {err}",
                                    step.id
                                );
                                errors.push(msg.clone());
                                steps.push(StepCheck {
                                    id: step.id.clone(),
                                    kind: format!("named:{name}"),
                                    ok: false,
                                    detail: msg,
                                });
                            }
                        }
                    }
                    Err(err) => {
                        let msg = format!("step `{}` (named `{name}`): {err}", step.id);
                        errors.push(msg.clone());
                        steps.push(StepCheck {
                            id: step.id.clone(),
                            kind: format!("named:{name}"),
                            ok: false,
                            detail: msg,
                        });
                    }
                }
            }
            RenderedQuery::Gql { query } => {
                match compile(query, Frontend::Gql, ontology, &security_ctx) {
                    Ok(_) => steps.push(StepCheck {
                        id: step.id.clone(),
                        kind: "gql".into(),
                        ok: true,
                        detail: "compiled GQL against ontology".into(),
                    }),
                    Err(err) => {
                        let msg = format!("step `{}` (gql): {err}", step.id);
                        errors.push(msg.clone());
                        steps.push(StepCheck {
                            id: step.id.clone(),
                            kind: "gql".into(),
                            ok: false,
                            detail: msg,
                        });
                    }
                }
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

fn build_named_envelope(name: &str, parameters: &Map<String, Value>) -> String {
    if parameters.is_empty() {
        json!({ "name": name }).to_string()
    } else {
        json!({ "name": name, "parameters": parameters }).to_string()
    }
}
