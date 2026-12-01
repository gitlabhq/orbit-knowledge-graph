use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::dsl::{
    CastTarget, ParsedType, TemplatePart, parse_gql_template, parse_param_expr,
    parse_prompt_template, parse_type_expr, parse_when_expr,
};

#[derive(Debug, Error)]
pub enum PlaybookError {
    #[error("failed to read {path}: {message}")]
    Read { path: String, message: String },

    #[error("failed to parse {path}: {message}")]
    Parse { path: String, message: String },

    #[error("playbook `{name}`: {message}")]
    Invalid { name: String, message: String },

    #[error("playbook `{0}` not found")]
    NotFound(String),

    #[error("input error: {0}")]
    Input(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerKind {
    OnDemand,
    Mr,
    PipelineFailed,
    Schedule,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputSpec {
    #[serde(rename = "type")]
    pub type_expr: String,
    #[serde(default)]
    pub description: Option<String>,
    pub example: Value,
}

impl InputSpec {
    pub fn parsed_type(&self) -> Result<ParsedType, String> {
        parse_type_expr(&self.type_expr)
    }

    pub fn required(&self) -> bool {
        self.parsed_type().map(|t| !t.optional).unwrap_or(true)
    }

    pub fn default_value(&self) -> Option<Value> {
        self.parsed_type().ok().and_then(|t| t.default)
    }

    pub fn validate_value(&self, input_name: &str, value: &Value) -> Result<(), String> {
        let parsed = self.parsed_type()?;
        parsed.base.validate(input_name, value)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryStep {
    pub id: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub when: Option<String>,
    #[serde(default)]
    pub named: Option<String>,
    #[serde(default)]
    pub parameters: BTreeMap<String, Value>,
    #[serde(default)]
    pub gql: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputTarget {
    #[default]
    Stdout,
    MrNote,
    Issue,
    File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    #[default]
    Llm,
    Raw,
    Gql,
}

impl OutputFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Llm => "llm",
            Self::Raw => "raw",
            Self::Gql => "gql",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputConfig {
    #[serde(default)]
    pub target: OutputTarget,
    #[serde(default)]
    pub format: OutputFormat,
    #[serde(default)]
    pub path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Playbook {
    pub name: String,
    #[serde(default = "default_version")]
    pub version: String,
    pub description: String,
    #[serde(default)]
    pub triggers: Vec<TriggerKind>,
    #[serde(default)]
    pub inputs: BTreeMap<String, InputSpec>,
    pub queries: Vec<QueryStep>,
    #[serde(default)]
    pub prompt: Option<String>,
    #[serde(default)]
    pub output: OutputConfig,
}

fn default_version() -> String {
    "0.1.0".to_string()
}

impl Playbook {
    pub fn from_yaml(path: &str, content: &str) -> Result<Self, PlaybookError> {
        let playbook: Self =
            orbit_utils::yaml::from_str(content).map_err(|e| PlaybookError::Parse {
                path: path.to_string(),
                message: e.to_string(),
            })?;
        playbook.validate_structure(Some(path))?;
        Ok(playbook)
    }

    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, PlaybookError> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path).map_err(|e| PlaybookError::Read {
            path: path.display().to_string(),
            message: e.to_string(),
        })?;
        Self::from_yaml(&path.display().to_string(), &content)
    }

    pub fn example_inputs(&self) -> Map<String, Value> {
        self.inputs
            .iter()
            .map(|(k, spec)| (k.clone(), spec.example.clone()))
            .collect()
    }

    pub fn validate_structure(&self, source_path: Option<&str>) -> Result<(), PlaybookError> {
        let invalid = |msg: String| PlaybookError::Invalid {
            name: self.name.clone(),
            message: msg,
        };

        if !is_valid_playbook_name(&self.name) {
            return Err(invalid(format!(
                "invalid name `{}`; must match [a-z][a-z0-9_-]* (max 64 chars)",
                self.name
            )));
        }

        if let Some(path) = source_path
            && let Some(stem) = Path::new(path).file_stem().and_then(|s| s.to_str())
            && stem != self.name
        {
            return Err(invalid(format!(
                "file stem `{stem}` does not match playbook name `{}`",
                self.name
            )));
        }

        if semver::Version::parse(&self.version).is_err() {
            return Err(invalid(format!(
                "version `{}` is not valid semver",
                self.version
            )));
        }

        let desc_len = self.description.trim().len();
        if desc_len == 0 || desc_len > 240 {
            return Err(invalid(
                "description must be between 1 and 240 characters".into(),
            ));
        }

        for (input_name, spec) in &self.inputs {
            if !is_valid_snake_ident(input_name) {
                return Err(invalid(format!(
                    "invalid input name `{input_name}`; must match [a-z][a-z0-9_]*"
                )));
            }
            let parsed = spec
                .parsed_type()
                .map_err(|e| invalid(format!("input `{input_name}`: {e}")))?;
            parsed
                .base
                .validate(input_name, &spec.example)
                .map_err(|e| invalid(format!("example for {e}")))?;
            if let Some(default_val) = &parsed.default {
                parsed
                    .base
                    .validate(input_name, default_val)
                    .map_err(|e| invalid(format!("default for {e}")))?;
            }
        }

        if self.queries.is_empty() {
            return Err(invalid("queries must contain at least one step".into()));
        }

        let mut seen_ids = BTreeSet::new();
        for step in &self.queries {
            if !is_valid_snake_ident(&step.id) {
                return Err(invalid(format!(
                    "invalid query step id `{}`; must match [a-z][a-z0-9_]*",
                    step.id
                )));
            }
            if !seen_ids.insert(step.id.as_str()) {
                return Err(invalid(format!("duplicate query step id `{}`", step.id)));
            }

            if let Some(when_src) = &step.when {
                let expr = parse_when_expr(when_src)
                    .map_err(|e| invalid(format!("step `{}`: {e}", step.id)))?;
                let mut refs = Vec::new();
                expr.referenced_inputs(&mut refs);
                for req in refs {
                    if !self.inputs.contains_key(&req) {
                        return Err(invalid(format!(
                            "step `{}` `when` references undeclared input `{req}`",
                            step.id
                        )));
                    }
                }
            }

            match (&step.named, &step.gql) {
                (Some(named), None) => {
                    if !is_valid_snake_ident(named) {
                        return Err(invalid(format!(
                            "step `{}` has invalid named query `{named}`",
                            step.id
                        )));
                    }
                    for val in step.parameters.values() {
                        validate_param_refs(&self.name, &step.id, val, &self.inputs)?;
                    }
                }
                (None, Some(gql)) => {
                    if gql.trim().is_empty() {
                        return Err(invalid(format!("step `{}` has empty gql", step.id)));
                    }
                    if !step.parameters.is_empty() {
                        return Err(invalid(format!(
                            "step `{}` cannot set `parameters` alongside inline `gql`",
                            step.id
                        )));
                    }
                    let parts = parse_gql_template(gql)
                        .map_err(|e| invalid(format!("step `{}`: {e}", step.id)))?;
                    for part in parts {
                        if let TemplatePart::Var(v) = part
                            && !self.inputs.contains_key(&v.name)
                        {
                            return Err(invalid(format!(
                                "step `{}` gql references undeclared input `{}`",
                                step.id, v.name
                            )));
                        }
                    }
                }
                (Some(_), Some(_)) => {
                    return Err(invalid(format!(
                        "step `{}` cannot set both `named` and `gql`",
                        step.id
                    )));
                }
                (None, None) => {
                    return Err(invalid(format!(
                        "step `{}` must set either `named` or `gql`",
                        step.id
                    )));
                }
            }
        }

        if let Some(prompt) = &self.prompt {
            let parts =
                parse_prompt_template(prompt).map_err(|e| invalid(format!("prompt: {e}")))?;
            for part in parts {
                if let TemplatePart::Var(v) = part
                    && !self.inputs.contains_key(&v.name)
                {
                    return Err(invalid(format!(
                        "prompt references undeclared input `{}`",
                        v.name
                    )));
                }
            }
        }

        if self.output.target == OutputTarget::File {
            let path_str = self.output.path.as_deref().unwrap_or("").trim();
            if path_str.is_empty() {
                return Err(invalid(
                    "output.target `file` requires a non-empty output.path".into(),
                ));
            }
            let p = Path::new(path_str);
            if p.is_absolute()
                || p.components().any(|c| {
                    matches!(
                        c,
                        std::path::Component::ParentDir
                            | std::path::Component::RootDir
                            | std::path::Component::Prefix(_)
                    )
                })
            {
                return Err(invalid(format!(
                    "output.path `{path_str}` must be a relative path without `..`"
                )));
            }
        }

        Ok(())
    }
}

fn validate_param_refs(
    playbook_name: &str,
    step_id: &str,
    value: &Value,
    declared: &BTreeMap<String, InputSpec>,
) -> Result<(), PlaybookError> {
    match value {
        Value::String(s) => {
            if let Some(var) = parse_param_expr(s).map_err(|e| PlaybookError::Invalid {
                name: playbook_name.to_string(),
                message: format!("step `{step_id}`: {e}"),
            })? {
                if !declared.contains_key(&var.name) {
                    return Err(PlaybookError::Invalid {
                        name: playbook_name.to_string(),
                        message: format!(
                            "step `{step_id}` parameter references undeclared input `{}`",
                            var.name
                        ),
                    });
                }
                if var.cast == Some(CastTarget::Ident) {
                    return Err(PlaybookError::Invalid {
                        name: playbook_name.to_string(),
                        message: format!(
                            "step `{step_id}`: `| ident` cast is only valid inside inline `gql` templates"
                        ),
                    });
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                validate_param_refs(playbook_name, step_id, item, declared)?;
            }
        }
        Value::Object(map) => {
            for v in map.values() {
                validate_param_refs(playbook_name, step_id, v, declared)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn is_valid_playbook_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value.chars().next().is_some_and(|c| c.is_ascii_lowercase())
        && value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn is_valid_snake_ident(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value.chars().next().is_some_and(|c| c.is_ascii_lowercase())
        && value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}
