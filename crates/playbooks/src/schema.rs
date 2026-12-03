use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::dsl::{BaseType, ParsedType, parse_type_expr};
use crate::render::render_playbook;

#[derive(Debug, Error)]
pub enum PlaybookError {
    #[error("{0}")]
    Invalid(String),
    #[error("playbook `{0}` not found")]
    NotFound(String),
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
#[serde(untagged)]
pub enum InputSpec {
    Typed(TypedInput),
    Value(Value),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypedInput {
    #[serde(rename = "type")]
    pub type_expr: String,
    #[serde(default)]
    pub description: Option<String>,
    pub example: Value,
}

impl InputSpec {
    pub fn parsed_type(&self) -> Result<ParsedType, String> {
        match self {
            Self::Typed(t) => parse_type_expr(&t.type_expr),
            Self::Value(v) => Ok(ParsedType {
                base: BaseType::from_value(v)?,
                optional: true,
                default: Some(v.clone()),
            }),
        }
    }

    pub fn example(&self) -> &Value {
        match self {
            Self::Typed(t) => &t.example,
            Self::Value(v) => v,
        }
    }

    pub fn required(&self) -> bool {
        self.parsed_type().map(|t| !t.optional).unwrap_or(true)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtractSpec {
    pub node: String,
    pub field: String,
    #[serde(default)]
    pub first: bool,
    pub example: Value,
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
    #[serde(default)]
    pub extract: BTreeMap<String, ExtractSpec>,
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
    "0.1.0".into()
}

impl Playbook {
    pub fn from_yaml(path: &str, content: &str) -> Result<Self, PlaybookError> {
        let pb: Self = orbit_utils::yaml::from_str(content)
            .map_err(|e| PlaybookError::Invalid(format!("parse {path}: {e}")))?;
        pb.validate_structure(Some(path))?;
        Ok(pb)
    }

    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, PlaybookError> {
        let p = path.as_ref();
        let content = std::fs::read_to_string(p)
            .map_err(|e| PlaybookError::Invalid(format!("read {}: {e}", p.display())))?;
        Self::from_yaml(&p.display().to_string(), &content)
    }

    pub fn example_inputs(&self) -> Map<String, Value> {
        self.inputs
            .iter()
            .map(|(k, s)| (k.clone(), s.example().clone()))
            .collect()
    }

    pub fn extract_examples(&self) -> Map<String, Value> {
        self.queries
            .iter()
            .flat_map(|s| {
                s.extract
                    .iter()
                    .map(|(k, e)| (k.clone(), e.example.clone()))
            })
            .collect()
    }

    pub fn has_var(&self, name: &str) -> bool {
        self.inputs.contains_key(name) || self.queries.iter().any(|s| s.extract.contains_key(name))
    }

    pub fn validate_structure(&self, source_path: Option<&str>) -> Result<(), PlaybookError> {
        let fail = |msg: String| PlaybookError::Invalid(format!("playbook `{}`: {msg}", self.name));

        if !is_ident(&self.name, true) {
            return Err(fail(format!("invalid name `{}`", self.name)));
        }
        if let Some(stem) = source_path.and_then(|p| Path::new(p).file_stem()?.to_str())
            && stem != self.name
        {
            return Err(fail(format!("file stem `{stem}` != `{}`", self.name)));
        }
        if semver::Version::parse(&self.version).is_err() {
            return Err(fail(format!("invalid semver `{}`", self.version)));
        }
        if !(1..=240).contains(&self.description.trim().len()) {
            return Err(fail("description must be 1..=240 chars".into()));
        }
        for (name, spec) in &self.inputs {
            if !is_ident(name, false) {
                return Err(fail(format!("invalid input `{name}`")));
            }
            let ty = spec
                .parsed_type()
                .map_err(|e| fail(format!("input `{name}`: {e}")))?;
            ty.base
                .validate(name, spec.example())
                .map_err(|e| fail(format!("example: {e}")))?;
            if let Some(def) = &ty.default {
                ty.base
                    .validate(name, def)
                    .map_err(|e| fail(format!("default: {e}")))?;
            }
        }
        if self.queries.is_empty() {
            return Err(fail("queries must not be empty".into()));
        }

        let mut seen = BTreeSet::new();
        let mut seen_vars: BTreeSet<&str> = self.inputs.keys().map(String::as_str).collect();
        for step in &self.queries {
            if !is_ident(&step.id, false) || !seen.insert(step.id.as_str()) {
                return Err(fail(format!("invalid or duplicate step `{}`", step.id)));
            }
            match (&step.named, &step.gql) {
                (Some(n), None) if is_ident(n, false) => {}
                (None, Some(g)) if !g.trim().is_empty() && step.parameters.is_empty() => {}
                _ => {
                    return Err(fail(format!(
                        "step `{}` must set valid `named` or `gql`",
                        step.id
                    )));
                }
            }
            for (var, spec) in &step.extract {
                if !is_ident(var, false) || !seen_vars.insert(var.as_str()) {
                    return Err(fail(format!(
                        "step `{}` invalid or duplicate extract `{var}`",
                        step.id
                    )));
                }
                if spec.node.trim().is_empty() || spec.field.trim().is_empty() {
                    return Err(fail(format!(
                        "step `{}` extract `{var}` needs non-empty node and field",
                        step.id
                    )));
                }
            }
        }

        if self.output.target == OutputTarget::File {
            let p = Path::new(self.output.path.as_deref().unwrap_or("").trim());
            if p.as_os_str().is_empty()
                || p.is_absolute()
                || p.components().any(|c| {
                    matches!(
                        c,
                        Component::ParentDir | Component::RootDir | Component::Prefix(_)
                    )
                })
            {
                return Err(fail("output.path must be relative without `..`".into()));
            }
        }

        render_playbook(self, &self.example_inputs(), false)?;
        Ok(())
    }
}

fn is_ident(s: &str, allow_dash: bool) -> bool {
    (1..=64).contains(&s.len())
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.chars().all(|c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || (allow_dash && c == '-')
        })
}
