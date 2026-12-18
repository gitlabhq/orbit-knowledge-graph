use std::collections::HashMap;
use std::sync::Arc;

use jsonschema::Validator;
use ontology::Ontology;
use ontology::introspection::{IntrospectionScope, SchemaResponse, build_schema_response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use toon_format::{EncodeOptions, encode};

use super::registry::{CommandCatalogEntry, ToolDefinition};
use super::schema::query_dsl_version;
use super::{CommandRegistry, ToolRegistry};

#[derive(Debug, Error)]
pub enum ExecutorError {
    #[error("Tool not found: {0}")]
    NotFound(String),

    #[error("Invalid arguments: {0}")]
    InvalidArguments(String),

    #[error("Command is handled by Rails interceptor: {0}")]
    InterceptedCommand(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputFormat {
    #[default]
    Llm,
    Raw,
}

impl OutputFormat {
    pub fn from_str_lossy(s: &str) -> Self {
        match s {
            "raw" => Self::Raw,
            _ => Self::Llm,
        }
    }
}

#[derive(Debug)]
pub(crate) enum AgentCommand {
    GraphSchema {
        expand_nodes: Vec<String>,
        format: OutputFormat,
    },
    ResponseFormat {
        format: OutputFormat,
    },
    OrbitSkill {
        name: Option<String>,
        path: Option<String>,
        format: OutputFormat,
    },
}

struct CommandSchema {
    validator: Validator,
    property_names: Vec<String>,
}

impl std::fmt::Debug for CommandSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandSchema")
            .field("property_names", &self.property_names)
            .finish_non_exhaustive()
    }
}

impl CommandSchema {
    fn compile(definition: &ToolDefinition) -> Self {
        let validator = jsonschema::validator_for(&definition.parameters)
            .expect("advertised command schema must compile");

        let property_names = definition.parameters["properties"]
            .as_object()
            .map(|properties| properties.keys().cloned().collect())
            .unwrap_or_default();

        Self {
            validator,
            property_names,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ToolService {
    schemas: Arc<HashMap<String, CommandSchema>>,
}

impl Default for ToolService {
    fn default() -> Self {
        let definitions = CommandRegistry::get_all_commands()
            .into_iter()
            .chain(ToolRegistry::get_all_tools());

        let mut schemas = HashMap::new();
        for definition in definitions {
            schemas
                .entry(definition.name.clone())
                .or_insert_with(|| CommandSchema::compile(&definition));
        }

        Self {
            schemas: Arc::new(schemas),
        }
    }
}

impl ToolService {
    fn validate_arguments(
        &self,
        command_name: &str,
        arguments: &Value,
    ) -> Result<(), ExecutorError> {
        let Some(schema) = self.schemas.get(command_name) else {
            return Ok(());
        };

        let errors: Vec<String> = schema
            .validator
            .iter_errors(arguments)
            .map(|error| error.to_string())
            .collect();

        if errors.is_empty() {
            return Ok(());
        }

        let valid_parameters = if schema.property_names.is_empty() {
            "none".to_string()
        } else {
            schema.property_names.join(", ")
        };

        Err(ExecutorError::InvalidArguments(format!(
            "`{command_name}` rejected the given parameters: {}. \
             Valid parameters: {valid_parameters}. Call list_commands for the full schema.",
            errors.join("; "),
        )))
    }

    pub(crate) fn parse_command(
        &self,
        command_name: &str,
        arguments_json: &str,
    ) -> Result<AgentCommand, ExecutorError> {
        let arguments: Value = serde_json::from_str(arguments_json)
            .map_err(|e| ExecutorError::InvalidArguments(e.to_string()))?;

        self.validate_arguments(command_name, &arguments)?;
        let format = parse_format(&arguments);

        match command_name {
            "query_graph" => Err(ExecutorError::InterceptedCommand(command_name.to_string())),
            "get_graph_schema" => {
                let parameters: GetGraphSchemaArgs = serde_json::from_value(arguments)
                    .map_err(|error| ExecutorError::InvalidArguments(error.to_string()))?;
                Ok(AgentCommand::GraphSchema {
                    expand_nodes: parameters.resolve_expand_nodes(),
                    format,
                })
            }
            "get_response_format" => Ok(AgentCommand::ResponseFormat { format }),
            "get_orbit_skill" => {
                let parameters: GetOrbitSkillArgs = serde_json::from_value(arguments)
                    .map_err(|error| ExecutorError::InvalidArguments(error.to_string()))?;
                let name = parameters
                    .name
                    .map(|value| value.trim().to_string())
                    .filter(|value| !value.is_empty());
                let path = parameters
                    .path
                    .map(|value| value.trim().to_string())
                    .filter(|value| !value.is_empty());
                if name.is_none() && path.is_some() {
                    return Err(ExecutorError::InvalidArguments(
                        "path requires name; omit both to list available skills".into(),
                    ));
                }
                Ok(AgentCommand::OrbitSkill { name, path, format })
            }
            _ => Err(ExecutorError::NotFound(command_name.to_string())),
        }
    }

    pub fn build_schema_toon(
        ontology: &Ontology,
        expand_nodes: &[String],
    ) -> Result<String, ExecutorError> {
        Self::encode_schema_toon(&Self::schema_response(ontology, expand_nodes)?)
    }

    fn schema_response(
        ontology: &Ontology,
        expand_nodes: &[String],
    ) -> Result<SchemaResponse, ExecutorError> {
        build_schema_response(ontology, IntrospectionScope::All, expand_nodes)
            .map_err(|error| ExecutorError::InvalidArguments(format!("expand_nodes: {error}")))
    }

    pub fn encode_schema_toon(response: &SchemaResponse) -> Result<String, ExecutorError> {
        encode(response, &EncodeOptions::default())
            .map_err(|e| ExecutorError::InvalidArguments(format!("Failed to encode as toon: {e}")))
    }

    pub fn build_command_catalog_toon(
        commands: &[ToolDefinition],
    ) -> Result<String, ExecutorError> {
        #[derive(Serialize)]
        struct CommandCatalogToon {
            commands: Vec<CommandCatalogEntry>,
        }

        let catalog = CommandCatalogToon {
            commands: commands.iter().map(CommandCatalogEntry::from).collect(),
        };

        encode(&catalog, &EncodeOptions::default()).map_err(|e| {
            ExecutorError::InvalidArguments(format!(
                "Failed to encode command catalog as toon: {e}"
            ))
        })
    }

    pub fn build_query_dsl_version() -> String {
        query_dsl_version()
    }

    pub fn build_response_format_schema() -> &'static str {
        super::schema::query_response_schema()
    }

    pub fn build_response_format_version() -> String {
        query_engine::formatters::RAW_OUTPUT_FORMAT_VERSION.to_string()
    }

    pub fn render_graph_schema(
        ontology: &Ontology,
        expand_nodes: &[String],
        format: OutputFormat,
    ) -> Result<Value, ExecutorError> {
        match format {
            OutputFormat::Llm => Self::build_schema_toon(ontology, expand_nodes).map(Value::String),
            OutputFormat::Raw => {
                serde_json::to_value(Self::schema_response(ontology, expand_nodes)?)
                    .map_err(|error| ExecutorError::InvalidArguments(error.to_string()))
            }
        }
    }

    pub(crate) fn render_response_format(format: OutputFormat) -> Result<Value, ExecutorError> {
        let version = Self::build_response_format_version();
        let schema = Self::build_response_format_schema();
        let result = match format {
            OutputFormat::Llm => json!(format!(
                "ResponseFormat v{version} (JSON Schema):\n{schema}"
            )),
            OutputFormat::Raw => {
                let parsed_schema: Value = serde_json::from_str(schema).map_err(|e| {
                    ExecutorError::InvalidArguments(format!(
                        "Failed to parse response format schema: {e}"
                    ))
                })?;
                json!({
                    "schema": parsed_schema,
                    "version": version,
                })
            }
        };

        Ok(result)
    }

    pub(crate) fn render_orbit_skill(
        name: Option<&str>,
        path: Option<&str>,
        format: OutputFormat,
    ) -> Result<Value, ExecutorError> {
        let mcp_skills: Vec<crate::skills::SkillMetadata> = crate::skills::list_skills()
            .into_iter()
            .filter(|skill| !MCP_EXCLUDED_SKILLS.contains(&skill.name.as_str()))
            .collect();

        let Some(name) = name else {
            return match format {
                OutputFormat::Llm => {
                    #[derive(Serialize)]
                    struct SkillsListToon {
                        skills: Vec<crate::skills::SkillMetadata>,
                    }
                    encode(
                        &SkillsListToon { skills: mcp_skills },
                        &EncodeOptions::default(),
                    )
                    .map(Value::String)
                    .map_err(|e| {
                        ExecutorError::InvalidArguments(format!(
                            "Failed to encode skills list as toon: {e}"
                        ))
                    })
                }
                OutputFormat::Raw => Ok(json!({ "skills": mcp_skills })),
            };
        };

        let known_names: Vec<&str> = mcp_skills.iter().map(|skill| skill.name.as_str()).collect();
        if MCP_EXCLUDED_SKILLS.contains(&name) {
            return Err(ExecutorError::NotFound(format!(
                "Unknown skill {name:?}. Known skills: {known_names:?}"
            )));
        }

        let tree = crate::skills::get_skill(name, false).map_err(|_| {
            ExecutorError::NotFound(format!(
                "Unknown skill {name:?}. Known skills: {known_names:?}"
            ))
        })?;
        let files = tree.files.unwrap_or_default();
        let available_paths: Vec<&str> = files.iter().map(|file| file.path.as_str()).collect();
        let requested = path.map(normalize_skill_path).unwrap_or("SKILL.md");
        let Some(file) = files.iter().find(|file| file.path == requested) else {
            return Err(ExecutorError::NotFound(format!(
                "Unknown file {requested:?} in skill {:?}. Available files: {}",
                tree.metadata.name,
                available_paths.join(", ")
            )));
        };

        match format {
            OutputFormat::Llm => {
                let mut text = adapt_skill_for_mcp(&tree.metadata.name, &file.path, &file.content);
                if available_paths.len() > 1 {
                    if !text.ends_with('\n') {
                        text.push('\n');
                    }
                    text.push_str(&format!(
                        "\nAvailable files in `{}` (v{}) via `get_orbit_skill`: {}\n",
                        tree.metadata.name,
                        tree.metadata.version,
                        available_paths.join(", ")
                    ));
                }
                Ok(Value::String(text))
            }
            OutputFormat::Raw => Ok(json!({
                "name": tree.metadata.name,
                "version": tree.metadata.version,
                "path": file.path,
                "sha256": file.sha256,
                "content": file.content,
                "available_paths": available_paths,
            })),
        }
    }
}

const MCP_EXCLUDED_SKILLS: &[&str] = &["orbit-start"];
const MCP_EXCLUDED_ORBIT_SECTIONS: &[&str] = &["Prerequisites", "Running a query", "Managed CLI"];
const MCP_SKILL_PREAMBLE: &str = "MCP caller note: You are using GitLab Orbit through MCP (no Orbit CLI needed). Run GQL queries with `query_graph`, inspect schemas with `get_graph_schema`, and load other skills or reference files with `get_orbit_skill` (`name` and optional `path`).\n\n";

fn adapt_skill_for_mcp(skill_name: &str, path: &str, content: &str) -> String {
    let composed =
        orbit_prompts::compose_skill_manifests(content, "").unwrap_or_else(|_| content.to_string());
    let body = if skill_name == "orbit" && path == "SKILL.md" {
        let without_cli_sections = strip_markdown_sections(&composed, MCP_EXCLUDED_ORBIT_SECTIONS);
        strip_paragraphs_containing(&without_cli_sections, "references/local/cli.md")
    } else {
        composed
    };

    let mut out = String::with_capacity(MCP_SKILL_PREAMBLE.len() + body.len());
    out.push_str(MCP_SKILL_PREAMBLE);
    out.push_str(body.trim_start_matches('\n'));
    out
}

fn strip_markdown_sections(content: &str, headings: &[&str]) -> String {
    let mut out = String::with_capacity(content.len());
    let mut skipping = false;
    let mut in_fence = false;
    for line in content.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
        }
        if !in_fence && let Some(heading) = trimmed.strip_prefix("## ") {
            skipping = headings.contains(&heading.trim());
        }
        if !skipping {
            out.push_str(line);
        }
    }
    out
}

fn strip_paragraphs_containing(content: &str, needle: &str) -> String {
    content
        .split("\n\n")
        .filter(|paragraph| !paragraph.contains(needle))
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn normalize_skill_path(path: &str) -> &str {
    let without_fragment = match path.split_once('#') {
        Some((before, _)) if !before.is_empty() => before,
        _ => path,
    };
    without_fragment.trim_start_matches("./")
}

fn parse_format(arguments: &Value) -> OutputFormat {
    arguments
        .get("format")
        .and_then(|v| v.as_str())
        .map(OutputFormat::from_str_lossy)
        .unwrap_or_default()
}

#[derive(Debug, Deserialize)]
struct GetOrbitSkillArgs {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    path: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GetGraphSchemaArgs {
    #[serde(default)]
    expand_nodes: Option<Vec<String>>,
    #[serde(default)]
    entity_types: Option<Vec<String>>,
}

impl GetGraphSchemaArgs {
    fn resolve_expand_nodes(self) -> Vec<String> {
        let mut nodes = self.expand_nodes.unwrap_or_default();
        if let Some(entity_types) = self.entity_types {
            for node in entity_types {
                if !nodes.contains(&node) {
                    nodes.push(node);
                }
            }
        }
        nodes
    }
}
