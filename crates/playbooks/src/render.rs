use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::dsl::{
    BaseType, CastTarget, TemplatePart, VarRef, parse_gql_template, parse_param_expr,
    parse_prompt_template, parse_when_expr,
};
use crate::schema::{OutputConfig, Playbook, PlaybookError, QueryStep};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RenderedQuery {
    Named {
        name: String,
        parameters: Map<String, Value>,
    },
    Gql {
        query: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenderedStep {
    pub id: String,
    pub description: Option<String>,
    pub query: RenderedQuery,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenderedPlaybook {
    pub name: String,
    pub version: String,
    pub description: String,
    pub inputs: Map<String, Value>,
    pub steps: Vec<RenderedStep>,
    pub skipped_steps: Vec<String>,
    pub prompt: Option<String>,
    pub output: OutputConfig,
}

pub fn parse_cli_inputs(
    playbook: &Playbook,
    raw_pairs: &[String],
    base_json: Option<Map<String, Value>>,
) -> Result<Map<String, Value>, PlaybookError> {
    let mut resolved = base_json.unwrap_or_default();
    for entry in raw_pairs {
        let (key, raw_val) = entry
            .split_once('=')
            .ok_or_else(|| PlaybookError::Input(format!("expected `key=value`, got `{entry}`")))?;
        let key = key.trim();
        let spec = playbook.inputs.get(key).ok_or_else(|| {
            let known: Vec<&str> = playbook.inputs.keys().map(String::as_str).collect();
            PlaybookError::Input(format!(
                "unknown input `{key}` for playbook `{}`; expected one of: {}",
                playbook.name,
                if known.is_empty() {
                    "(none)".to_string()
                } else {
                    known.join(", ")
                }
            ))
        })?;
        let parsed_type = spec.parsed_type().map_err(PlaybookError::Input)?;
        let coerced = coerce_cli_value(key, raw_val, &parsed_type.base)?;
        resolved.insert(key.to_string(), coerced);
    }
    Ok(resolved)
}

fn coerce_cli_value(key: &str, raw: &str, ty: &BaseType) -> Result<Value, PlaybookError> {
    match ty {
        BaseType::String { .. } | BaseType::Enum(_) => Ok(Value::String(raw.to_string())),
        BaseType::Int { .. } => raw.trim().parse::<i64>().map(Value::from).map_err(|_| {
            PlaybookError::Input(format!("input `{key}` expects an integer, got `{raw}`"))
        }),
        BaseType::Bool => match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(Value::Bool(true)),
            "false" | "0" | "no" => Ok(Value::Bool(false)),
            _ => Err(PlaybookError::Input(format!(
                "input `{key}` expects a boolean, got `{raw}`"
            ))),
        },
        BaseType::List(inner) => {
            let trimmed = raw.trim();
            if trimmed.starts_with('[') {
                let parsed: Value = serde_json::from_str(trimmed).map_err(|e| {
                    PlaybookError::Input(format!("input `{key}` invalid JSON list: {e}"))
                })?;
                if !parsed.is_array() {
                    return Err(PlaybookError::Input(format!(
                        "input `{key}` expects a list"
                    )));
                }
                Ok(parsed)
            } else {
                let mut items = Vec::new();
                for part in trimmed.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                    items.push(coerce_cli_value(key, part, inner)?);
                }
                Ok(Value::Array(items))
            }
        }
    }
}

pub fn render_playbook(
    playbook: &Playbook,
    supplied: &Map<String, Value>,
) -> Result<RenderedPlaybook, PlaybookError> {
    render_playbook_inner(playbook, supplied, true)
}

pub fn render_playbook_all_steps(
    playbook: &Playbook,
    supplied: &Map<String, Value>,
) -> Result<RenderedPlaybook, PlaybookError> {
    render_playbook_inner(playbook, supplied, false)
}

fn render_playbook_inner(
    playbook: &Playbook,
    supplied: &Map<String, Value>,
    apply_when: bool,
) -> Result<RenderedPlaybook, PlaybookError> {
    for key in supplied.keys() {
        if !playbook.inputs.contains_key(key) {
            return Err(PlaybookError::Input(format!(
                "unknown input `{key}` for playbook `{}`",
                playbook.name
            )));
        }
    }

    let mut inputs = Map::new();
    for (name, spec) in &playbook.inputs {
        let parsed_type = spec.parsed_type().map_err(PlaybookError::Input)?;
        let value = supplied
            .get(name)
            .filter(|v| !v.is_null())
            .cloned()
            .or_else(|| parsed_type.default.clone());
        match value {
            Some(v) if !v.is_null() => {
                parsed_type
                    .base
                    .validate(name, &v)
                    .map_err(PlaybookError::Input)?;
                inputs.insert(name.clone(), v);
            }
            _ if !parsed_type.optional => {
                return Err(PlaybookError::Input(format!(
                    "missing required input `{name}` for playbook `{}`",
                    playbook.name
                )));
            }
            _ => {}
        }
    }

    let mut steps = Vec::new();
    let mut skipped_steps = Vec::new();
    for step in &playbook.queries {
        if let Some(when_src) = &step.when {
            let expr = parse_when_expr(when_src).map_err(|e| PlaybookError::Invalid {
                name: playbook.name.clone(),
                message: format!("step `{}`: {e}", step.id),
            })?;
            if apply_when && !expr.eval(&inputs) {
                skipped_steps.push(step.id.clone());
                continue;
            }
        }
        steps.push(render_step(playbook, step, &inputs)?);
    }

    let prompt = match &playbook.prompt {
        Some(template) => Some(render_prompt(&playbook.name, template, &inputs)?),
        None => None,
    };

    Ok(RenderedPlaybook {
        name: playbook.name.clone(),
        version: playbook.version.clone(),
        description: playbook.description.clone(),
        inputs,
        steps,
        skipped_steps,
        prompt,
        output: playbook.output.clone(),
    })
}

fn render_step(
    playbook: &Playbook,
    step: &QueryStep,
    inputs: &Map<String, Value>,
) -> Result<RenderedStep, PlaybookError> {
    let query = if let Some(named) = &step.named {
        let mut rendered_params = Map::new();
        for (k, v) in &step.parameters {
            let resolved = resolve_param_value(&playbook.name, &step.id, v, inputs)?;
            rendered_params.insert(k.clone(), resolved);
        }
        RenderedQuery::Named {
            name: named.clone(),
            parameters: rendered_params,
        }
    } else if let Some(gql_template) = &step.gql {
        let rendered = render_gql(&playbook.name, &step.id, gql_template, inputs)?;
        RenderedQuery::Gql { query: rendered }
    } else {
        return Err(PlaybookError::Invalid {
            name: playbook.name.clone(),
            message: format!("step `{}` has neither `named` nor `gql`", step.id),
        });
    };

    Ok(RenderedStep {
        id: step.id.clone(),
        description: step.description.clone(),
        query,
    })
}

fn resolve_param_value(
    playbook_name: &str,
    step_id: &str,
    template: &Value,
    inputs: &Map<String, Value>,
) -> Result<Value, PlaybookError> {
    match template {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.starts_with("$$")
                && let Some(idx) = s.find("$$")
            {
                let mut unescaped = String::with_capacity(s.len() - 1);
                unescaped.push_str(&s[..idx]);
                unescaped.push('$');
                unescaped.push_str(&s[idx + 2..]);
                return Ok(Value::String(unescaped));
            }
            if let Some(var) = parse_param_expr(s).map_err(|e| PlaybookError::Invalid {
                name: playbook_name.to_string(),
                message: format!("step `{step_id}`: {e}"),
            })? {
                return eval_param_var(playbook_name, step_id, &var, inputs);
            }
            Ok(Value::String(s.clone()))
        }
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                out.insert(
                    k.clone(),
                    resolve_param_value(playbook_name, step_id, v, inputs)?,
                );
            }
            Ok(Value::Object(out))
        }
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(resolve_param_value(playbook_name, step_id, item, inputs)?);
            }
            Ok(Value::Array(out))
        }
        literal => Ok(literal.clone()),
    }
}

fn eval_param_var(
    playbook_name: &str,
    step_id: &str,
    var: &VarRef,
    inputs: &Map<String, Value>,
) -> Result<Value, PlaybookError> {
    let value = inputs.get(&var.name).cloned().ok_or_else(|| {
        PlaybookError::Input(format!(
            "step `{step_id}` references unset input `{}` (add `when: {}` if optional)",
            var.name, var.name
        ))
    })?;
    match var.cast {
        None => Ok(value),
        Some(CastTarget::String) => Ok(Value::String(match value {
            Value::String(s) => s,
            other => other.to_string(),
        })),
        Some(CastTarget::Int) => match value {
            Value::Number(n) if n.is_i64() => Ok(Value::Number(n)),
            Value::String(s) => s.parse::<i64>().map(Value::from).map_err(|_| {
                PlaybookError::Input(format!(
                    "step `{step_id}` cannot cast input `{}` (`{s}`) to int",
                    var.name
                ))
            }),
            other => Err(PlaybookError::Input(format!(
                "step `{step_id}` cannot cast input `{}` ({other}) to int",
                var.name
            ))),
        },
        Some(CastTarget::Array) => match value {
            Value::Array(a) => Ok(Value::Array(a)),
            other => Ok(Value::Array(vec![other])),
        },
        Some(CastTarget::Ident) => Err(PlaybookError::Invalid {
            name: playbook_name.to_string(),
            message: format!(
                "step `{step_id}`: `| ident` cast is only valid inside inline `gql` templates"
            ),
        }),
    }
}

fn render_gql(
    playbook_name: &str,
    step_id: &str,
    template: &str,
    inputs: &Map<String, Value>,
) -> Result<String, PlaybookError> {
    let parts = parse_gql_template(template).map_err(|e| PlaybookError::Invalid {
        name: playbook_name.to_string(),
        message: format!("step `{step_id}`: {e}"),
    })?;
    let mut out = String::with_capacity(template.len());
    for part in parts {
        match part {
            TemplatePart::Literal(s) => out.push_str(&s),
            TemplatePart::Var(var) => {
                let value = inputs.get(&var.name).ok_or_else(|| {
                    PlaybookError::Input(format!(
                        "step `{step_id}` gql references unset input `{}`",
                        var.name
                    ))
                })?;
                let encoded = match var.cast {
                    None => encode_literal(value),
                    Some(CastTarget::String) => {
                        let s = match value {
                            Value::String(s) => s.clone(),
                            other => other.to_string(),
                        };
                        encode_literal(&Value::String(s))
                    }
                    Some(CastTarget::Int) => encode_integer(value),
                    Some(CastTarget::Ident) => encode_identifier(value),
                    Some(CastTarget::Array) => match value {
                        Value::Array(_) => encode_literal(value),
                        other => encode_literal(&Value::Array(vec![other.clone()])),
                    },
                }
                .map_err(|e| PlaybookError::Invalid {
                    name: playbook_name.to_string(),
                    message: format!("step `{step_id}` gql input `{}`: {e}", var.name),
                })?;
                out.push_str(&encoded);
            }
        }
    }
    Ok(out)
}

fn render_prompt(
    playbook_name: &str,
    template: &str,
    inputs: &Map<String, Value>,
) -> Result<String, PlaybookError> {
    let parts = parse_prompt_template(template).map_err(|e| PlaybookError::Invalid {
        name: playbook_name.to_string(),
        message: format!("prompt: {e}"),
    })?;
    let mut out = String::with_capacity(template.len());
    for part in parts {
        match part {
            TemplatePart::Literal(s) => out.push_str(&s),
            TemplatePart::Var(var) => {
                if let Some(value) = inputs.get(&var.name) {
                    match value {
                        Value::String(s) => out.push_str(s),
                        Value::Null => {}
                        other => out.push_str(&other.to_string()),
                    }
                }
            }
        }
    }
    Ok(out)
}

fn encode_identifier(value: &Value) -> Result<String, String> {
    let name = value
        .as_str()
        .ok_or_else(|| "identifier must be a string".to_string())?;
    let mut chars = name.chars();
    if name.len() > 64
        || !chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(
            "identifier must be at most 64 bytes and match [A-Za-z_][A-Za-z0-9_]*".to_string(),
        );
    }
    Ok(format!("`{name}`"))
}

fn encode_integer(value: &Value) -> Result<String, String> {
    let integer = match value {
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => value.as_i64(),
    }
    .ok_or_else(|| "integer must be a 64-bit integer".to_string())?;
    Ok(integer.to_string())
}

fn encode_literal(value: &Value) -> Result<String, String> {
    match value {
        Value::String(_) | Value::Bool(_) => Ok(value.to_string()),
        Value::Number(number) if number.is_i64() || number.is_u64() => Ok(value.to_string()),
        Value::Array(items) => {
            let values = items
                .iter()
                .map(encode_literal)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(format!("[{}]", values.join(",")))
        }
        _ => Err("expected a string, Int64, boolean, or array literal".to_string()),
    }
}
