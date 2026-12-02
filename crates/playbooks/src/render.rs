use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::dsl::{BaseType, CastTarget, TemplatePart, eval_when, parse_param_expr, parse_template};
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
) -> Result<Map<String, Value>, PlaybookError> {
    let mut resolved = Map::new();
    for entry in raw_pairs {
        let (key, raw_val) = entry.split_once('=').ok_or_else(|| {
            PlaybookError::Invalid(format!("expected `key=value`, got `{entry}`"))
        })?;
        let key = key.trim();
        let spec = playbook
            .inputs
            .get(key)
            .ok_or_else(|| PlaybookError::Invalid(format!("unknown input `{key}`")))?;
        let ty = spec.parsed_type().map_err(PlaybookError::Invalid)?;
        resolved.insert(key.into(), coerce_value(key, raw_val, &ty.base)?);
    }
    Ok(resolved)
}

fn coerce_value(key: &str, raw: &str, ty: &BaseType) -> Result<Value, PlaybookError> {
    match ty {
        BaseType::String { .. } | BaseType::Enum(_) => Ok(Value::String(raw.into())),
        BaseType::Int { .. } => {
            raw.trim().parse::<i64>().map(Value::from).map_err(|_| {
                PlaybookError::Invalid(format!("input `{key}` expects int, got `{raw}`"))
            })
        }
        BaseType::Bool => match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(Value::Bool(true)),
            "false" | "0" | "no" => Ok(Value::Bool(false)),
            _ => Err(PlaybookError::Invalid(format!(
                "input `{key}` expects bool, got `{raw}`"
            ))),
        },
        BaseType::List(inner) => {
            let t = raw.trim();
            if t.starts_with('[') {
                match serde_json::from_str::<Value>(t) {
                    Ok(v) if v.is_array() => Ok(v),
                    _ => Err(PlaybookError::Invalid(format!(
                        "input `{key}` expects a list"
                    ))),
                }
            } else {
                t.split(',')
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .map(|p| coerce_value(key, p, inner))
                    .collect::<Result<Vec<_>, _>>()
                    .map(Value::Array)
            }
        }
    }
}

pub fn render_playbook(
    playbook: &Playbook,
    supplied: &Map<String, Value>,
    apply_when: bool,
) -> Result<RenderedPlaybook, PlaybookError> {
    for key in supplied.keys() {
        if !playbook.inputs.contains_key(key) {
            return Err(PlaybookError::Invalid(format!("unknown input `{key}`")));
        }
    }

    let mut inputs = Map::new();
    for (name, spec) in &playbook.inputs {
        let parsed = spec.parsed_type().map_err(PlaybookError::Invalid)?;
        let val = supplied
            .get(name)
            .filter(|v| !v.is_null())
            .cloned()
            .or(parsed.default);
        match val {
            Some(v) if !v.is_null() => {
                parsed
                    .base
                    .validate(name, &v)
                    .map_err(PlaybookError::Invalid)?;
                inputs.insert(name.clone(), v);
            }
            _ if !parsed.optional => {
                return Err(PlaybookError::Invalid(format!(
                    "missing required input `{name}`"
                )));
            }
            _ => {}
        }
    }

    let (mut steps, mut skipped_steps) = (Vec::new(), Vec::new());
    for step in &playbook.queries {
        if let Some(w) = &step.when {
            let active = eval_when(w, &inputs, |k| playbook.inputs.contains_key(k))
                .map_err(PlaybookError::Invalid)?;
            if apply_when && !active {
                skipped_steps.push(step.id.clone());
                continue;
            }
        }
        steps.push(render_step(playbook, step, &inputs)?);
    }

    let prompt = playbook
        .prompt
        .as_deref()
        .map(|t| render_template(playbook, t, false, &inputs))
        .transpose()?;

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
    pb: &Playbook,
    step: &QueryStep,
    inputs: &Map<String, Value>,
) -> Result<RenderedStep, PlaybookError> {
    let query = match (&step.named, &step.gql) {
        (Some(named), None) => {
            let parameters = step
                .parameters
                .iter()
                .map(|(k, v)| Ok((k.clone(), resolve_param(&step.id, v, inputs)?)))
                .collect::<Result<Map<_, _>, PlaybookError>>()?;
            RenderedQuery::Named {
                name: named.clone(),
                parameters,
            }
        }
        (None, Some(gql)) => RenderedQuery::Gql {
            query: render_template(pb, gql, true, inputs)?,
        },
        _ => {
            return Err(PlaybookError::Invalid(format!(
                "step `{}` invalid",
                step.id
            )));
        }
    };
    Ok(RenderedStep {
        id: step.id.clone(),
        description: step.description.clone(),
        query,
    })
}

fn resolve_param(
    step: &str,
    tpl: &Value,
    inputs: &Map<String, Value>,
) -> Result<Value, PlaybookError> {
    match tpl {
        Value::String(s) => {
            if s.trim().starts_with("$$")
                && let Some(i) = s.find("$$")
            {
                return Ok(Value::String(format!("{}${}", &s[..i], &s[i + 2..])));
            }
            if let Some(var) = parse_param_expr(s).map_err(PlaybookError::Invalid)? {
                let val = inputs.get(&var.name).ok_or_else(|| {
                    PlaybookError::Invalid(format!("step `{step}` references unset `{}`", var.name))
                })?;
                return apply_cast(val, var.cast).map_err(PlaybookError::Invalid);
            }
            Ok(Value::String(s.clone()))
        }
        Value::Object(m) => m
            .iter()
            .map(|(k, v)| Ok((k.clone(), resolve_param(step, v, inputs)?)))
            .collect::<Result<Map<_, _>, _>>()
            .map(Value::Object),
        Value::Array(xs) => xs
            .iter()
            .map(|v| resolve_param(step, v, inputs))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        lit => Ok(lit.clone()),
    }
}

fn apply_cast(val: &Value, cast: Option<CastTarget>) -> Result<Value, String> {
    match cast {
        None => Ok(val.clone()),
        Some(CastTarget::String) => Ok(Value::String(match val {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        })),
        Some(CastTarget::Int) => match val {
            Value::Number(n) if n.is_i64() => Ok(Value::Number(n.clone())),
            Value::String(s) => s
                .trim()
                .parse::<i64>()
                .map(Value::from)
                .map_err(|e| e.to_string()),
            other => Err(format!("cannot cast `{other}` to int")),
        },
    }
}

fn render_template(
    pb: &Playbook,
    src: &str,
    is_gql: bool,
    inputs: &Map<String, Value>,
) -> Result<String, PlaybookError> {
    let mut out = String::with_capacity(src.len());
    for part in parse_template(src, is_gql).map_err(PlaybookError::Invalid)? {
        match part {
            TemplatePart::Literal(s) => out.push_str(&s),
            TemplatePart::Var(var) => {
                if !pb.inputs.contains_key(&var.name) {
                    return Err(PlaybookError::Invalid(format!(
                        "undeclared input `{}`",
                        var.name
                    )));
                }
                if is_gql {
                    let val = inputs.get(&var.name).ok_or_else(|| {
                        PlaybookError::Invalid(format!("gql references unset `{}`", var.name))
                    })?;
                    let casted = apply_cast(val, var.cast).map_err(PlaybookError::Invalid)?;
                    out.push_str(&encode_literal(&casted).map_err(PlaybookError::Invalid)?);
                } else if let Some(val) = inputs.get(&var.name) {
                    match val {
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

fn encode_literal(value: &Value) -> Result<String, String> {
    match value {
        Value::String(_) | Value::Bool(_) => Ok(value.to_string()),
        Value::Number(n) if n.is_i64() || n.is_u64() => Ok(value.to_string()),
        Value::Array(xs) => xs
            .iter()
            .map(encode_literal)
            .collect::<Result<Vec<_>, _>>()
            .map(|v| format!("[{}]", v.join(","))),
        _ => Err("unsupported GQL literal".into()),
    }
}
