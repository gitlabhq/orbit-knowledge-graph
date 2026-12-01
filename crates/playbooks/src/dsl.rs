use pest::Parser;
use pest::iterators::Pair;
use pest_derive::Parser;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Parser)]
#[grammar = "dsl.pest"]
struct PlaybookDslParser;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedType {
    pub base: BaseType,
    pub optional: bool,
    pub default: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BaseType {
    String {
        min: Option<usize>,
        max: Option<usize>,
    },
    Int {
        min: Option<i64>,
        max: Option<i64>,
    },
    Bool,
    Enum(Vec<String>),
    List(Box<BaseType>),
}

impl BaseType {
    pub fn label(&self) -> String {
        match self {
            Self::String { min, max } => {
                format_ranged("string", min.map(|n| n as i64), max.map(|n| n as i64))
            }
            Self::Int { min, max } => format_ranged("int", *min, *max),
            Self::Bool => "bool".to_string(),
            Self::Enum(vals) => format!("enum({})", vals.join(", ")),
            Self::List(inner) => format!("list<{}>", inner.label()),
        }
    }

    pub fn validate(&self, input_name: &str, value: &Value) -> Result<(), String> {
        match (self, value) {
            (Self::String { min, max }, Value::String(s)) => {
                let len = s.chars().count();
                if let Some(m) = min
                    && len < *m
                {
                    return Err(format!(
                        "input `{input_name}` length {len} is below minimum {m}"
                    ));
                }
                if let Some(m) = max
                    && len > *m
                {
                    return Err(format!(
                        "input `{input_name}` length {len} exceeds maximum {m}"
                    ));
                }
                Ok(())
            }
            (Self::Int { min, max }, Value::Number(n)) => {
                let Some(i) = n.as_i64() else {
                    return Err(format!("input `{input_name}` must be a 64-bit integer"));
                };
                if let Some(m) = min
                    && i < *m
                {
                    return Err(format!(
                        "input `{input_name}` value {i} is below minimum {m}"
                    ));
                }
                if let Some(m) = max
                    && i > *m
                {
                    return Err(format!(
                        "input `{input_name}` value {i} exceeds maximum {m}"
                    ));
                }
                Ok(())
            }
            (Self::Bool, Value::Bool(_)) => Ok(()),
            (Self::Enum(allowed), Value::String(s)) => {
                if allowed.contains(s) {
                    Ok(())
                } else {
                    Err(format!(
                        "input `{input_name}` value `{s}` not in enum({})",
                        allowed.join(", ")
                    ))
                }
            }
            (Self::List(inner), Value::Array(items)) => {
                for (idx, item) in items.iter().enumerate() {
                    inner.validate(&format!("{input_name}[{idx}]"), item)?;
                }
                Ok(())
            }
            _ => Err(format!(
                "input `{input_name}` expects {}, got {value}",
                self.label()
            )),
        }
    }
}

fn format_ranged(name: &str, min: Option<i64>, max: Option<i64>) -> String {
    match (min, max) {
        (None, None) => name.to_string(),
        (Some(lo), None) => format!("{name}({lo}..)"),
        (None, Some(hi)) => format!("{name}(..{hi})"),
        (Some(lo), Some(hi)) => format!("{name}({lo}..{hi})"),
    }
}

pub fn parse_type_expr(src: &str) -> Result<ParsedType, String> {
    let mut pairs = PlaybookDslParser::parse(Rule::type_expr, src.trim())
        .map_err(|e| format!("invalid type `{src}`: {e}"))?;
    let root = pairs
        .next()
        .ok_or_else(|| "empty type expression".to_string())?;
    let mut base = None;
    let mut optional = false;
    let mut default = None;

    for inner in root.into_inner() {
        match inner.as_rule() {
            Rule::base_type => base = Some(parse_base_type(inner)?),
            Rule::optional_mark => optional = true,
            Rule::default_clause => {
                let lit = inner
                    .into_inner()
                    .next()
                    .ok_or_else(|| "missing default literal".to_string())?;
                default = Some(parse_literal(lit)?);
                optional = true;
            }
            Rule::EOI => {}
            _ => {}
        }
    }

    let base = base.ok_or_else(|| "missing base type".to_string())?;
    Ok(ParsedType {
        base,
        optional,
        default,
    })
}

fn parse_base_type(pair: Pair<'_, Rule>) -> Result<BaseType, String> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| "empty base type".to_string())?;
    match inner.as_rule() {
        Rule::string_type => {
            let (min, max) = parse_optional_range(inner)?;
            let min = match min {
                Some(m) if m < 0 => return Err("string minimum length cannot be negative".into()),
                Some(m) => Some(m as usize),
                None => None,
            };
            let max = match max {
                Some(m) if m < 0 => return Err("string maximum length cannot be negative".into()),
                Some(m) => Some(m as usize),
                None => None,
            };
            if let (Some(lo), Some(hi)) = (min, max)
                && lo > hi
            {
                return Err(format!("invalid string length range {lo}..{hi}"));
            }
            Ok(BaseType::String { min, max })
        }
        Rule::int_type => {
            let (min, max) = parse_optional_range(inner)?;
            if let (Some(lo), Some(hi)) = (min, max)
                && lo > hi
            {
                return Err(format!("invalid int range {lo}..{hi}"));
            }
            Ok(BaseType::Int { min, max })
        }
        Rule::bool_type => Ok(BaseType::Bool),
        Rule::enum_type => {
            let list = inner
                .into_inner()
                .next()
                .ok_or_else(|| "empty enum".to_string())?;
            let mut values = Vec::new();
            for item in list.into_inner() {
                let token = item.into_inner().next().unwrap();
                let s = match token.as_rule() {
                    Rule::dq_string | Rule::sq_string => unquote(token.as_str())?,
                    _ => token.as_str().to_string(),
                };
                values.push(s);
            }
            Ok(BaseType::Enum(values))
        }
        Rule::list_type => {
            let elem = inner
                .into_inner()
                .next()
                .ok_or_else(|| "empty list element type".to_string())?;
            Ok(BaseType::List(Box::new(parse_base_type(elem)?)))
        }
        other => Err(format!("unexpected type rule {other:?}")),
    }
}

fn parse_optional_range(pair: Pair<'_, Rule>) -> Result<(Option<i64>, Option<i64>), String> {
    let Some(range) = pair.into_inner().next() else {
        return Ok((None, None));
    };
    let text = range.as_str().trim();
    let body = text
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(|| format!("malformed range `{text}`"))?;
    let (left, right) = body
        .split_once("..")
        .ok_or_else(|| format!("malformed range `{text}`"))?;
    let min = if left.trim().is_empty() {
        None
    } else {
        Some(
            left.trim()
                .parse::<i64>()
                .map_err(|_| format!("invalid range lower bound `{left}`"))?,
        )
    };
    let max = if right.trim().is_empty() {
        None
    } else {
        Some(
            right
                .trim()
                .parse::<i64>()
                .map_err(|_| format!("invalid range upper bound `{right}`"))?,
        )
    };
    Ok((min, max))
}

fn parse_literal(pair: Pair<'_, Rule>) -> Result<Value, String> {
    let inner = pair.into_inner().next().unwrap();
    match inner.as_rule() {
        Rule::bool_lit => Ok(Value::Bool(inner.as_str() == "true")),
        Rule::int_lit => inner
            .as_str()
            .parse::<i64>()
            .map(Value::from)
            .map_err(|_| format!("invalid integer literal `{}`", inner.as_str())),
        Rule::dq_string | Rule::sq_string => Ok(Value::String(unquote(inner.as_str())?)),
        Rule::list_lit => {
            let mut out = Vec::new();
            for item in inner.into_inner() {
                out.push(parse_literal(item)?);
            }
            Ok(Value::Array(out))
        }
        other => Err(format!("unexpected literal rule {other:?}")),
    }
}

fn unquote(raw: &str) -> Result<String, String> {
    let quote = raw
        .chars()
        .next()
        .ok_or_else(|| "empty quoted string".to_string())?;
    let inner = &raw[1..raw.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('\\') => out.push('\\'),
                Some(c) if c == quote => out.push(c),
                Some(other) => out.push(other),
                None => return Err("unterminated escape sequence".into()),
            }
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WhenExpr {
    Input(String),
    Not(Box<WhenExpr>),
    And(Vec<WhenExpr>),
    Or(Vec<WhenExpr>),
}

impl WhenExpr {
    pub fn referenced_inputs(&self, out: &mut Vec<String>) {
        match self {
            Self::Input(name) => out.push(name.clone()),
            Self::Not(inner) => inner.referenced_inputs(out),
            Self::And(items) | Self::Or(items) => {
                for item in items {
                    item.referenced_inputs(out);
                }
            }
        }
    }

    pub fn eval(&self, inputs: &Map<String, Value>) -> bool {
        match self {
            Self::Input(name) => is_truthy(inputs.get(name)),
            Self::Not(inner) => !inner.eval(inputs),
            Self::And(items) => items.iter().all(|item| item.eval(inputs)),
            Self::Or(items) => items.iter().any(|item| item.eval(inputs)),
        }
    }
}

fn is_truthy(value: Option<&Value>) -> bool {
    match value {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(_)) | Some(Value::Object(_)) => true,
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Null) | None => false,
    }
}

pub fn parse_when_expr(src: &str) -> Result<WhenExpr, String> {
    let mut pairs = PlaybookDslParser::parse(Rule::when_expr, src.trim())
        .map_err(|e| format!("invalid `when` expression `{src}`: {e}"))?;
    let root = pairs.next().unwrap();
    let or_pair = root.into_inner().next().unwrap();
    Ok(build_or(or_pair))
}

fn build_or(pair: Pair<'_, Rule>) -> WhenExpr {
    let mut items: Vec<WhenExpr> = pair.into_inner().map(build_and).collect();
    if items.len() == 1 {
        items.remove(0)
    } else {
        WhenExpr::Or(items)
    }
}

fn build_and(pair: Pair<'_, Rule>) -> WhenExpr {
    let mut items: Vec<WhenExpr> = pair.into_inner().map(build_unary).collect();
    if items.len() == 1 {
        items.remove(0)
    } else {
        WhenExpr::And(items)
    }
}

fn build_unary(pair: Pair<'_, Rule>) -> WhenExpr {
    let mut negated = false;
    let mut atom = None;
    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::not_op => negated = true,
            Rule::atom_expr => atom = Some(build_atom(inner)),
            _ => {}
        }
    }
    let expr = atom.unwrap();
    if negated {
        WhenExpr::Not(Box::new(expr))
    } else {
        expr
    }
}

fn build_atom(pair: Pair<'_, Rule>) -> WhenExpr {
    let inner = pair.into_inner().next().unwrap();
    match inner.as_rule() {
        Rule::ident => WhenExpr::Input(inner.as_str().to_string()),
        Rule::or_expr => build_or(inner),
        other => unreachable!("unexpected atom rule {other:?}"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastTarget {
    String,
    Int,
    Array,
    Ident,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VarRef {
    pub name: String,
    pub cast: Option<CastTarget>,
}

pub fn parse_param_expr(src: &str) -> Result<Option<VarRef>, String> {
    let trimmed = src.trim();
    if !trimmed.starts_with('$') || trimmed.starts_with("$$") {
        return Ok(None);
    }
    let mut pairs = PlaybookDslParser::parse(Rule::param_expr, trimmed)
        .map_err(|e| format!("invalid parameter expression `{src}`: {e}"))?;
    let root = pairs.next().unwrap();
    let mut name = String::new();
    let mut cast = None;
    for inner in root.into_inner() {
        match inner.as_rule() {
            Rule::bare_var => {
                name = inner.as_str().trim_start_matches('$').to_string();
            }
            Rule::braced_var => {
                for part in inner.into_inner() {
                    match part.as_rule() {
                        Rule::ident => name = part.as_str().to_string(),
                        Rule::pipe_cast => cast = Some(parse_cast(part)),
                        _ => {}
                    }
                }
            }
            Rule::pipe_cast => cast = Some(parse_cast(inner)),
            _ => {}
        }
    }
    Ok(Some(VarRef { name, cast }))
}

fn parse_cast(pair: Pair<'_, Rule>) -> CastTarget {
    let target = pair.into_inner().next().unwrap().as_str();
    match target {
        "string" => CastTarget::String,
        "int" => CastTarget::Int,
        "array" => CastTarget::Array,
        "ident" => CastTarget::Ident,
        other => unreachable!("unexpected cast target {other}"),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplatePart {
    Literal(String),
    Var(VarRef),
}

pub fn parse_gql_template(src: &str) -> Result<Vec<TemplatePart>, String> {
    let mut pairs = PlaybookDslParser::parse(Rule::gql_template, src)
        .map_err(|e| format!("invalid GQL template: {e}"))?;
    let root = pairs.next().unwrap();
    let mut parts = Vec::new();
    for item in root.into_inner() {
        match item.as_rule() {
            Rule::dq_string
            | Rule::sq_string
            | Rule::gql_line_comment
            | Rule::gql_block_comment
            | Rule::gql_literal_dollar
            | Rule::gql_raw => parts.push(TemplatePart::Literal(item.as_str().to_string())),
            Rule::gql_escaped_dollar => parts.push(TemplatePart::Literal("$".to_string())),
            Rule::gql_bare => {
                let name = item.into_inner().next().unwrap().as_str().to_string();
                parts.push(TemplatePart::Var(VarRef { name, cast: None }));
            }
            Rule::gql_braced => {
                let mut name = String::new();
                let mut cast = None;
                for sub in item.into_inner() {
                    match sub.as_rule() {
                        Rule::ident => name = sub.as_str().to_string(),
                        Rule::cast_target => {
                            cast = Some(match sub.as_str() {
                                "string" => CastTarget::String,
                                "int" => CastTarget::Int,
                                "array" => CastTarget::Array,
                                "ident" => CastTarget::Ident,
                                other => unreachable!("unexpected cast target {other}"),
                            });
                        }
                        _ => {}
                    }
                }
                parts.push(TemplatePart::Var(VarRef { name, cast }));
            }
            Rule::EOI => {}
            _ => {}
        }
    }
    Ok(parts)
}

pub fn parse_prompt_template(src: &str) -> Result<Vec<TemplatePart>, String> {
    let mut pairs = PlaybookDslParser::parse(Rule::prompt_template, src)
        .map_err(|e| format!("invalid prompt template: {e}"))?;
    let root = pairs.next().unwrap();
    let mut parts = Vec::new();
    for item in root.into_inner() {
        match item.as_rule() {
            Rule::prompt_raw | Rule::prompt_literal_dollar => {
                parts.push(TemplatePart::Literal(item.as_str().to_string()))
            }
            Rule::prompt_escaped_dollar => parts.push(TemplatePart::Literal("$".to_string())),
            Rule::prompt_bare | Rule::prompt_braced => {
                let name = item.into_inner().next().unwrap().as_str().to_string();
                parts.push(TemplatePart::Var(VarRef { name, cast: None }));
            }
            Rule::EOI => {}
            _ => {}
        }
    }
    Ok(parts)
}
