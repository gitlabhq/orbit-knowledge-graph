use pest::Parser;
use pest::iterators::Pair;
use pest_derive::Parser;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Parser)]
#[grammar = "dsl.pest"]
struct Dsl;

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
    pub fn validate(&self, name: &str, value: &Value) -> Result<(), String> {
        match (self, value) {
            (Self::String { min, max }, Value::String(s)) => {
                let n = s.chars().count();
                if min.is_some_and(|m| n < m) || max.is_some_and(|m| n > m) {
                    return Err(format!("input `{name}` length {n} out of range"));
                }
                Ok(())
            }
            (Self::Int { min, max }, Value::Number(num)) => {
                let i = num
                    .as_i64()
                    .ok_or_else(|| format!("input `{name}` must be int64"))?;
                if min.is_some_and(|m| i < m) || max.is_some_and(|m| i > m) {
                    return Err(format!("input `{name}` value {i} out of range"));
                }
                Ok(())
            }
            (Self::Bool, Value::Bool(_)) => Ok(()),
            (Self::Enum(vs), Value::String(s)) if vs.contains(s) => Ok(()),
            (Self::Enum(vs), Value::String(s)) => Err(format!(
                "input `{name}` `{s}` not in enum({})",
                vs.join(", ")
            )),
            (Self::List(inner), Value::Array(items)) => items
                .iter()
                .enumerate()
                .try_for_each(|(i, v)| inner.validate(&format!("{name}[{i}]"), v)),
            _ => Err(format!("input `{name}` incompatible value {value}")),
        }
    }

    pub fn from_value(v: &Value) -> Result<Self, String> {
        match v {
            Value::String(_) => Ok(Self::String {
                min: None,
                max: None,
            }),
            Value::Number(n) if n.is_i64() => Ok(Self::Int {
                min: None,
                max: None,
            }),
            Value::Bool(_) => Ok(Self::Bool),
            Value::Array(xs) => Ok(Self::List(Box::new(
                xs.first()
                    .map(Self::from_value)
                    .transpose()?
                    .unwrap_or(Self::String {
                        min: None,
                        max: None,
                    }),
            ))),
            _ => Err(format!("unsupported input literal {v}")),
        }
    }
}

pub fn parse_type_expr(src: &str) -> Result<ParsedType, String> {
    let root = Dsl::parse(Rule::type_expr, src.trim())
        .map_err(|e| format!("invalid type `{src}`: {e}"))?
        .next()
        .unwrap();
    let (mut base, mut optional, mut default) = (None, false, None);
    for inner in root.into_inner() {
        match inner.as_rule() {
            Rule::base_type => base = Some(parse_base_type(inner)?),
            Rule::optional_mark => optional = true,
            Rule::default_clause => {
                let lit = inner.into_inner().next().unwrap().as_str();
                default = Some(
                    serde_json::from_str(lit).map_err(|e| format!("bad default `{lit}`: {e}"))?,
                );
                optional = true;
            }
            _ => {}
        }
    }
    Ok(ParsedType {
        base: base.unwrap(),
        optional,
        default,
    })
}

fn parse_base_type(pair: Pair<'_, Rule>) -> Result<BaseType, String> {
    let inner = pair.into_inner().next().unwrap();
    match inner.as_rule() {
        Rule::string_type => {
            let (lo, hi) = parse_range(inner)?;
            let to_u = |b: Option<i64>| {
                b.map(|v| usize::try_from(v).map_err(|_| String::from("negative bound")))
                    .transpose()
            };
            let (min, max) = (to_u(lo)?, to_u(hi)?);
            if matches!((min, max), (Some(a), Some(b)) if a > b) {
                return Err("invalid string range".into());
            }
            Ok(BaseType::String { min, max })
        }
        Rule::int_type => {
            let (min, max) = parse_range(inner)?;
            if matches!((min, max), (Some(a), Some(b)) if a > b) {
                return Err("invalid int range".into());
            }
            Ok(BaseType::Int { min, max })
        }
        Rule::bool_type => Ok(BaseType::Bool),
        Rule::enum_type => inner
            .into_inner()
            .map(|i| {
                let s = i.as_str();
                if s.starts_with('"') {
                    serde_json::from_str(s).map_err(|e| e.to_string())
                } else {
                    Ok(s.into())
                }
            })
            .collect::<Result<Vec<_>, _>>()
            .map(BaseType::Enum),
        Rule::list_type => Ok(BaseType::List(Box::new(parse_base_type(
            inner.into_inner().next().unwrap(),
        )?))),
        other => unreachable!("{other:?}"),
    }
}

fn parse_range(pair: Pair<'_, Rule>) -> Result<(Option<i64>, Option<i64>), String> {
    let Some(range) = pair.into_inner().next() else {
        return Ok((None, None));
    };
    let (l, r) = range
        .as_str()
        .trim_matches(|c| c == '(' || c == ')')
        .split_once("..")
        .unwrap();
    let b = |s: &str| {
        (!s.trim().is_empty())
            .then(|| s.trim().parse::<i64>().map_err(|e| e.to_string()))
            .transpose()
    };
    Ok((b(l)?, b(r)?))
}

pub fn eval_when(
    src: &str,
    inputs: &Map<String, Value>,
    is_declared: impl Fn(&str) -> bool,
) -> Result<bool, String> {
    let root = Dsl::parse(Rule::when_expr, src.trim())
        .map_err(|e| format!("invalid `when` `{src}`: {e}"))?
        .next()
        .unwrap();
    eval_when_pair(root.into_inner().next().unwrap(), inputs, &is_declared)
}

fn eval_when_pair(
    pair: Pair<'_, Rule>,
    inputs: &Map<String, Value>,
    is_declared: &dyn Fn(&str) -> bool,
) -> Result<bool, String> {
    match pair.as_rule() {
        Rule::or_expr => {
            let mut acc = false;
            for p in pair.into_inner() {
                acc |= eval_when_pair(p, inputs, is_declared)?;
            }
            Ok(acc)
        }
        Rule::and_expr => {
            let mut acc = true;
            for p in pair.into_inner() {
                acc &= eval_when_pair(p, inputs, is_declared)?;
            }
            Ok(acc)
        }
        Rule::unary_expr => {
            let mut it = pair.into_inner();
            let first = it.next().unwrap();
            if first.as_rule() == Rule::not_op {
                Ok(!eval_when_pair(it.next().unwrap(), inputs, is_declared)?)
            } else {
                eval_when_pair(first, inputs, is_declared)
            }
        }
        Rule::atom_expr => eval_when_pair(pair.into_inner().next().unwrap(), inputs, is_declared),
        Rule::ident => {
            let name = pair.as_str();
            if !is_declared(name) {
                return Err(format!("`when` references undeclared input `{name}`"));
            }
            Ok(match inputs.get(name) {
                Some(Value::Bool(b)) => *b,
                Some(Value::Number(_) | Value::Object(_)) => true,
                Some(Value::String(s)) => !s.is_empty(),
                Some(Value::Array(a)) => !a.is_empty(),
                Some(Value::Null) | None => false,
            })
        }
        other => unreachable!("{other:?}"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastTarget {
    String,
    Int,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VarRef {
    pub name: String,
    pub cast: Option<CastTarget>,
}

fn parse_cast(s: &str) -> CastTarget {
    if s == "string" {
        CastTarget::String
    } else {
        CastTarget::Int
    }
}

pub fn parse_param_expr(src: &str) -> Result<Option<VarRef>, String> {
    let t = src.trim();
    if !t.starts_with('$') || t.starts_with("$$") {
        return Ok(None);
    }
    let root = Dsl::parse(Rule::param_expr, t)
        .map_err(|e| format!("invalid parameter `{src}`: {e}"))?
        .next()
        .unwrap();
    let (mut name, mut cast) = (String::new(), None);
    for p in root.into_inner() {
        match p.as_rule() {
            Rule::bare_var => name = p.as_str()[1..].into(),
            Rule::braced_var => {
                for sub in p.into_inner() {
                    if sub.as_rule() == Rule::ident {
                        name = sub.as_str().into();
                    } else if sub.as_rule() == Rule::pipe_cast {
                        cast = Some(parse_cast(sub.into_inner().next().unwrap().as_str()));
                    }
                }
            }
            Rule::pipe_cast => cast = Some(parse_cast(p.into_inner().next().unwrap().as_str())),
            _ => {}
        }
    }
    Ok(Some(VarRef { name, cast }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplatePart {
    Literal(String),
    Var(VarRef),
}

pub fn parse_template(src: &str, is_gql: bool) -> Result<Vec<TemplatePart>, String> {
    let rule = if is_gql {
        Rule::gql_template
    } else {
        Rule::prompt_template
    };
    let root = Dsl::parse(rule, src)
        .map_err(|e| format!("invalid template: {e}"))?
        .next()
        .unwrap();
    let mut out = Vec::new();
    for item in root.into_inner() {
        match item.as_rule() {
            Rule::escaped_dollar => out.push(TemplatePart::Literal("$".into())),
            Rule::tpl_bare | Rule::prompt_braced => out.push(TemplatePart::Var(VarRef {
                name: item.into_inner().next().unwrap().as_str().into(),
                cast: None,
            })),
            Rule::gql_braced => {
                let (mut name, mut cast) = (String::new(), None);
                for sub in item.into_inner() {
                    if sub.as_rule() == Rule::ident {
                        name = sub.as_str().into();
                    } else if sub.as_rule() == Rule::cast_target {
                        cast = Some(parse_cast(sub.as_str()));
                    }
                }
                out.push(TemplatePart::Var(VarRef { name, cast }));
            }
            Rule::EOI => {}
            _ => out.push(TemplatePart::Literal(item.as_str().into())),
        }
    }
    Ok(out)
}
