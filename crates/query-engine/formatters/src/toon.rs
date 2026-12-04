use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write;
use std::sync::LazyLock;

use indexmap::IndexMap;
use orbit_utils::strings::quote_escaped;
use semver::Version;
use serde::Serialize;
use serde_json::{Map, Number, Value};
use shared::PipelineOutput;
use toon_format::utils::format_canonical_number;
use toon_format::{EncodeOptions, encode, is_literal_like, is_valid_unquoted_key};

use super::graph::{
    ColumnDescriptor, GraphEdge, GraphResponse, GroupColumnDescriptor, PaginationResponse,
    group_node_cell,
};
use super::text::column_order;
use super::{FormatName, GraphFormatter, ResultFormatter};

pub static TOON_OUTPUT_FORMAT_VERSION: LazyLock<Version> = LazyLock::new(|| {
    orbit_versions::VERSIONS
        .toon_output_format
        .parse()
        .expect("TOON_OUTPUT_FORMAT_VERSION must be valid semver")
});

type Properties = Map<String, Value>;
type NodesByType<'a> = BTreeMap<&'a str, IndexMap<i64, &'a Properties>>;

#[derive(Clone, Copy)]
pub struct ToonFormatter;

impl ResultFormatter for ToonFormatter {
    fn format_name(&self) -> FormatName {
        FormatName::Toon
    }

    fn format_version(&self) -> Option<&Version> {
        Some(&TOON_OUTPUT_FORMAT_VERSION)
    }

    fn format(&self, output: &PipelineOutput) -> Value {
        let response = GraphFormatter.build_response(output);
        let mut out = encode_response(&response);
        if let Some(center) = output.result_context.neighbors_center() {
            let at = out.find('\n').map_or(out.len(), |end| end + 1);
            out.insert_str(
                at,
                &relationships(&response, center, |entity| {
                    output.result_context.label(entity)
                }),
            );
        }
        Value::String(out)
    }
}

fn relationships<'a>(
    response: &'a GraphResponse,
    (entity, id): (&str, i64),
    label: impl Fn(&str) -> Option<&'a str>,
) -> String {
    let names: HashMap<(&str, i64), &Value> = response
        .nodes
        .iter()
        .filter_map(|node| {
            let label = label(&node.entity_type)?;
            let name = node.properties.get(label).filter(|name| !name.is_null())?;
            Some(((node.entity_type.as_str(), node.id), name))
        })
        .collect();
    let mut groups: IndexMap<String, Vec<(&str, i64)>> = IndexMap::new();
    for edge in &response.edges {
        let (arrow, other) = if (edge.from.as_str(), edge.from_id) == (entity, id) {
            ("->", (edge.to.as_str(), edge.to_id))
        } else if (edge.to.as_str(), edge.to_id) == (entity, id) {
            ("<-", (edge.from.as_str(), edge.from_id))
        } else {
            continue;
        };
        groups
            .entry(format!("{} {arrow} {}", edge.edge_type, other.0))
            .or_default()
            .push(other);
    }
    let mut out = String::new();
    if groups.is_empty() {
        return out;
    }
    out.push_str("relationships:\n");
    for (key, others) in &groups {
        out.push_str("  ");
        write_key(&mut out, key);
        let _ = write!(out, "[{}]: ", others.len());
        for (index, other) in others.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            match names.get(other) {
                Some(Value::String(name)) => write_text(&mut out, name),
                Some(name) => write_value(&mut out, name),
                None => {
                    let _ = write!(out, "{}", other.1);
                }
            }
        }
        out.push('\n');
    }
    out
}

#[derive(Serialize)]
struct Descriptors<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    columns: Option<&'a [ColumnDescriptor]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    group_columns: Option<&'a [GroupColumnDescriptor]>,
}

#[derive(Serialize)]
struct Pagination<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pagination: Option<&'a PaginationResponse>,
}

fn encode_response(response: &GraphResponse) -> String {
    let mut out = String::with_capacity(256 + response.nodes.len() * 128);
    out.push_str("query_type: ");
    write_text(&mut out, &response.query_type);
    out.push('\n');
    let nodes = nodes_by_type(response);
    if !nodes.is_empty() {
        out.push_str("nodes:\n");
        for (entity, entries) in &nodes {
            write_node_table(&mut out, entity, entries);
        }
    }
    if !response.edges.is_empty() {
        write_edge_table(&mut out, &response.edges);
    }
    append_encoded(
        &mut out,
        &Descriptors {
            columns: response.columns.as_deref().filter(|c| !c.is_empty()),
            group_columns: response.group_columns.as_deref().filter(|c| !c.is_empty()),
        },
    );
    if let Some(rows) = &response.rows {
        write_row_table(&mut out, rows);
    }
    append_encoded(
        &mut out,
        &Pagination {
            pagination: response.pagination.as_ref(),
        },
    );
    out
}

fn nodes_by_type(response: &GraphResponse) -> NodesByType<'_> {
    let mut nodes = NodesByType::new();
    for node in &response.nodes {
        nodes
            .entry(node.entity_type.as_str())
            .or_default()
            .insert(node.id, &node.properties);
    }
    for cell in response.rows.iter().flatten().flat_map(Map::values) {
        if let Some((entity, id, properties)) = group_node_cell(cell) {
            nodes
                .entry(entity)
                .or_default()
                .entry(id)
                .or_insert(properties);
        }
    }
    nodes
}

fn write_node_table(out: &mut String, entity: &str, entries: &IndexMap<i64, &Properties>) {
    let mut keys: Vec<&str> = entries
        .values()
        .flat_map(|properties| properties.keys().map(String::as_str))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    keys.sort_by(|a, b| column_order(a, b));
    let columns: Vec<&str> = std::iter::once("id").chain(keys.iter().copied()).collect();
    write_header(out, 1, entity, entries.len(), &columns);
    for (id, properties) in entries {
        out.push_str("    ");
        let _ = write!(out, "{id}");
        for key in &keys {
            out.push(',');
            write_value(out, properties.get(*key).unwrap_or(&Value::Null));
        }
        out.push('\n');
    }
}

fn write_edge_table(out: &mut String, edges: &[GraphEdge]) {
    let has_path = edges.iter().any(|edge| edge.path_id.is_some());
    let has_depth = edges.iter().any(|edge| edge.depth.is_some());
    let mut columns = vec!["from", "from_id", "type", "to", "to_id"];
    if has_path {
        columns.extend(["path_id", "step"]);
    }
    if has_depth {
        columns.push("depth");
    }
    write_header(out, 0, "edges", edges.len(), &columns);
    for edge in edges {
        out.push_str("  ");
        write_text(out, &edge.from);
        let _ = write!(out, ",{},", edge.from_id);
        write_text(out, &edge.edge_type);
        out.push(',');
        write_text(out, &edge.to);
        let _ = write!(out, ",{}", edge.to_id);
        if has_path {
            out.push(',');
            write_optional(out, edge.path_id);
            out.push(',');
            write_optional(out, edge.step);
        }
        if has_depth {
            out.push(',');
            write_optional(out, edge.depth);
        }
        out.push('\n');
    }
}

fn write_row_table(out: &mut String, rows: &[Properties]) {
    let mut columns: Vec<&str> = Vec::new();
    for column in rows.iter().flat_map(Map::keys) {
        if !columns.contains(&column.as_str()) {
            columns.push(column);
        }
    }
    write_header(out, 0, "rows", rows.len(), &columns);
    for row in rows {
        out.push_str("  ");
        for (index, column) in columns.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            let cell = row.get(*column).unwrap_or(&Value::Null);
            match group_node_cell(cell) {
                Some((_, id, _)) => {
                    let _ = write!(out, "{id}");
                }
                None => write_value(out, cell),
            }
        }
        out.push('\n');
    }
}

fn write_header(out: &mut String, depth: usize, name: &str, len: usize, columns: &[&str]) {
    out.push_str(&"  ".repeat(depth));
    write_key(out, name);
    let _ = write!(out, "[{len}]");
    if len > 0 && !columns.is_empty() {
        out.push('{');
        for (index, column) in columns.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            write_key(out, column);
        }
        out.push('}');
    }
    out.push_str(":\n");
}

fn write_key(out: &mut String, key: &str) {
    if is_valid_unquoted_key(key) {
        out.push_str(key);
    } else {
        out.push_str(&quote_escaped(key));
    }
}

fn write_text(out: &mut String, text: &str) {
    if needs_quoting(text) {
        out.push_str(&quote_escaped(text));
    } else {
        out.push_str(text);
    }
}

const QUOTED_BYTES: [bool; 256] = {
    let mut table = [false; 256];
    let mut byte = 0;
    while byte < 256 {
        table[byte] = byte < 0x20
            || matches!(
                byte as u8,
                b'[' | b']' | b'{' | b'}' | b':' | b'-' | b'\\' | b'"' | b',' | 0x7f
            );
        byte += 1;
    }
    table
};

fn needs_quoting(text: &str) -> bool {
    let bytes = text.as_bytes();
    let (Some(first), Some(last)) = (text.chars().next(), text.chars().next_back()) else {
        return true;
    };
    first.is_whitespace()
        || last.is_whitespace()
        || bytes.iter().any(|byte| QUOTED_BYTES[usize::from(*byte)])
        || (matches!(bytes[0], b'0'..=b'9' | b't' | b'f' | b'n')
            && (is_literal_like(text)
                || (bytes[0] == b'0' && bytes.get(1).is_some_and(u8::is_ascii_digit))))
}

fn write_optional(out: &mut String, value: Option<impl std::fmt::Display>) {
    match value {
        Some(value) => {
            let _ = write!(out, "{value}");
        }
        None => out.push_str("null"),
    }
}

fn write_value(out: &mut String, value: &Value) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => {
            let _ = write!(out, "{flag}");
        }
        Value::Number(number) => write_number(out, number),
        Value::String(text) => write_text(out, text),
        other => write_text(out, &other.to_string()),
    }
}

fn write_number(out: &mut String, number: &Number) {
    if let Some(integer) = number.as_i64() {
        let _ = write!(out, "{integer}");
    } else if let Some(integer) = number.as_u64() {
        let _ = write!(out, "{integer}");
    } else {
        let float = number
            .as_f64()
            .and_then(toon_format::types::Number::from_f64);
        out.push_str(&float.map_or_else(|| "null".into(), |f| format_canonical_number(&f)));
    }
}

fn append_encoded(out: &mut String, section: &impl Serialize) {
    let text =
        encode(section, &EncodeOptions::default()).expect("TOON section holds only JSON values");
    if !text.is_empty() {
        out.push_str(&text);
        out.push('\n');
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    // unit-test: compares our TOON quoting with toon_format over every 4-character string from a 4-symbol alphabet; seeded values cover only a handful of those strings
    fn quoting_matches_the_toon_crate() {
        let alphabet = [
            'a', 't', 'n', 'f', '0', '7', '.', 'e', '-', ' ', ',', ':', '[', '{', '"', '\\', '\n',
            '\u{a0}', 'é',
        ];
        let mut values = vec![String::new()];
        let mut level = vec![String::new()];
        for _ in 0..4 {
            level = level
                .iter()
                .flat_map(|prefix| alphabet.iter().map(move |c| format!("{prefix}{c}")))
                .collect();
            values.extend(level.iter().cloned());
        }
        values.extend(
            ["true", "null", "false", "1e5", "-0", "007", "0.5", "truex"].map(String::from),
        );
        for value in &values {
            assert_eq!(
                needs_quoting(value),
                toon_format::needs_quoting(value, ','),
                "{value:?}"
            );
            assert_eq!(
                quote_escaped(value),
                toon_format::utils::string::quote_string(value),
                "{value:?}"
            );
        }
    }
}
