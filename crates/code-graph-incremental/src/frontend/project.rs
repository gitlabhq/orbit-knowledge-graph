//! Project frontends turn a whole project into one tree: its paths, and the
//! files a frontend reads by name. The project tree is the first: a tree of
//! directories and files, with each named manifest's contents inlined.

use rustc_hash::{FxHashMap, FxHashSet};

use rule_engine::intern::Symbols;
use rule_engine::sentinel::{Cut, Killed, Sentinel};
use rule_engine::spec::DataSpec;
use rule_engine::tree::{Building, Node, Tree};
use rule_engine::{Config, Input, Settings, Source};

#[derive(Clone)]
pub enum ParseFormat {
    Json,
    /// JSON with comments and trailing commas, as in `tsconfig.json`.
    Jsonc,
    Toml,
    Raw(regex::Regex),
}

/// A manifest the project tree inlines, by file name or glob, and how to
/// read it.
#[derive(Clone)]
pub struct ParseFile {
    pub name: globset::GlobMatcher,
    pub format: ParseFormat,
}

/// A tree of the project's directories and files; a file named in
/// `parse_files` gets its contents inlined under it.
#[derive(Default)]
pub struct ProjectTree {
    pub parse_files: Vec<ParseFile>,
}

impl Source for ProjectTree {
    fn set(&self) -> Option<&str> {
        Some("project")
    }

    fn load(&mut self, settings: Settings<'_>) -> Result<(), rule_engine::Error> {
        if let Some(DataSpec::List(entries)) = settings.get("parse_files") {
            for entry in entries {
                let texts = entry.texts();
                let fields: Vec<&str> = texts.iter().map(String::as_str).collect();
                let (name, format) = match fields.as_slice() {
                    [name, "json"] => (*name, ParseFormat::Json),
                    [name, "jsonc"] => (*name, ParseFormat::Jsonc),
                    [name, "toml"] => (*name, ParseFormat::Toml),
                    [name, "raw", extract] => {
                        (*name, ParseFormat::Raw(regex::Regex::new(extract)?))
                    }
                    _ => return Err(rule_engine::Error(format!("parse_files entry {fields:?}"))),
                };
                if !self
                    .parse_files
                    .iter()
                    .any(|p| p.name.glob().glob() == name)
                {
                    let glob = globset::Glob::new(name).map_err(|e| {
                        rule_engine::Error(format!("parse_files name {name:?}: {e}"))
                    })?;
                    self.parse_files.push(ParseFile {
                        name: glob.compile_matcher(),
                        format,
                    });
                }
            }
        }
        Ok(())
    }

    fn accepts(&self, path: &str) -> bool {
        self.parse_file(path.rsplit('/').next().unwrap_or(path))
            .is_some()
    }

    fn build(
        &self,
        inputs: &[Input<'_>],
        lang: &Symbols,
        _: &Config,
        _: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        Ok((self.tree(inputs, lang), None))
    }
}

impl ProjectTree {
    fn tree(&self, inputs: &[Input<'_>], lang: &Symbols) -> Tree<Building> {
        let contents: FxHashMap<&str, &str> = inputs
            .iter()
            .filter_map(|input| Some((input.label, input.text?)))
            .collect();
        let mut kids: Vec<FxHashSet<(&str, bool)>> = vec![FxHashSet::default()];
        let mut dirs: FxHashMap<(usize, &str), usize> = FxHashMap::default();
        for path in inputs.iter().map(|input| input.label) {
            let parts: Vec<&str> = path.split('/').filter(|p| !p.is_empty()).collect();
            let mut dir = 0;
            for (i, &part) in parts.iter().enumerate() {
                let is_file = i == parts.len() - 1;
                kids[dir].insert((part, is_file));
                if !is_file {
                    let next = kids.len();
                    dir = *dirs.entry((dir, part)).or_insert(next);
                    if dir == next {
                        kids.push(FxHashSet::default());
                    }
                }
            }
        }
        let kids: Vec<Vec<(&str, bool)>> = kids
            .into_iter()
            .map(|kids| {
                let mut kids: Vec<_> = kids.into_iter().collect();
                kids.sort();
                kids
            })
            .collect();
        let mut tree = Tree::new(leaf(lang.intern_kind("__root"), 0));
        let mut path: Vec<&str> = Vec::new();
        let mut stack = vec![(0, tree.root, 0)];
        while let Some((dir, parent, next)) = stack.pop() {
            let Some(&(segment, is_file)) = kids[dir].get(next) else {
                path.pop();
                continue;
            };
            stack.push((dir, parent, next + 1));
            let node = tree.append(
                parent,
                leaf(
                    lang.intern_kind(if is_file { "__file" } else { "__dir" }),
                    lang.syms.intern(segment),
                ),
            );
            if !is_file {
                path.push(segment);
                stack.push((dirs[&(dir, segment)], node, 0));
                continue;
            }
            if let Some(spec) = self.parse_file(segment) {
                let full = [path.as_slice(), &[segment]].concat().join("/");
                if let Some(content) = contents.get(full.as_str()) {
                    inline_config(content, &spec.format, node, &mut tree, lang);
                }
            }
        }
        tree
    }

    fn parse_file(&self, name: &str) -> Option<&ParseFile> {
        self.parse_files.iter().find(|p| p.name.is_match(name))
    }
}

fn leaf(kind: u16, sym: u32) -> Node {
    Node {
        kind,
        named: true,
        sym,
        ..Default::default()
    }
}

fn inline_config(
    content: &str,
    format: &ParseFormat,
    parent: rule_engine::Id<rule_engine::tree::Node>,
    tree: &mut Tree<Building>,
    lang: &Symbols,
) {
    match format {
        ParseFormat::Raw(re) => {
            for cap in re.captures_iter(content) {
                let Some(key) = cap.get(1) else { continue };
                let Some(val) = cap.get(2) else { continue };
                let val_str = val.as_str().strip_prefix("./").unwrap_or(val.as_str());
                let field = tree.append(
                    parent,
                    leaf(lang.intern_kind("__field"), lang.syms.intern(key.as_str())),
                );
                tree.append(
                    field,
                    leaf(lang.intern_kind("__str"), lang.syms.intern(val_str)),
                );
            }
        }
        _ => {
            let value: serde_json::Value = match format {
                ParseFormat::Json => match serde_json::from_str(content) {
                    Ok(v) => v,
                    Err(_) => return,
                },
                ParseFormat::Jsonc => match serde_json::from_str(&strict_json(content)) {
                    Ok(v) => v,
                    Err(_) => return,
                },
                ParseFormat::Toml => match toml::from_str::<toml::Value>(content) {
                    Ok(tv) => toml_to_json(tv),
                    Err(_) => return,
                },
                ParseFormat::Raw(_) => unreachable!(),
            };
            emit_json_value(&value, parent, tree, lang);
        }
    }
}

/// JSONC as strict JSON: comments become spaces and a comma before a closing
/// bracket goes.
fn strict_json(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let mut chars = src.chars().peekable();
    let mut comma = None;
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                out.push(c);
                while let Some(c) = chars.next() {
                    out.push(c);
                    match c {
                        '\\' => out.extend(chars.next()),
                        '"' => break,
                        _ => {}
                    }
                }
            }
            '/' if chars.peek() == Some(&'/') => {
                while chars.next_if(|&c| c != '\n').is_some() {}
                out.push(' ');
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut last = ' ';
                while let Some(c) = chars.next() {
                    if last == '*' && c == '/' {
                        break;
                    }
                    last = c;
                }
                out.push(' ');
            }
            ',' => {
                comma = Some(out.len());
                out.push(c);
            }
            '}' | ']' => {
                if let Some(at) = comma.filter(|&at| out[at + 1..].trim().is_empty()) {
                    out.remove(at);
                }
                out.push(c);
            }
            _ => out.push(c),
        }
        if !c.is_whitespace() && c != ',' && c != '/' {
            comma = None;
        }
    }
    out
}

fn toml_to_json(v: toml::Value) -> serde_json::Value {
    match v {
        toml::Value::String(s) => serde_json::Value::String(s),
        toml::Value::Integer(i) => serde_json::json!(i),
        toml::Value::Float(f) => serde_json::json!(f),
        toml::Value::Boolean(b) => serde_json::Value::Bool(b),
        toml::Value::Datetime(d) => serde_json::Value::String(d.to_string()),
        toml::Value::Array(a) => {
            serde_json::Value::Array(a.into_iter().map(toml_to_json).collect())
        }
        toml::Value::Table(t) => {
            serde_json::Value::Object(t.into_iter().map(|(k, v)| (k, toml_to_json(v))).collect())
        }
    }
}

fn emit_json_value(
    val: &serde_json::Value,
    parent: rule_engine::Id<rule_engine::tree::Node>,
    tree: &mut Tree<Building>,
    lang: &Symbols,
) {
    match val {
        serde_json::Value::Object(map) => {
            let obj = tree.append(parent, leaf(lang.intern_kind("__obj"), 0));
            for (key, child) in map {
                let field = tree.append(
                    obj,
                    leaf(lang.intern_kind("__field"), lang.syms.intern(key)),
                );
                emit_json_value(child, field, tree, lang);
            }
        }
        serde_json::Value::Array(arr) => {
            let arr_node = tree.append(parent, leaf(lang.intern_kind("__arr"), 0));
            for child in arr {
                emit_json_value(child, arr_node, tree, lang);
            }
        }
        serde_json::Value::String(s) => {
            tree.append(parent, leaf(lang.intern_kind("__str"), lang.syms.intern(s)));
        }
        serde_json::Value::Number(n) => {
            tree.append(
                parent,
                leaf(lang.intern_kind("__num"), lang.syms.intern(&n.to_string())),
            );
        }
        serde_json::Value::Bool(b) => {
            tree.append(
                parent,
                leaf(
                    lang.intern_kind("__bool"),
                    lang.syms.intern(if *b { "true" } else { "false" }),
                ),
            );
        }
        serde_json::Value::Null => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_under_many_directories_builds_on_a_small_stack() {
        let path = format!("{}notes.txt", "d/".repeat(5_000));
        let nodes = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let lang = Symbols::default();
                let input = Input {
                    label: &path,
                    text: None,
                };
                ProjectTree::default().tree(&[input], &lang).node_count()
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(nodes, 5_002);
    }

    #[test]
    fn jsonc_reads_as_json() {
        let src = "{\n  // note\n  \"a\": \"x // y\", /* b */ \"b\": [1, 2,],\n}";
        let value: serde_json::Value = serde_json::from_str(&strict_json(src)).unwrap();
        assert_eq!(value, serde_json::json!({"a": "x // y", "b": [1, 2]}));
    }
}
