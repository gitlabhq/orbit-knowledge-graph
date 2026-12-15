use rustc_hash::{FxHashMap, FxHashSet};

use tree_vm_next::base::symbols::Sym;
use tree_vm_next::tree::{NAMED_FLAG, Tree};

#[derive(Clone)]
pub enum ParseFormat {
    Json,
    Jsonc,
    Toml,
    Raw(regex::Regex),
}

#[derive(Clone)]
pub struct ParseFile {
    pub name: globset::GlobMatcher,
    pub format: ParseFormat,
}

#[derive(Default)]
pub struct ProjectTree {
    pub parse_files: Vec<ParseFile>,
}

impl ProjectTree {
    pub fn load(&mut self, settings: &dyn Fn(&str) -> Vec<Vec<String>>) -> Result<(), String> {
        for texts in settings("parse_files") {
            let fields: Vec<&str> = texts.iter().map(String::as_str).collect();
            let (name, format) = match fields.as_slice() {
                [name, "json"] => (*name, ParseFormat::Json),
                [name, "jsonc"] => (*name, ParseFormat::Jsonc),
                [name, "toml"] => (*name, ParseFormat::Toml),
                [name, "raw", extract] => (
                    *name,
                    ParseFormat::Raw(regex::Regex::new(extract).map_err(|e| e.to_string())?),
                ),
                _ => return Err(format!("parse_files entry {fields:?}")),
            };
            if !self
                .parse_files
                .iter()
                .any(|p| p.name.glob().glob() == name)
            {
                let glob =
                    globset::Glob::new(name).map_err(|e| format!("parse_files {name:?}: {e}"))?;
                self.parse_files.push(ParseFile {
                    name: glob.compile_matcher(),
                    format,
                });
            }
        }
        Ok(())
    }

    pub fn accepts(&self, path: &str) -> bool {
        self.parse_file(path.rsplit('/').next().unwrap_or(path))
            .is_some()
    }

    pub fn tree(&self, inputs: &[(&str, Option<&str>)]) -> Tree {
        let contents: FxHashMap<&str, &str> = inputs
            .iter()
            .filter_map(|&(name, content)| Some((name, content?)))
            .collect();
        let mut kids: Vec<FxHashSet<(&str, bool)>> = vec![FxHashSet::default()];
        let mut dirs: FxHashMap<(usize, &str), usize> = FxHashMap::default();
        for &(path, _) in inputs {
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
        let mut tree = Tree::new(1, Sym::inline("__root"), Sym::EMPTY, NAMED_FLAG, (0, 0), "");
        let mut path: Vec<&str> = Vec::new();
        let mut stack = vec![(0, tree.root, 0)];
        while let Some((dir, parent, next)) = stack.pop() {
            let Some(&(segment, is_file)) = kids[dir].get(next) else {
                path.pop();
                continue;
            };
            stack.push((dir, parent, next + 1));
            let kind = Sym::inline(if is_file { "__file" } else { "__dir" });
            let seg_sym = tree.intern_str(segment);
            let node = tree.add(parent, kind, Sym::EMPTY, seg_sym, NAMED_FLAG, (0, 0));
            if !is_file {
                path.push(segment);
                stack.push((dirs[&(dir, segment)], node, 0));
                continue;
            }
            if let Some(spec) = self.parse_file(segment) {
                let full = [path.as_slice(), &[segment]].concat().join("/");
                if let Some(content) = contents.get(full.as_str()) {
                    inline_config(content, &spec.format, node, &mut tree);
                }
            }
        }
        tree
    }

    fn parse_file(&self, name: &str) -> Option<&ParseFile> {
        self.parse_files.iter().find(|p| p.name.is_match(name))
    }
}

fn inline_config(content: &str, format: &ParseFormat, parent: u32, tree: &mut Tree) {
    match format {
        ParseFormat::Raw(re) => {
            for cap in re.captures_iter(content) {
                let Some(key) = cap.get(1) else { continue };
                let Some(val) = cap.get(2) else { continue };
                let val_str = val.as_str().strip_prefix("./").unwrap_or(val.as_str());
                let key_sym = tree.intern_str(key.as_str());
                let field = tree.add(
                    parent,
                    Sym::inline("__field"),
                    Sym::EMPTY,
                    key_sym,
                    NAMED_FLAG,
                    (0, 0),
                );
                let val_sym = tree.intern_str(val_str);
                tree.add(
                    field,
                    Sym::inline("__str"),
                    Sym::EMPTY,
                    val_sym,
                    NAMED_FLAG,
                    (0, 0),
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
            emit_json_value(&value, parent, tree);
        }
    }
}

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
                for c in chars.by_ref() {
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

fn emit_json_value(val: &serde_json::Value, parent: u32, tree: &mut Tree) {
    match val {
        serde_json::Value::Object(map) => {
            let obj = tree.add(
                parent,
                Sym::inline("__obj"),
                Sym::EMPTY,
                Sym::EMPTY,
                NAMED_FLAG,
                (0, 0),
            );
            for (key, child) in map {
                let key_sym = tree.intern_str(key);
                let field = tree.add(
                    obj,
                    Sym::inline("__field"),
                    Sym::EMPTY,
                    key_sym,
                    NAMED_FLAG,
                    (0, 0),
                );
                emit_json_value(child, field, tree);
            }
        }
        serde_json::Value::Array(arr) => {
            let arr_node = tree.add(
                parent,
                Sym::inline("__arr"),
                Sym::EMPTY,
                Sym::EMPTY,
                NAMED_FLAG,
                (0, 0),
            );
            for child in arr {
                emit_json_value(child, arr_node, tree);
            }
        }
        serde_json::Value::String(s) => {
            let val_sym = tree.intern_str(s);
            tree.add(
                parent,
                Sym::inline("__str"),
                Sym::EMPTY,
                val_sym,
                NAMED_FLAG,
                (0, 0),
            );
        }
        serde_json::Value::Number(n) => {
            let val_sym = tree.intern_str(&n.to_string());
            tree.add(
                parent,
                Sym::inline("__num"),
                Sym::EMPTY,
                val_sym,
                NAMED_FLAG,
                (0, 0),
            );
        }
        serde_json::Value::Bool(b) => {
            tree.add(
                parent,
                Sym::inline("__bool"),
                Sym::EMPTY,
                Sym::inline(if *b { "true" } else { "false" }),
                NAMED_FLAG,
                (0, 0),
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
            .spawn(move || ProjectTree::default().tree(&[(&path, None)]).nodes.len() as u32)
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
