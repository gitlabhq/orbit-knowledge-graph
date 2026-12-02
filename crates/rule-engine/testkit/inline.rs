use rule_engine::intern::Symbols;
use rule_engine::sentinel::{Cut, Killed, Sentinel};
use rule_engine::tree::{Building, Node, Tree};
use rule_engine::{Config, Input, Source};
use serde::{Deserialize, Serialize};

pub type Spec = serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Content {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tree: Option<Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generate: Option<Generate>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Generate {
    pub root: String,
    pub kind: String,
    #[serde(default)]
    pub depth: usize,
    #[serde(default)]
    pub width: usize,
}

pub struct Inline {
    pub scope: Option<String>,
}

impl Source for Inline {
    fn accepts(&self, label: &str) -> bool {
        self.scope
            .as_ref()
            .is_none_or(|scope| label.split('/').next() == Some(scope.as_str()))
    }

    fn build(
        &self,
        inputs: &[Input<'_>],
        symbols: &Symbols,
        _: &Config,
        _: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        let input = inputs[0];
        let content: Content =
            serde_json::from_str(input.text.expect("inline inputs carry their text"))
                .expect("an inline input's text is a tree");
        let spec = match (content.tree, content.generate) {
            (Some(tree), None) => tree,
            (None, Some(g)) => generated(&g),
            _ => panic!("{}: give either tree or generate", input.label),
        };
        Ok((build(&spec, input.label, symbols), None))
    }
}

pub struct Whole {
    pub set: String,
    pub tree: Spec,
}

impl Source for Whole {
    fn set(&self) -> Option<&str> {
        Some(&self.set)
    }

    fn accepts(&self, _: &str) -> bool {
        false
    }

    fn build(
        &self,
        _: &[Input<'_>],
        symbols: &Symbols,
        _: &Config,
        _: &Sentinel,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed> {
        Ok((build(&self.tree, &self.set, symbols), None))
    }
}

fn generated(g: &Generate) -> Spec {
    let node = |kids: Vec<Spec>| serde_json::json!({ g.kind.clone(): kids });
    let mut kids: Vec<Spec> = (0..g.width).map(|_| node(Vec::new())).collect();
    if g.depth > 0 {
        let mut chain = node(Vec::new());
        for _ in 1..g.depth {
            chain = node(vec![chain]);
        }
        kids.push(chain);
    }
    serde_json::json!({ g.root.clone(): kids })
}

struct Parts<'s> {
    kind: &'s str,
    named: bool,
    field: Option<&'s str>,
    sym: Option<&'s str>,
    kids: &'s [Spec],
}

fn parts(spec: &Spec) -> Parts<'_> {
    let map = spec.as_object().expect("a node is a map");
    assert_eq!(map.len(), 1, "a node has one key, its kind: {spec}");
    let (kind, body) = map.iter().next().unwrap();
    let (named, kind) = match kind.strip_prefix('"').and_then(|k| k.strip_suffix('"')) {
        Some(anonymous) => (false, anonymous),
        None => (true, kind.as_str()),
    };
    let mut parts = Parts {
        kind,
        named,
        field: None,
        sym: None,
        kids: &[],
    };
    match body {
        Spec::Array(kids) => parts.kids = kids,
        Spec::String(sym) => parts.sym = Some(sym),
        Spec::Bool(_) => panic!("{kind}: quote a symbol YAML reads as a boolean"),
        Spec::Null => {}
        Spec::Object(full) => {
            for (key, v) in full {
                match key.as_str() {
                    "sym" => parts.sym = Some(text(kind, key, v)),
                    "field" => parts.field = Some(text(kind, key, v)),
                    "children" => parts.kids = v.as_array().expect("children is a list"),
                    other => {
                        panic!("{kind}: a node's map has sym, field and children, not {other}")
                    }
                }
            }
        }
        other => panic!("a node's value is a list, a symbol or a map, not {other}"),
    }
    parts
}

fn text<'s>(kind: &str, key: &str, v: &'s Spec) -> &'s str {
    v.as_str()
        .unwrap_or_else(|| panic!("{kind}: {key} is text, not {v}"))
}

fn build(spec: &Spec, label: &str, symbols: &Symbols) -> Tree<Building> {
    let mut count = 0;
    let mut stack = vec![spec];
    while let Some(s) = stack.pop() {
        count += 1;
        stack.extend(parts(s).kids);
    }
    let source = " ".repeat(count);
    let node = |spec: &Spec, at: u32| {
        let parts = parts(spec);
        let kind = symbols.intern_kind(parts.kind);
        assert!(
            symbols.in_vocabulary(kind),
            "{label}: kind {:?} is not in the pipeline's kinds, so freezing would drop it; declare it there, unquoted",
            parts.kind
        );
        Node {
            kind,
            field: parts.field.map_or(0, |f| symbols.intern_field(f)),
            sym: parts.sym.map_or(0, |s| symbols.syms.intern(s)),
            start: at,
            end: at,
            named: parts.named,
            ..Node::default()
        }
    };
    let mut tree = Tree::for_source(count, node(spec, 0), label, &source);
    let mut next = 1;
    let mut stack = vec![(tree.root, spec)];
    while let Some((parent, s)) = stack.pop() {
        let mut added = Vec::new();
        for kid in parts(s).kids {
            let id = tree.append(parent, node(kid, next));
            next += 1;
            added.push((id, kid));
        }
        stack.extend(added.into_iter().rev());
    }
    tree
}
