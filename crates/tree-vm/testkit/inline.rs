use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value as Spec;
use tree_vm::ext::{Frontend, Input, NodeSpec, Stop, TreeBuilder, Vocab};
use tree_vm::{Config, Meter};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Generate {
    root: String,
    kind: String,
    #[serde(default)]
    depth: usize,
    #[serde(default)]
    width: usize,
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

pub struct Inline {
    pub whole: BTreeMap<String, Spec>,
}

impl Frontend for Inline {
    fn build(
        &self,
        grammar: &str,
        inputs: &[Input<'_>],
        vocab: Vocab<'_>,
        _: &Config,
        _: &Meter,
    ) -> Result<(TreeBuilder, Option<Stop>), Stop> {
        if let Some(tree) = self.whole.get(grammar) {
            return Ok((build(tree, grammar, vocab), None));
        }
        let input = inputs[0];
        let text = input
            .content
            .text()
            .expect("inline inputs carry their tree");
        let (tree, generate): (Option<Spec>, Option<Generate>) =
            serde_json::from_str(text).expect("an inline input is JSON");
        let tree = tree.unwrap_or_else(|| generated(&generate.expect("a tree or a generator")));
        Ok((build(&tree, input.name, vocab), None))
    }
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
        Spec::Null => {}
        Spec::Object(full) => {
            parts.sym = full.get("sym").and_then(Spec::as_str);
            parts.field = full.get("field").and_then(Spec::as_str);
            parts.kids = full
                .get("children")
                .and_then(Spec::as_array)
                .map_or(&[], Vec::as_slice);
        }
        other => panic!("{kind}: a node's value is a list, a symbol or a map, not {other}"),
    }
    parts
}

fn build(spec: &Spec, name: &str, vocab: Vocab<'_>) -> TreeBuilder {
    let mut count = 0;
    let mut stack = vec![spec];
    while let Some(s) = stack.pop() {
        count += 1;
        stack.extend(parts(s).kids);
    }
    let node = |spec: &Spec, at: u32| {
        let parts = parts(spec);
        let kind = vocab.kind(parts.kind);
        assert!(
            vocab.in_vocabulary(kind),
            "{name}: kind {:?} is not in the pipeline's kinds",
            parts.kind
        );
        NodeSpec {
            kind,
            field: parts.field.map_or(0, |f| vocab.field(f)),
            sym: parts.sym.map_or(0, |s| vocab.sym(s)),
            start: at,
            end: at,
            named: parts.named,
            ..NodeSpec::default()
        }
    };
    let mut tree = TreeBuilder::new(count, node(spec, 0), name, &" ".repeat(count));
    let mut next = 1;
    let mut stack = vec![(tree.root(), spec)];
    while let Some((parent, s)) = stack.pop() {
        let mut added = Vec::new();
        for kid in parts(s).kids {
            added.push((tree.node(parent, node(kid, next)), kid));
            next += 1;
        }
        stack.extend(added.into_iter().rev());
    }
    tree
}
