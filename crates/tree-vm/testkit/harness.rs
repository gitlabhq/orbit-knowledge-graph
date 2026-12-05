use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tree_vm::ext::{Attr, Content, Input, Stop, Vocab};
use tree_vm::stock::{Core, Text};
use tree_vm::{Config, Engine, Event, Fingerprint, Meter, Node, Observer, Report, Session};
use tree_vm::{Pattern, PipelineSource, Route, Routing, Rule, WholeSet};

use crate::inline::{Generate, Inline};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    pipeline: String,
    modules: BTreeMap<String, String>,
    #[serde(default)]
    scopes: Vec<String>,
    #[serde(default)]
    whole: BTreeMap<String, Value>,
    #[serde(default)]
    inputs: Vec<InputSpec>,
    #[serde(default)]
    config: Limits,
    expect: Expect,
    #[serde(default)]
    steps: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InputSpec {
    label: String,
    tree: Option<Value>,
    generate: Option<Generate>,
    copies: Option<usize>,
}

impl InputSpec {
    fn trees(&self) -> Vec<(String, String)> {
        if self.tree.is_some() == self.generate.is_some() {
            panic!("{}: give either tree or generate", self.label);
        }
        let tree = serde_json::to_string(&(&self.tree, &self.generate)).unwrap();
        match self.copies {
            Some(n) => (0..n)
                .map(|k| (format!("{}{k}", self.label), tree.clone()))
                .collect(),
            None => vec![(self.label.clone(), tree)],
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Limits {
    #[serde(default)]
    max_tree_edges: usize,
    #[serde(default)]
    max_tree_depth: usize,
    #[serde(default)]
    budgets: BTreeMap<String, Steps>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Steps {
    steps: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    #[serde(default)]
    snapshot: bool,
    #[serde(default)]
    change: Vec<InputSpec>,
    #[serde(default)]
    remove: Vec<String>,
    expect: Expect,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expect {
    load_error: Option<LoadError>,
    changed: Option<Vec<String>>,
    removed: Option<Vec<String>>,
    rows: Option<Vec<String>>,
    edges: Option<Vec<String>>,
    edges_count: Option<usize>,
    tags: Option<Vec<String>>,
    trees: Option<Vec<String>>,
    trees_count: Option<usize>,
    kills: Option<Vec<String>>,
    cuts: Option<Vec<String>>,
    released: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LoadError {
    code: String,
    line: Option<u32>,
    column: Option<u32>,
}

#[derive(Default)]
struct Seen {
    stops: Mutex<Vec<Stop>>,
    nodes: Mutex<Vec<String>>,
    released: Mutex<Vec<String>>,
}

impl Observer for Seen {
    fn on(&self, _: &str, e: Event<'_>) {
        match e {
            Event::Killed(stop) => self.stops.lock().unwrap().push(stop.clone()),
            Event::Plan { name, .. } => self.nodes.lock().unwrap().push(name.into()),
            Event::Released { node, rows } => {
                let name = self.nodes.lock().unwrap()[node as usize].clone();
                self.released.lock().unwrap().push(format!("{name} {rows}"));
            }
            _ => {}
        }
    }
}

pub fn run(path: &str) {
    let text = std::fs::read_to_string(path).unwrap();
    let case: Case = serde_saphyr::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}"));
    let one = pooled(1, || drive(&case));
    let four = pooled(4, || drive(&case));
    assert_eq!(one, four, "{path}: one thread and four threads differ");
    let wants = std::iter::once(&case.expect).chain(case.steps.iter().map(|s| &s.expect));
    for (at, (want, got)) in wants.zip(&one).enumerate() {
        let want = serde_json::to_value(want).unwrap();
        assert!(
            contains(got, &want),
            "{path} ({}): step {at}\nexpected {want:#}\ngot {got:#}",
            case.name
        );
    }
}

fn contains(got: &Value, want: &Value) -> bool {
    match want {
        Value::Null => true,
        Value::Object(want) => want.iter().all(|(k, w)| contains(&got[k], w)),
        _ => got == want,
    }
}

fn pooled<T: Send>(threads: usize, f: impl FnOnce() -> T + Send) -> T {
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .stack_size(64 * 1024 * 1024)
        .build()
        .unwrap()
        .install(f)
}

fn leak(s: &str) -> &'static str {
    Box::leak(s.to_owned().into_boxed_str())
}

fn engine(case: &Case, stops: &Arc<Seen>) -> Result<Engine, tree_vm::Error> {
    let modules: Vec<(&'static str, &'static str)> = (case.modules.iter())
        .map(|(path, text)| (leak(path), leak(text)))
        .collect();
    let reads: Vec<String> = case
        .whole
        .keys()
        .map(|set| format!("{set}.inline"))
        .collect();
    let route = |name: &str| Route {
        name: name.into(),
        reads: reads.clone(),
        embeds: Vec::new(),
        sees: Vec::new(),
    };
    let routing = Routing {
        routes: case
            .scopes
            .iter()
            .map(|s| route(s))
            .chain([route("inline")])
            .collect(),
        rules: vec![Rule {
            route: "inline".into(),
            any: vec![Pattern::Starts(String::new())],
            except: Vec::new(),
        }],
        sets: (case.whole.keys().zip(&reads))
            .map(|(set, name)| WholeSet {
                name: name.clone(),
                of: set.clone(),
                scopes: case.scopes.clone(),
            })
            .collect(),
        enabled: Vec::new(),
    };
    Engine::builder()
        .rules(PipelineSource {
            pipeline: leak(&case.pipeline),
            modules: Box::leak(modules.into_boxed_slice()),
            routing,
        })
        .frontend(Inline {
            whole: (reads.iter().cloned())
                .zip(case.whole.values().cloned())
                .collect(),
        })
        .module::<Core>()
        .module::<Text>()
        .config(Config {
            max_tree_edges: case.config.max_tree_edges,
            max_tree_depth: case.config.max_tree_depth,
            ..(case.config.budgets.iter()).fold(Config::UNLIMITED, |config, (name, b)| {
                config.step_budget(name, b.steps)
            })
        })
        .observer(stops.clone())
        .build()
}

fn drive(case: &Case) -> Vec<Value> {
    let stops = Arc::new(Seen::default());
    let mut engine = match engine(case, &stops) {
        Ok(engine) => engine,
        Err(e) => {
            let (line, column) = (e.span.map(|s| s.line), e.span.map(|s| s.column));
            return vec![
                json!({ "load_error": { "code": e.code, "line": line, "column": column } }),
            ];
        }
    };
    let mut trees: Vec<(String, String)> = Vec::new();
    let mut session = Session::default();
    let saved = std::env::temp_dir().join(format!(
        "testkit-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let mut out = Vec::new();
    let steps = std::iter::once(None).chain(case.steps.iter().map(Some));
    for step in steps {
        let (change, remove) = step.map_or((&case.inputs, &[][..]), |s| (&s.change, &s.remove));
        if step.is_some_and(|s| s.snapshot) {
            session.save(&saved, &engine).unwrap();
            engine = self::engine(case, &stops).unwrap();
            session = Session::open(&saved, &engine).unwrap();
            std::fs::remove_file(&saved).unwrap();
        }
        for (label, tree) in change.iter().flat_map(InputSpec::trees) {
            match trees.iter_mut().find(|(name, _)| *name == label) {
                Some(held) => held.1 = tree,
                None => trees.push((label, tree)),
            }
        }
        trees.retain(|(name, _)| !remove.contains(name));
        let inputs: Vec<Input<'_>> = (trees.iter())
            .map(|(name, text)| Input {
                name,
                grammar: None,
                print: Fingerprint::of(text.as_bytes()),
                bytes: text.len() as u64,
                content: Content::Text(text),
            })
            .collect();
        let (next, report) = engine
            .run(session, &inputs, &|_: &str| None, &Meter::none())
            .unwrap_or_else(|stop| panic!("the run stopped: {stop}"));
        session = next;
        stops.nodes.lock().unwrap().clear();
        let released = std::mem::take(&mut *stops.released.lock().unwrap());
        let stops = std::mem::take(&mut *stops.stops.lock().unwrap());
        out.push(render(&engine, &session, &report, &stops, released));
    }
    out
}

fn render(
    engine: &Engine,
    session: &Session,
    report: &Report,
    stops: &[Stop],
    released: Vec<String>,
) -> Value {
    let vocab = engine.vocab();
    let rows: Vec<String> = (report.rows.iter())
        .map(|row| {
            let shape = &engine.row_shapes()[row.shape()].name;
            format!(
                "{shape} {} {:?}",
                address(session.resolve(row.at)),
                row.values
            )
        })
        .collect();
    let mut edges: Vec<String> = (session.links())
        .map(|link| {
            let attrs: String = (link.attrs(vocab).into_iter())
                .map(|(name, attr)| match attr {
                    Attr::Node(node) => format!(" {name}={}", address(node)),
                    Attr::Sym(v) => format!(" {name}={}", vocab.text(v)),
                })
                .collect();
            let (from, to) = (address(link.from), address(link.to));
            format!("{from} {} -> {to}{attrs}", vocab.edge_name(link.kind))
        })
        .collect();
    edges.sort();
    let mut tags = Vec::new();
    let mut trees = Vec::new();
    for root in session.roots() {
        for node in root.subtree() {
            for (key, val) in node.tags() {
                let (key, val) = (vocab.text(key), vocab.text(val));
                tags.push(format!("{} #{key}={val}", address(node)));
            }
        }
        trees.push(format!("{} {}", address(root), shape(root, vocab)));
    }
    tags.sort();
    let stopped = |fatal: bool| -> Vec<String> {
        (stops.iter().filter(|s| s.fatal == fatal))
            .map(Stop::to_string)
            .collect()
    };
    json!({
        "changed": report.changed,
        "removed": report.removed,
        "rows": rows,
        "edges_count": edges.len(),
        "edges": edges,
        "tags": tags,
        "trees_count": trees.len(),
        "trees": trees,
        "kills": stopped(true),
        "cuts": stopped(false),
        "released": released,
    })
}

fn address(at: Node) -> String {
    let mut path = Vec::new();
    let mut node = at;
    while let Some(parent) = node.parent() {
        path.push(
            parent
                .children()
                .position(|c| c.key() == node.key())
                .unwrap()
                .to_string(),
        );
        node = parent;
    }
    path.reverse();
    let name = match at.mount() {
        Some(pos) => format!("{}#{pos}", at.name()),
        None => at.name().to_string(),
    };
    match path.is_empty() {
        true => name,
        false => format!("{name}/{}", path.join(".")),
    }
}

fn shape(at: Node, vocab: Vocab<'_>) -> String {
    let mut out = match at.named() {
        true => vocab.kind_name(at.kind()).to_string(),
        false => format!("{:?}", vocab.kind_name(at.kind())),
    };
    if at.sym() != 0 {
        out.push_str(&format!(" {:?}", vocab.text(at.sym())));
    }
    for kid in at.children() {
        out.push(' ');
        out.push_str(&shape(kid, vocab));
    }
    format!("({out})")
}
