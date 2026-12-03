use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use tree_vm::Meter;
use tree_vm::Node;
use tree_vm::ext::Attr;
use tree_vm::ext::Vocab;
use tree_vm::ext::{About, Row, Source};
use tree_vm::ext::{Axis, Keep, Position, Stop};
use tree_vm::stock::{Core, Text};
use tree_vm::{Config, Counters, Engine, Report, Transition, Val};
use tree_vm::{DirStore, Fingerprint, Session};

use crate::inline::{Content, Generate, Inline, Spec};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    pipeline: String,
    modules: BTreeMap<String, String>,
    #[serde(default)]
    scopes: Vec<String>,
    #[serde(default)]
    inputs: Vec<InputSpec>,
    #[serde(default)]
    whole: BTreeMap<String, Spec>,
    #[serde(default)]
    config: ConfigSpec,
    #[serde(default)]
    steps: Vec<Step>,
    expect: Expects,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct InputSpec {
    label: String,
    #[serde(default)]
    copies: Option<usize>,
    #[serde(default)]
    tree: Option<Spec>,
    #[serde(default)]
    generate: Option<Generate>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigSpec {
    #[serde(default)]
    budgets: BTreeMap<String, Steps>,
    #[serde(default)]
    max_inputs: usize,
    #[serde(default)]
    max_tree_depth: usize,
    #[serde(default)]
    max_tree_edges: usize,
    #[serde(default)]
    checkpoints: Option<Kept>,
    #[serde(default)]
    parallelism: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Steps {
    steps: u64,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Kept {
    Every(String),
    At(Vec<String>),
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Step {
    Index,
    Reindex(Reindex),
    Save,
    Stage(Staging),
    Load,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Staging {
    commit: bool,
}

#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reindex {
    #[serde(default)]
    change: Vec<InputSpec>,
    #[serde(default)]
    remove: Vec<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Expects {
    One(Box<Expect>),
    Each(Vec<Expect>),
}

#[derive(Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    load_error: Option<LoadError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    changed: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    removed: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rows: Option<Vec<RowOut>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    edges: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    edges_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trees: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trees_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log_only: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log: Option<Vec<LogStep>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log_contains: Option<Vec<LogStep>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoints: Option<Vec<CheckpointOut>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kills: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cuts: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    counters: Option<BTreeMap<String, BTreeMap<String, Bound>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fires: Option<BTreeMap<String, u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocks_added: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blocks_removed: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    index_changed: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RowOut {
    shape: String,
    at: String,
    values: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointOut {
    at: String,
    group_edges: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
enum Bound {
    Exact(u64),
    AtMost(String),
}

impl Bound {
    fn holds(&self, n: u64) -> bool {
        match self {
            Bound::Exact(want) => *want == n,
            Bound::AtMost(text) => {
                let max: u64 = text
                    .strip_prefix("<=")
                    .and_then(|m| m.trim().parse().ok())
                    .unwrap_or_else(|| panic!("a bound is a number or `<= n`, not {text}"));
                n <= max
            }
        }
    }
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LoadError {
    code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    line: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    column: Option<u32>,
}

impl From<tree_vm::Error> for LoadError {
    fn from(e: tree_vm::Error) -> Self {
        Self {
            code: e.code.to_owned(),
            line: e.span.map(|s| s.line),
            column: e.span.map(|s| s.column),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LogStep {
    machine: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    of: String,
    to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    at: Option<usize>,
}

fn log_steps(log: &[Transition]) -> Vec<LogStep> {
    let mut state: BTreeMap<(&str, &str), &str> = BTreeMap::new();
    log.iter()
        .map(|t| {
            let before = state.insert((t.machine, &t.of), t.to).unwrap_or("");
            assert!(
                t.from.is_empty() || before == t.from,
                "{t}: the machine was in {before:?}"
            );
            LogStep {
                machine: t.machine.to_owned(),
                of: t.of.clone(),
                to: t.to.to_owned(),
                at: t.at,
            }
        })
        .collect()
}

#[derive(Clone, PartialEq, Debug)]
struct Actual {
    load_error: Option<LoadError>,
    changed: Vec<String>,
    removed: Vec<String>,
    rows: Vec<RowOut>,
    edges: Vec<String>,
    tags: Vec<String>,
    trees: Vec<String>,
    log: Vec<LogStep>,
    checkpoints: Vec<CheckpointOut>,
    kills: Vec<String>,
    cuts: Vec<String>,
    counters: BTreeMap<String, BTreeMap<String, u64>>,
    fires: BTreeMap<String, u64>,
    blocks_added: usize,
    blocks_removed: usize,
    index_changed: bool,
}

struct Dir(std::path::PathBuf);

impl Dir {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("testkit-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn snapshot(&self) -> std::path::PathBuf {
        self.0.join("graph.bin")
    }

    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        let mut out = BTreeMap::new();
        let mut stack = vec![self.0.clone()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap().flatten() {
                let path = entry.path();
                match path.is_dir() {
                    true => stack.push(path),
                    false => {
                        let name = path.strip_prefix(&self.0).unwrap().display().to_string();
                        out.insert(name, std::fs::read(&path).unwrap());
                    }
                }
            }
        }
        out
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn run(path: &str) {
    let text = std::fs::read_to_string(path).unwrap();
    let case: Case = serde_saphyr::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}"));
    if let Some(dir) = std::env::var_os("KIT_IR_DUMP") {
        let dump = build_engine(&case, config(&case, false), None)
            .map_or_else(|e| e.message, |e| e.ir_dump());
        let name = path.trim_start_matches("./").replace('/', "_");
        std::fs::write(std::path::Path::new(&dir).join(name), dump).unwrap();
    }
    let steps = match case.steps.is_empty() {
        true => vec![Step::Index],
        false => case.steps.clone(),
    };
    let wide = case.config.parallelism.unwrap_or(4);
    let one = pooled(1, || drive(&case, &steps, false));
    let many = pooled(wide, || drive(&case, &steps, false));
    assert!(
        one == many,
        "{path}: parallelism 1 and {wide} differ:\n{}",
        diff(&format!("{one:#?}"), &format!("{many:#?}"))
    );
    if has_groups(&case) {
        pooled(wide, || resumes(&case, &steps, &one));
    }
    let expects = match &case.expect {
        Expects::One(e) => vec![(**e).clone()],
        Expects::Each(each) => each.clone(),
    };
    assert_eq!(
        expects.len(),
        one.len(),
        "{path}: {} steps ran and expect has {} entries",
        one.len(),
        expects.len()
    );
    if std::env::var_os("KIT_BLESS").is_some() {
        let lone = expects.len() == 1;
        let blessed: Vec<Expect> = expects
            .iter()
            .zip(&one)
            .map(|(e, a)| bless(e, a, lone))
            .collect();
        if blessed != expects {
            write_expect(path, &text, &blessed);
        }
        return;
    }
    for (at, (want, got)) in expects.iter().zip(&one).enumerate() {
        check(&format!("{path} ({})", case.name), at, want, got);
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

fn has_groups(case: &Case) -> bool {
    serde_saphyr::from_str::<serde_json::Value>(&case.pipeline)
        .is_ok_and(|p| p["groups"].as_array().is_some_and(|g| !g.is_empty()))
}

fn config(case: &Case, keep_every: bool) -> Config {
    let mut config = Config::UNLIMITED;
    for (name, budget) in &case.config.budgets {
        config = config.budget(name, Axis::Steps, budget.steps);
    }
    config.max_inputs = case.config.max_inputs;
    config.max_tree_depth = case.config.max_tree_depth;
    config.max_tree_edges = case.config.max_tree_edges;
    config.log = true;
    match (keep_every, &case.config.checkpoints) {
        (true, _) => Config {
            checkpoints: Keep::Every,
            ..config
        },
        (false, None) => config,
        (false, Some(Kept::Every(every))) => {
            assert_eq!(
                every, "every",
                "checkpoints is `every` or a list of group@pass"
            );
            Config {
                checkpoints: Keep::Every,
                ..config
            }
        }
        (false, Some(Kept::At(at))) => Config {
            checkpoints: Keep::At(
                at.iter()
                    .map(|text| {
                        let (group, pass) = text
                            .split_once('@')
                            .unwrap_or_else(|| panic!("a checkpoint is group@pass, not {text}"));
                        Position {
                            group: group.to_string(),
                            pass: pass.parse().unwrap(),
                        }
                    })
                    .collect(),
            ),
            ..config
        },
    }
}

fn leak(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
}

fn build_engine(
    case: &Case,
    config: Config,
    snapshot: Option<&DirStore>,
) -> Result<Engine, tree_vm::Error> {
    let modules: Vec<(&'static str, &'static str)> = case
        .modules
        .iter()
        .map(|(path, text)| (leak(path.clone()), leak(text.clone())))
        .collect();
    let frontend = Inline {
        scopes: case
            .scopes
            .iter()
            .map(|scope| leak(scope.clone()))
            .collect(),
        whole: case
            .whole
            .iter()
            .map(|(set, tree)| (leak(set.clone()), tree.clone()))
            .collect(),
    };
    let mut builder = Engine::builder()
        .rules(
            leak(case.pipeline.clone()),
            Box::leak(modules.into_boxed_slice()),
        )
        .frontend(frontend)
        .module::<Core>()
        .module::<Text>()
        .module::<crate::rows::Rows>()
        .config(config);
    if let Some(store) = snapshot {
        builder = builder
            .snapshot(store)
            .map_err(|e| tree_vm::Error::new("snapshot", e.to_string()))?;
    }
    builder.build()
}

type Inputs = Vec<(String, String)>;

fn expanded(specs: &[InputSpec]) -> Inputs {
    specs
        .iter()
        .flat_map(|spec| {
            let text = text_of(spec);
            let labels: Vec<String> = match spec.copies {
                Some(n) => (0..n).map(|i| format!("{}{i}", spec.label)).collect(),
                None => vec![spec.label.clone()],
            };
            labels.into_iter().map(move |l| (l, text.clone()))
        })
        .collect()
}

fn text_of(input: &InputSpec) -> String {
    serde_json::to_string(&Content {
        tree: input.tree.clone(),
        generate: input.generate.clone(),
    })
    .unwrap()
}

struct Driven {
    engine: Engine,
    session: Session,
    group: Option<Report>,
}

fn drive(case: &Case, steps: &[Step], keep_every: bool) -> Vec<Actual> {
    drive_with(case, steps, keep_every, |_| {})
}

fn drive_with(
    case: &Case,
    steps: &[Step],
    keep_every: bool,
    mut each: impl FnMut(&Driven),
) -> Vec<Actual> {
    let engine = match build_engine(case, config(case, keep_every), None) {
        Ok(engine) => engine,
        Err(error) => {
            let mut actual = empty();
            actual.load_error = Some(LoadError::from(error));
            return vec![actual];
        }
    };
    let mut inputs: Inputs = expanded(&case.inputs);
    let mut driven = Driven {
        engine,
        session: Session::default(),
        group: None,
    };
    let dir = Dir::new();
    let path = dir.snapshot();
    let mut out = Vec::new();
    for step in steps {
        let mut actual = empty();
        let before = dir.files();
        driven.group = None;
        match step {
            Step::Index => index(&mut driven, &inputs, &mut actual),
            Step::Reindex(change) => {
                for (label, text) in expanded(&change.change) {
                    match inputs.iter_mut().find(|(l, _)| *l == label) {
                        Some(held) => held.1 = text,
                        None => inputs.push((label, text)),
                    }
                }
                inputs.retain(|(l, _)| !change.remove.contains(l));
                index(&mut driven, &inputs, &mut actual);
            }
            Step::Save => {
                let pending = driven
                    .session
                    .save(&driven.engine, DirStore::at(&path))
                    .unwrap();
                pending.commit().unwrap();
            }
            Step::Stage(staging) => {
                let pending = driven
                    .session
                    .save(&driven.engine, DirStore::at(&path))
                    .unwrap();
                if staging.commit {
                    pending.commit().unwrap();
                }
            }
            Step::Load => {
                let store = DirStore::at(&path);
                let engine = build_engine(case, config(case, keep_every), Some(&store)).unwrap();
                driven.session = engine.open(&store).unwrap();
                driven.engine = engine;
                driven.group = None;
            }
        }
        let after = dir.files();
        let blocks = |files: &BTreeMap<String, Vec<u8>>| -> std::collections::BTreeSet<String> {
            files.keys().filter(|k| k.contains('/')).cloned().collect()
        };
        let (was, now) = (blocks(&before), blocks(&after));
        actual.blocks_added = now.difference(&was).count();
        actual.blocks_removed = was.difference(&now).count();
        actual.index_changed = before.get("graph.bin") != after.get("graph.bin");
        render(&driven.engine, &driven.session, &mut actual);
        each(&driven);
        out.push(actual);
    }
    out
}

fn empty() -> Actual {
    Actual {
        load_error: None,
        changed: Vec::new(),
        removed: Vec::new(),
        rows: Vec::new(),
        edges: Vec::new(),
        tags: Vec::new(),
        trees: Vec::new(),
        log: Vec::new(),
        checkpoints: Vec::new(),
        kills: Vec::new(),
        cuts: Vec::new(),
        counters: BTreeMap::new(),
        fires: BTreeMap::new(),
        blocks_added: 0,
        blocks_removed: 0,
        index_changed: false,
    }
}

fn index(driven: &mut Driven, inputs: &Inputs, actual: &mut Actual) {
    let engine = &driven.engine;
    let entries: Vec<(&str, Fingerprint)> = inputs
        .iter()
        .map(|(label, text)| (label.as_str(), Fingerprint::of(text.as_bytes())))
        .collect();
    let texts = Texts(
        inputs
            .iter()
            .map(|(l, t)| (l.as_str(), t.as_str()))
            .collect(),
    );
    let (session, done) = engine
        .index(
            std::mem::take(&mut driven.session),
            &entries,
            |_| Ok::<_, Stop>(texts),
            &Meter::none(),
        )
        .unwrap_or_else(|killed| panic!("the group-wide phases stopped: {killed}"));
    actual.changed = done.changed.clone();
    actual.removed = done.removed.clone();
    let counters = &done.counters;
    actual.kills.extend(done.kills.iter().map(kill_text));
    actual.cuts.extend(done.cuts.iter().map(cut_text));
    actual.log = log_steps(&done.log);
    actual.counters = counter_text(counters);
    actual.fires = counters.fires.clone();
    actual.checkpoints = done
        .checkpoints
        .iter()
        .map(|c| CheckpointOut {
            at: c
                .at()
                .map_or(String::new(), |at| format!("{}@{}", at.group, at.pass)),
            group_edges: c.group_edges(),
        })
        .collect();
    driven.session = session;
    actual.rows = rows(engine, &driven.session, &done.rows);
    driven.group = Some(done);
}

struct Texts<'a>(BTreeMap<&'a str, &'a str>);

impl Source for Texts<'_> {
    fn about(&self, label: &str) -> Option<About> {
        Some(About {
            bytes: self.0.get(label)?.len() as u64,
            skip: None,
        })
    }

    fn read(&self, label: &str) -> Option<String> {
        self.0.get(label).map(|text| text.to_string())
    }
}

fn counter_text(counters: &Counters) -> BTreeMap<String, BTreeMap<String, u64>> {
    let mut out: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
    for ((_, phase, name), c) in &counters.entries {
        let entry = out.entry(format!("{phase}.{name}")).or_default();
        for (k, n) in [
            ("calls", c.calls),
            ("hits", c.hits),
            ("misses", c.misses),
            ("cycles", c.cycles),
        ] {
            *entry.entry(k.to_string()).or_default() += n;
        }
    }
    out
}

fn kill_text(k: &Stop) -> String {
    k.to_string()
}

fn cut_text(c: &Stop) -> String {
    c.to_string()
}

fn address(at: Node) -> String {
    let mut path = Vec::new();
    let mut node = at;
    while let Some(parent) = node.parent() {
        let k = parent
            .children()
            .position(|c| c.key() == node.key())
            .unwrap();
        path.push(k.to_string());
        node = parent;
    }
    path.reverse();
    let label = match at.mount() {
        Some(pos) => format!("{}#{pos}", at.label()),
        None => at.label().to_string(),
    };
    match path.is_empty() {
        true => label,
        false => format!("{label}/{}", path.join(".")),
    }
}

fn value(engine: &Engine, session: &Session, v: Option<Val>) -> String {
    let vocab = engine.vocab();
    match v {
        None => "~".into(),
        Some(Val::Sym(s)) => vocab.text(s).to_string(),
        Some(Val::Node(l) | Val::Type(l)) => {
            let node = session.resolve(l);
            let at = address(node);
            match node.sym() {
                0 => at,
                sym => format!("{at} {:?}", vocab.text(sym)),
            }
        }
        Some(Val::Bool(b)) => b.to_string(),
        Some(Val::Kind(k)) => format!("kind {}", vocab.kind_name(k)),
        Some(Val::List(id)) => {
            let items: Vec<String> = vocab
                .list(id)
                .iter()
                .map(|&v| value(engine, session, Some(v)))
                .collect();
            format!("[{}]", items.join(", "))
        }
        Some(Val::Opaque) => "opaque".into(),
        Some(Val::Pair(k, at)) => format!("{:?} -> {at:?}", vocab.text(k)),
    }
}

fn rows(engine: &Engine, session: &Session, rows: &[Row]) -> Vec<RowOut> {
    rows.iter()
        .map(|row| RowOut {
            shape: engine.row_shapes()[row.shape()].name.clone(),
            at: address(session.resolve(row.at)),
            values: row
                .values
                .iter()
                .map(|&v| value(engine, session, v))
                .collect(),
        })
        .collect()
}

fn render(engine: &Engine, session: &Session, actual: &mut Actual) {
    let vocab = engine.vocab();
    let mut edges: Vec<String> = session
        .links()
        .map(|link| {
            let attrs: Vec<String> = link
                .attrs(vocab)
                .into_iter()
                .map(|(name, attr)| match attr {
                    Attr::Node(node) => format!("{name}={}", address(node)),
                    Attr::Sym(v) => format!("{name}={}", vocab.text(v)),
                })
                .collect();
            let attrs = match attrs.is_empty() {
                true => String::new(),
                false => format!(" {}", attrs.join(" ")),
            };
            format!(
                "{} {} -> {}{attrs}",
                address(link.from),
                vocab.edge_name(link.kind),
                address(link.to)
            )
        })
        .collect();
    edges.sort();
    actual.edges = edges;
    let mut tags = Vec::new();
    let mut shapes = Vec::new();
    for root in session.roots() {
        for c in root.subtree() {
            let at = address(c);
            for (key, val) in c.tags() {
                tags.push(format!("{at} #{}={}", vocab.text(key), vocab.text(val)));
            }
        }
        shapes.push(format!("{} {}", address(root), shape(root, vocab)));
    }
    tags.sort();
    actual.tags = tags;
    actual.trees = shapes;
}

fn shape(at: Node, vocab: Vocab<'_>) -> String {
    let mut out = match at.named() {
        true => vocab.kind_name(at.kind()).to_string(),
        false => format!("{:?}", vocab.kind_name(at.kind())),
    };
    if at.sym() != 0 {
        out.push_str(&format!(" {:?}", vocab.text(at.sym())));
    }
    let kids: Vec<String> = at.children().map(|c| shape(c, vocab)).collect();
    if kids.is_empty() {
        return format!("({out})");
    }
    format!("({out} {})", kids.join(" "))
}

fn resumes(case: &Case, steps: &[Step], straight: &[Actual]) {
    let (mut at, mut resumed) = (0, 0);
    drive_with(case, steps, true, |driven| {
        let Some(done) = &driven.group else {
            at += 1;
            return;
        };
        let want = &straight[at];
        for kept in &done.checkpoints {
            let bytes = kept.to_bytes().unwrap();
            let checkpoint = tree_vm::Snapshot::from_bytes(&bytes).unwrap();
            let at = checkpoint.at().expect("a checkpoint is paused").clone();
            let name = format!("{}@{}", at.group, at.pass);
            let (session, resumed) = checkpoint.run(&driven.engine, &Meter::none()).unwrap();
            let mut got = empty();
            render(&driven.engine, &session, &mut got);
            got.rows = rows(&driven.engine, &session, &resumed.rows);
            assert_eq!(got.rows, want.rows, "resume from {name}: rows");
            assert_eq!(got.edges, want.edges, "resume from {name}: edges");
            assert_eq!(got.tags, want.tags, "resume from {name}: tags");
            let log = log_steps(&resumed.log);
            let is_pass = |l: &LogStep| {
                l.machine == "group" && l.of == at.group && l.to == "pass" && l.at == Some(at.pass)
            };
            let tail = log
                .iter()
                .position(is_pass)
                .unwrap_or_else(|| panic!("resume from {name}: no pass {}", at.pass));
            let from = want
                .log
                .iter()
                .position(is_pass)
                .unwrap_or_else(|| panic!("straight run has no pass {}", at.pass));
            assert_eq!(
                &log[tail + 1..],
                &want.log[from + 1..],
                "resume from {name}: log"
            );
        }
        resumed += done.checkpoints.len();
        at += 1;
    });
    assert!(
        resumed > 0 || straight[0].load_error.is_some(),
        "a run with a group keeps a checkpoint"
    );
}

fn bless(want: &Expect, got: &Actual, lone: bool) -> Expect {
    let any = lone && *want == Expect::default();
    let keep = |set: bool| set || any;
    let mut e = Expect::default();
    if got.load_error.is_some() {
        e.load_error = got.load_error.clone();
        return e;
    }
    if want.changed.is_some() {
        e.changed = Some(got.changed.clone());
    }
    if want.removed.is_some() {
        e.removed = Some(got.removed.clone());
    }
    if keep(want.rows.is_some()) {
        e.rows = Some(got.rows.clone());
    }
    if keep(want.edges.is_some()) {
        e.edges = Some(got.edges.clone());
    }
    if want.edges_count.is_some() {
        e.edges_count = Some(got.edges.len());
    }
    if want.tags.is_some() {
        e.tags = Some(got.tags.clone());
    }
    if want.trees.is_some() {
        e.trees = Some(got.trees.clone());
    }
    if want.trees_count.is_some() {
        e.trees_count = Some(got.trees.len());
    }
    e.log_only = want.log_only.clone();
    if want.log.is_some() {
        e.log = Some(filtered(&got.log, want.log_only.as_deref()));
    }
    e.log_contains = want.log_contains.clone();
    if want.checkpoints.is_some() {
        e.checkpoints = Some(got.checkpoints.clone());
    }
    if keep(want.kills.is_some()) {
        e.kills = Some(got.kills.clone());
    }
    if keep(want.cuts.is_some()) {
        e.cuts = Some(got.cuts.clone());
    }
    if let Some(want) = &want.counters {
        e.counters = Some(
            want.iter()
                .map(|(name, keys)| {
                    let have = got.counters.get(name).cloned().unwrap_or_default();
                    let keys = keys
                        .iter()
                        .map(|(k, b)| match b {
                            Bound::Exact(_) => {
                                (k.clone(), Bound::Exact(have.get(k).copied().unwrap_or(0)))
                            }
                            bound => (k.clone(), bound.clone()),
                        })
                        .collect();
                    (name.clone(), keys)
                })
                .collect(),
        );
    }
    if want.fires.is_some() {
        e.fires = Some(got.fires.clone());
    }
    if want.blocks_added.is_some() {
        e.blocks_added = Some(got.blocks_added);
    }
    if want.blocks_removed.is_some() {
        e.blocks_removed = Some(got.blocks_removed);
    }
    if want.index_changed.is_some() {
        e.index_changed = Some(got.index_changed);
    }
    e
}

fn filtered(log: &[LogStep], only: Option<&[String]>) -> Vec<LogStep> {
    log.iter()
        .filter(|step| only.is_none_or(|machines| machines.contains(&step.machine)))
        .cloned()
        .collect()
}

fn write_expect(path: &str, text: &str, blessed: &[Expect]) {
    let at = text
        .find("\nexpect:")
        .unwrap_or_else(|| panic!("{path}: expect must be the last key"));
    let body = match blessed {
        [one] => serde_saphyr::to_string(one).unwrap(),
        many => serde_saphyr::to_string(&many).unwrap(),
    };
    let indented: String = body.lines().map(|l| format!("  {l}\n")).collect();
    std::fs::write(path, format!("{}\nexpect:\n{indented}", &text[..at])).unwrap();
}

fn check(path: &str, at: usize, want: &Expect, got: &Actual) {
    let fail = |what: &str, want: String, got: String| {
        panic!("{path}: step {at}: {what} differs:\n{}", diff(&want, &got));
    };
    let show = |v: &dyn std::fmt::Debug| format!("{v:#?}");
    if want.load_error != got.load_error {
        fail("load_error", show(&want.load_error), show(&got.load_error));
    }
    macro_rules! same {
        ($field:ident) => {
            if let Some(w) = &want.$field {
                if *w != got.$field {
                    fail(stringify!($field), show(w), show(&got.$field));
                }
            }
        };
    }
    same!(changed);
    same!(removed);
    same!(rows);
    same!(edges);
    same!(tags);
    same!(trees);
    same!(checkpoints);
    same!(kills);
    same!(cuts);
    same!(fires);
    if let Some(n) = want.trees_count
        && n != got.trees.len()
    {
        fail("trees_count", n.to_string(), got.trees.len().to_string());
    }
    if let Some(n) = want.edges_count
        && n != got.edges.len()
    {
        fail("edges_count", n.to_string(), got.edges.len().to_string());
    }
    same!(blocks_added);
    same!(blocks_removed);
    same!(index_changed);
    let log = filtered(&got.log, want.log_only.as_deref());
    if let Some(w) = &want.log
        && *w != log
    {
        fail("log", show(w), show(&log));
    }
    if let Some(w) = &want.log_contains {
        let mut lines = log.iter();
        for line in w {
            if !lines.any(|l| l == line) {
                fail("log_contains", show(w), show(&log));
            }
        }
    }
    if let Some(w) = &want.counters {
        for (name, keys) in w {
            let have = got.counters.get(name).cloned().unwrap_or_default();
            for (key, bound) in keys {
                let n = have.get(key).copied().unwrap_or(0);
                if !bound.holds(n) {
                    fail(
                        &format!("counters {name}.{key}"),
                        format!("{bound:?}"),
                        n.to_string(),
                    );
                }
            }
        }
    }
}

fn diff(want: &str, got: &str) -> String {
    let (w, g): (Vec<&str>, Vec<&str>) = (want.lines().collect(), got.lines().collect());
    let mut out = String::new();
    for i in 0..w.len().max(g.len()) {
        match (w.get(i), g.get(i)) {
            (Some(a), Some(b)) if a == b => out.push_str(&format!("  {a}\n")),
            (a, b) => {
                if let Some(a) = a {
                    out.push_str(&format!("- {a}\n"));
                }
                if let Some(b) = b {
                    out.push_str(&format!("+ {b}\n"));
                }
            }
        }
    }
    out
}
