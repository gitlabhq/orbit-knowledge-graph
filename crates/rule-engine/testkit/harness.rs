use std::collections::BTreeMap;
use std::io;
use std::sync::Mutex;

use rayon::prelude::*;
use rule_engine::modules::{core::Core, text::Text};
use rule_engine::sentinel::{Budget, Cut, Killed, Sentinel};
use rule_engine::session::{self, Fingerprint, Opened, Session, Store};
use rule_engine::tree::{Cursor, Tree};
use rule_engine::{
    Checkpoint, Config, Counters, Engine, GroupRun, Id, Input, Keep, Loc, PipelineSource, Position,
    Row, Transition, Val,
};
use serde::{Deserialize, Serialize};

use crate::inline::{Content, Generate, Inline, Spec, Whole};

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
    Load,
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
    load_error: Option<String>,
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
    log_only: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log_contains: Option<Vec<String>>,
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
    blocks_written: Option<usize>,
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

#[derive(Clone, PartialEq, Debug)]
struct Actual {
    load_error: Option<String>,
    changed: Vec<String>,
    removed: Vec<String>,
    rows: Vec<RowOut>,
    edges: Vec<String>,
    tags: Vec<String>,
    trees: Vec<String>,
    log: Vec<String>,
    checkpoints: Vec<CheckpointOut>,
    kills: Vec<String>,
    cuts: Vec<String>,
    counters: BTreeMap<String, BTreeMap<String, u64>>,
    fires: BTreeMap<String, u64>,
    blocks_written: usize,
}

#[derive(Default)]
struct Memory(Mutex<BTreeMap<String, Vec<u8>>>);

impl Store for Memory {
    fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        self.0
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, name.to_string()))
    }

    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        self.0
            .lock()
            .unwrap()
            .insert(name.to_string(), bytes.to_vec());
        Ok(())
    }

    fn has(&self, name: &str) -> bool {
        self.0.lock().unwrap().contains_key(name)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.0.lock().unwrap().remove(name);
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut map = self.0.lock().unwrap();
        let bytes = map.remove(from).unwrap();
        map.insert(to.to_string(), bytes);
        Ok(())
    }

    fn blocks(&self) -> io::Result<Vec<String>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(session::BLOCK))
            .cloned()
            .collect())
    }
}

pub fn run(path: &str) {
    let text = std::fs::read_to_string(path).unwrap();
    let case: Case = serde_saphyr::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}"));
    let steps = match case.steps.is_empty() {
        true => vec![Step::Index],
        false => case.steps.clone(),
    };
    let wide = case.config.parallelism.unwrap_or(4);
    let one = pooled(1, || drive(&case, &steps, None));
    let many = pooled(wide, || drive(&case, &steps, None));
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
        let blessed: Vec<Expect> = expects.iter().zip(&one).map(|(e, a)| bless(e, a)).collect();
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
        .build()
        .unwrap()
        .install(f)
}

fn has_groups(case: &Case) -> bool {
    serde_saphyr::from_str::<rule_engine::spec::Pipeline>(&case.pipeline)
        .is_ok_and(|p| !p.groups.is_empty())
}

fn config(case: &Case, keep: Option<Keep>) -> Config {
    let mut config = Config::UNLIMITED;
    for (name, budget) in &case.config.budgets {
        config
            .budgets
            .insert(name.clone(), Budget::Steps(budget.steps));
    }
    config.max_inputs = case.config.max_inputs;
    config.max_tree_depth = case.config.max_tree_depth;
    config.max_tree_edges = case.config.max_tree_edges;
    config.log = true;
    config.checkpoints = keep.unwrap_or_else(|| match &case.config.checkpoints {
        None => Keep::None,
        Some(Kept::Every(every)) => {
            assert_eq!(
                every, "every",
                "checkpoints is `every` or a list of group@pass"
            );
            Keep::Every
        }
        Some(Kept::At(at)) => Keep::At(at.iter().map(|s| position(s)).collect()),
    });
    config
}

fn position(text: &str) -> Position {
    let (group, pass) = text
        .split_once('@')
        .unwrap_or_else(|| panic!("a checkpoint is group@pass, not {text}"));
    Position {
        group: group.to_string(),
        pass: pass.parse().unwrap(),
    }
}

fn leak(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
}

fn build_engine(
    case: &Case,
    config: Config,
    symbols: Option<rule_engine::intern::Symbols>,
) -> Result<Engine, String> {
    let modules: Vec<(&'static str, &'static str)> = case
        .modules
        .iter()
        .map(|(path, text)| (leak(path.clone()), leak(text.clone())))
        .collect();
    let rules = PipelineSource {
        pipeline: leak(case.pipeline.clone()),
        modules: Box::leak(modules.into_boxed_slice()),
    };
    let mut builder = Engine::builder().rules(rules);
    for scope in &case.scopes {
        let scope: &'static str = leak(scope.clone());
        let source = Inline {
            scope: Some(scope.to_string()),
        };
        builder = builder.source(Box::new(source), Some(scope));
    }
    let mut builder = builder
        .source(Box::new(Inline { scope: None }), None)
        .module::<Core>()
        .module::<Text>()
        .module::<crate::rows::Rows>()
        .config(config);
    for (set, tree) in &case.whole {
        builder = builder.source(
            Box::new(Whole {
                set: set.clone(),
                tree: tree.clone(),
            }),
            None,
        );
    }
    if let Some(symbols) = symbols {
        builder = builder.symbols(symbols);
    }
    builder.build().map_err(|e| e.0)
}

type Inputs = Vec<(String, String)>;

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
    whole: Vec<Vec<Tree>>,
    group: Option<GroupRun>,
}

fn drive(case: &Case, steps: &[Step], keep: Option<Keep>) -> Vec<Actual> {
    drive_with(case, steps, keep, |_| {})
}

fn drive_with(
    case: &Case,
    steps: &[Step],
    keep: Option<Keep>,
    mut each: impl FnMut(&Driven),
) -> Vec<Actual> {
    let engine = match build_engine(case, config(case, keep.clone()), None) {
        Ok(engine) => engine,
        Err(error) => {
            let mut actual = empty();
            actual.load_error = Some(error);
            return vec![actual];
        }
    };
    let mut inputs: Inputs = case
        .inputs
        .iter()
        .map(|i| (i.label.clone(), text_of(i)))
        .collect();
    let mut driven = Driven {
        engine,
        session: Session::default(),
        whole: Vec::new(),
        group: None,
    };
    let store = Memory::default();
    let mut out = Vec::new();
    for step in steps {
        let mut actual = empty();
        match step {
            Step::Index => index(&mut driven, &inputs, &mut actual),
            Step::Reindex(change) => {
                for input in &change.change {
                    let text = text_of(input);
                    match inputs.iter_mut().find(|(l, _)| *l == input.label) {
                        Some(held) => held.1 = text,
                        None => inputs.push((input.label.clone(), text)),
                    }
                }
                inputs.retain(|(l, _)| !change.remove.contains(l));
                index(&mut driven, &inputs, &mut actual);
            }
            Step::Save => {
                let before = store.blocks().unwrap().len();
                driven
                    .session
                    .write(&driven.engine, &store, "index", "index", None, b"")
                    .unwrap();
                actual.blocks_written = store.blocks().unwrap().len() - before;
            }
            Step::Load => {
                let opened = Opened::open(&store, "index").unwrap();
                let engine =
                    build_engine(case, config(case, keep.clone()), Some(opened.symbols)).unwrap();
                let opened = Opened::open(&store, "index").unwrap();
                driven.session = opened.read(&store, &engine).unwrap();
                driven.engine = engine;
                driven.group = None;
            }
        }
        render(&driven.engine, &driven.session, &driven.whole, &mut actual);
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
        blocks_written: 0,
    }
}

fn index(driven: &mut Driven, inputs: &Inputs, actual: &mut Actual) {
    let engine = &driven.engine;
    let entries: Vec<(&str, Fingerprint)> = inputs
        .iter()
        .map(|(label, text)| (label.as_str(), session::fingerprint(text.as_bytes())))
        .collect();
    let mut reindex = std::mem::take(&mut driven.session).diff(&entries);
    actual.changed = reindex.changed().to_vec();
    actual.removed = reindex.removed().to_vec();
    let run = Sentinel::disabled();
    let texts: BTreeMap<&str, &str> = inputs
        .iter()
        .map(|(l, t)| (l.as_str(), t.as_str()))
        .collect();
    let built: Vec<_> = reindex
        .changed()
        .par_iter()
        .map(|label| {
            let input = Input {
                label,
                text: Some(texts[label.as_str()]),
            };
            let (tree, cut) = engine.build_input(input, &run)?;
            engine.run_tree(tree, &run).map(|ran| (ran, cut))
        })
        .collect();
    let mut counters = Counters::default();
    let mut log: Vec<Transition> = Vec::new();
    let changed = reindex.changed().to_vec();
    for (label, built) in changed.iter().zip(built) {
        match built {
            Ok((ran, cut)) => {
                log.extend(ran.log);
                counters.add(&ran.counters);
                actual
                    .cuts
                    .extend(cut.iter().chain(&ran.cuts).map(cut_text));
                reindex.push(label, ran.trees, ran.edges);
            }
            Err(killed) => actual.kills.push(kill_text(&killed)),
        }
    }
    let (grouped, done) = engine
        .run_group(reindex, &[], &run)
        .unwrap_or_else(|killed| panic!("the group-wide phases stopped: {killed}"));
    log.extend(done.log.iter().cloned());
    counters.add(&done.counters);
    actual.kills.extend(done.skipped.iter().map(kill_text));
    actual.cuts.extend(done.cuts.iter().map(cut_text));
    actual.log = log.iter().map(Transition::to_string).collect();
    actual.counters = counter_text(engine, &counters);
    actual.fires = counters.fires.clone();
    actual.checkpoints = done
        .checkpoints
        .iter()
        .map(|c| CheckpointOut {
            at: format!("{}@{}", c.at.group, c.at.pass),
            group_edges: c.group_edges(),
        })
        .collect();
    driven.session = grouped.indexed();
    driven.whole = done.sets.clone();
    actual.rows = rows(engine, &driven.session, &done.sets, &done.rows);
    driven.group = Some(done);
}

fn counter_text(engine: &Engine, counters: &Counters) -> BTreeMap<String, BTreeMap<String, u64>> {
    let mut out: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
    for (id, c) in counters.entries.iter().enumerate() {
        if c.calls + c.hits + c.misses + c.cycles == 0 {
            continue;
        }
        let entry = out
            .entry(engine.name(Id::new(id as u32)).to_string())
            .or_default();
        for (key, n) in [
            ("calls", c.calls),
            ("hits", c.hits),
            ("misses", c.misses),
            ("cycles", c.cycles),
        ] {
            *entry.entry(key.to_string()).or_default() += n;
        }
    }
    out
}

fn kill_text(k: &Killed) -> String {
    k.to_string()
}

fn cut_text(c: &Cut) -> String {
    c.to_string()
}

fn all_trees<'a>(engine: &Engine, session: &'a Session, whole: &'a [Vec<Tree>]) -> Vec<&'a Tree> {
    let input = engine.symbols.input_set().index();
    (0..engine.symbols.tree_sets().len())
        .flat_map(|set| match set == input {
            true => session.trees.iter().collect::<Vec<_>>(),
            false => whole
                .get(set)
                .map(|t| t.iter().collect())
                .unwrap_or_default(),
        })
        .collect()
}

fn address(trees: &[&Tree], loc: Loc) -> String {
    let Some(tree) = trees.get(loc.ti.index()) else {
        return format!("#{}/{}", loc.ti.get(), loc.node.get());
    };
    let mut path = Vec::new();
    let mut at: Cursor = tree.cursor(loc.node);
    while let Some(parent) = at.parent() {
        let k = parent
            .children()
            .position(|c| c.index() == at.index())
            .unwrap();
        path.push(k.to_string());
        at = parent;
    }
    path.reverse();
    let label = match tree.mount {
        Some(m) => format!("{}#{}", tree.label, m.pos),
        None => tree.label.clone(),
    };
    match path.is_empty() {
        true => label,
        false => format!("{label}/{}", path.join(".")),
    }
}

fn value(engine: &Engine, trees: &[&Tree], v: Option<Val>) -> String {
    match v {
        None => "~".into(),
        Some(Val::Sym(s)) => engine.symbols.syms.resolve(s).to_string(),
        Some(Val::Node(l) | Val::Type(l)) => {
            let at = address(trees, l);
            match trees.get(l.ti.index()).map(|t| t.cursor(l.node).sym()) {
                Some(sym) if sym != 0 => format!("{at} {:?}", engine.symbols.syms.resolve(sym)),
                _ => at,
            }
        }
        Some(Val::Bool(b)) => b.to_string(),
        Some(Val::Kind(k)) => format!("kind {}", engine.symbols.kind_name(k)),
        Some(Val::List(id)) => {
            let items: Vec<String> = engine
                .symbols
                .lists
                .get(id)
                .iter()
                .map(|&v| value(engine, trees, Some(v)))
                .collect();
            format!("[{}]", items.join(", "))
        }
        Some(Val::Opaque) => "opaque".into(),
    }
}

fn rows(engine: &Engine, session: &Session, whole: &[Vec<Tree>], rows: &[Row]) -> Vec<RowOut> {
    let trees = all_trees(engine, session, whole);
    rows.iter()
        .map(|row| RowOut {
            shape: engine.row_shapes()[row.shape.index()].name.clone(),
            at: address(&trees, row.at),
            values: row
                .values
                .iter()
                .map(|&v| value(engine, &trees, v))
                .collect(),
        })
        .collect()
}

fn render(engine: &Engine, session: &Session, whole: &[Vec<Tree>], actual: &mut Actual) {
    let trees = all_trees(engine, session, whole);
    let symbols = &engine.symbols;
    let mut edges: Vec<String> = session
        .edges()
        .map(|e| {
            let kind = symbols.edges.resolve(u32::from(e.kind.0));
            let attrs: Vec<String> = symbols
                .edge_attributes()
                .iter()
                .enumerate()
                .filter_map(|(slot, a)| {
                    let v = e.attr(slot)?;
                    Some(match a.node {
                        true => format!(
                            "{}={}",
                            a.name,
                            address(
                                &trees,
                                Loc {
                                    ti: e.from_tree,
                                    node: Id::new(v)
                                }
                            )
                        ),
                        false => format!("{}={}", a.name, symbols.syms.resolve(v)),
                    })
                })
                .collect();
            let attrs = match attrs.is_empty() {
                true => String::new(),
                false => format!(" {}", attrs.join(" ")),
            };
            format!(
                "{} {} -> {}{attrs}",
                address(&trees, e.from_loc()),
                kind,
                address(&trees, e.to_loc())
            )
        })
        .collect();
    edges.sort();
    actual.edges = edges;
    let mut tags = Vec::new();
    let mut shapes = Vec::new();
    for (ti, tree) in trees.iter().enumerate() {
        for c in tree.root().subtree() {
            let at = address(
                &trees,
                Loc {
                    ti: Id::new(ti as u32),
                    node: c.index(),
                },
            );
            if let Some(list) = tree.tags.get(&c.index()) {
                for tag in list {
                    tags.push(format!(
                        "{at} #{}={}",
                        symbols.syms.resolve(tag.key),
                        symbols.syms.resolve(tag.val)
                    ));
                }
            }
        }
        shapes.push(format!(
            "{} {}",
            address(
                &trees,
                Loc {
                    ti: Id::new(ti as u32),
                    node: tree.root
                }
            ),
            shape(tree.root(), symbols)
        ));
    }
    tags.sort();
    actual.tags = tags;
    actual.trees = shapes;
}

fn shape(at: Cursor, symbols: &rule_engine::intern::Symbols) -> String {
    let mut out = match at.named() {
        true => symbols.kind_name(at.kind()).to_string(),
        false => format!("{:?}", symbols.kind_name(at.kind())),
    };
    if at.sym() != 0 {
        out.push_str(&format!(" {:?}", symbols.syms.resolve(at.sym())));
    }
    let kids: Vec<String> = at.children().map(|c| shape(c, symbols)).collect();
    if kids.is_empty() {
        return format!("({out})");
    }
    format!("({out} {})", kids.join(" "))
}

fn resumes(case: &Case, steps: &[Step], straight: &[Actual]) {
    let (mut at, mut resumed) = (0, 0);
    drive_with(case, steps, Some(Keep::Every), |driven| {
        let Some(done) = &driven.group else {
            at += 1;
            return;
        };
        let want = &straight[at];
        for kept in &done.checkpoints {
            let bytes = kept.to_bytes().unwrap();
            let checkpoint = Checkpoint::from_bytes(&bytes).unwrap();
            let name = format!("{}@{}", checkpoint.at.group, checkpoint.at.pass);
            let (grouped, resumed) = driven
                .engine
                .resume(checkpoint, &Sentinel::disabled())
                .unwrap();
            let session = grouped.indexed();
            let mut got = empty();
            render(&driven.engine, &session, &resumed.sets, &mut got);
            got.rows = rows(&driven.engine, &session, &resumed.sets, &resumed.rows);
            assert_eq!(got.rows, want.rows, "resume from {name}: rows");
            assert_eq!(got.edges, want.edges, "resume from {name}: edges");
            assert_eq!(got.tags, want.tags, "resume from {name}: tags");
            let log: Vec<String> = resumed.log.iter().map(Transition::to_string).collect();
            let pass = format!("group {}: start -> pass @{}", kept.at.group, kept.at.pass);
            let tail = log
                .iter()
                .position(|l| *l == pass)
                .unwrap_or_else(|| panic!("resume from {name}: no {pass}"));
            let marker = format!("-> pass @{}", kept.at.pass);
            let group = format!("group {}:", kept.at.group);
            let from = want
                .log
                .iter()
                .position(|l| l.starts_with(&group) && l.ends_with(&marker))
                .unwrap_or_else(|| panic!("straight run has no pass {}", kept.at.pass));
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

fn bless(want: &Expect, got: &Actual) -> Expect {
    let any = *want == Expect::default();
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
    if want.blocks_written.is_some() {
        e.blocks_written = Some(got.blocks_written);
    }
    e
}

fn filtered(log: &[String], only: Option<&[String]>) -> Vec<String> {
    log.iter()
        .filter(|line| {
            only.is_none_or(|machines| {
                machines
                    .iter()
                    .any(|m| line.split([' ', ':']).next() == Some(m.as_str()))
            })
        })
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
    if let Some(n) = want.edges_count
        && n != got.edges.len()
    {
        fail("edges_count", n.to_string(), got.edges.len().to_string());
    }
    if let Some(n) = want.blocks_written
        && n != got.blocks_written
    {
        fail(
            "blocks_written",
            n.to_string(),
            got.blocks_written.to_string(),
        );
    }
    let log = filtered(&got.log, want.log_only.as_deref());
    if let Some(w) = &want.log
        && *w != log
    {
        fail("log", w.join("\n"), log.join("\n"));
    }
    if let Some(w) = &want.log_contains {
        let mut lines = log.iter();
        for line in w {
            if !lines.any(|l| l == line) {
                fail("log_contains", w.join("\n"), log.join("\n"));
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
