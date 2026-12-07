mod base;
mod core;
mod eval;
mod load;
mod run;
mod std;
mod store;
mod term;
mod tree;

use ::std::path::Path;
use ::std::sync::Arc;

pub use crate::base::{Error, Fingerprint, Loc, Span, Val, Vals, intern, resolve};
pub use crate::core::Core;
pub use crate::eval::{Call, Cx, Module, Native};
pub use crate::std::Std;
pub use crate::store::{Edge, Store};
pub use crate::term::Env;
pub use crate::tree::{EdgeKind, Node, NodeSpec, Tree, Vocabulary};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Axis {
    Fail,
    Time,
    Bytes,
    Steps,
}

#[derive(Clone, Debug)]
pub struct Stop {
    pub reason: String,
    pub name: String,
    pub label: String,
    pub axis: Axis,
    pub spent: u64,
    pub limit: u64,
    pub fatal: bool,
}

impl Stop {
    pub fn new(reason: &str, name: &str, axis: Axis, spent: u64, limit: u64) -> Self {
        Stop {
            reason: reason.into(),
            name: name.into(),
            label: String::new(),
            axis,
            spent,
            limit,
            fatal: true,
        }
    }
    pub fn cut(reason: &str, name: &str, spent: u64, limit: u64) -> Self {
        Stop {
            fatal: false,
            label: reason.into(),
            ..Stop::new(reason, name, Axis::Steps, spent, limit)
        }
    }
}

impl ::std::fmt::Display for Stop {
    fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
        write!(
            f,
            "{} {} ({}/{})",
            self.reason, self.name, self.spent, self.limit
        )
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub threads: usize,
    pub stack_bytes: usize,
    pub max_tree_depth: usize,
    pub max_inputs: usize,
    pub max_set_input_bytes: u64,
    pub max_tree_edges: usize,
    pub budgets: Vec<(String, u64)>,
}

impl Config {
    pub const UNLIMITED: Config = Config {
        threads: 0,
        stack_bytes: 0,
        max_tree_depth: 0,
        max_inputs: 0,
        max_set_input_bytes: 0,
        max_tree_edges: 0,
        budgets: Vec::new(),
    };
    pub fn budget(mut self, name: &str, ms: u64) -> Self {
        self.budgets.push((name.into(), ms));
        self
    }
}

impl Default for Config {
    fn default() -> Self {
        Config::UNLIMITED
    }
}

#[derive(Clone, Default)]
pub struct Meter {
    cancel: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl Meter {
    pub fn none() -> Self {
        Meter::default()
    }
    pub fn cancel(self, f: Arc<dyn Fn() -> bool + Send + Sync>) -> Self {
        Meter { cancel: Some(f) }
    }
    pub fn spend(&self) -> Result<(), Stop> {
        match &self.cancel {
            Some(f) if f() => Err(Stop::new("cancelled", "", Axis::Fail, 0, 0)),
            _ => Ok(()),
        }
    }
}

pub enum Event<'a> {
    Phase(&'a str),
    Killed(&'a Stop),
}

pub trait Observer: Send + Sync {
    fn on(&self, group: &str, e: Event<'_>);
}

impl Observer for () {
    fn on(&self, _: &str, _: Event<'_>) {}
}

#[derive(Clone, Copy, Debug)]
pub enum Content<'a> {
    Text(&'a str),
    Unread,
    Skipped(&'a str),
}

impl<'a> Content<'a> {
    pub fn text(&self) -> Option<&'a str> {
        match self {
            Content::Text(t) => Some(t),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Input<'a> {
    pub name: &'a str,
    pub grammar: Option<&'a str>,
    pub print: Fingerprint,
    pub bytes: u64,
    pub content: Content<'a>,
}

pub type Source<'a> = dyn Fn(&str) -> Option<Vec<u8>> + 'a;

pub trait Frontend: Send + Sync {
    fn load(&mut self, set: &str, settings: &dyn Fn(&str) -> Vec<Vec<String>>)
    -> Result<(), Error>;
    fn kinds(&self) -> Vec<String>;
    fn joins(&self, set: &str, name: &str) -> bool;
    fn build(
        &self,
        grammar: &str,
        inputs: &[Input<'_>],
        vocab: &Vocabulary,
        config: &Config,
        limits: &Meter,
    ) -> Result<(Tree, Option<Stop>), Stop>;
}

#[derive(Clone, Debug)]
pub enum Pattern {
    Tail(String),
    Is(String),
    Starts(String),
    Ends(String),
}

#[derive(Clone, Debug)]
pub struct Route {
    pub name: String,
    pub reads: Vec<String>,
    pub embeds: Vec<String>,
    pub sees: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct Rule {
    pub route: String,
    pub any: Vec<Pattern>,
    pub except: Vec<Pattern>,
}

#[derive(Clone, Debug)]
pub struct WholeSet {
    pub name: String,
    pub of: String,
    pub scopes: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct Routing {
    pub routes: Vec<Route>,
    pub rules: Vec<Rule>,
    pub sets: Vec<WholeSet>,
    pub enabled: Vec<String>,
}

impl Pattern {
    fn hit(&self, path: &str) -> bool {
        let base = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
        let base = base.as_str();
        match self {
            Pattern::Tail(e) => base.rsplit_once('.').is_some_and(|(_, x)| x == e),
            Pattern::Is(s) => base == s,
            Pattern::Starts(s) => base.starts_with(s.as_str()),
            Pattern::Ends(s) => base.ends_with(s.as_str()),
        }
    }
}

impl Routing {
    pub fn route(&self, path: &str) -> Option<&str> {
        self.rules
            .iter()
            .filter(|r| self.enabled.is_empty() || self.enabled.contains(&r.route))
            .find(|r| r.any.iter().any(|p| p.hit(path)) && !r.except.iter().any(|p| p.hit(path)))
            .map(|r| r.route.as_str())
    }
}

pub struct PipelineSource {
    pub pipeline: &'static str,
    pub modules: &'static [(&'static str, &'static str)],
    pub routing: Routing,
}

#[derive(Default)]
pub struct EngineBuilder {
    frontend: Option<Box<dyn Frontend>>,
    rules: Option<PipelineSource>,
    natives: Vec<(String, Native)>,
    config: Config,
    observer: Option<Arc<dyn Observer>>,
}

impl EngineBuilder {
    pub fn frontend(mut self, f: impl Frontend + 'static) -> Self {
        self.frontend = Some(Box::new(f));
        self
    }
    pub fn rules(mut self, r: PipelineSource) -> Self {
        self.rules = Some(r);
        self
    }
    pub fn module<M: Module>(mut self) -> Self {
        for (n, f) in M::functions() {
            self.natives.push((n.to_owned(), f));
            self.natives.push((format!("{}.{n}", M::NAME), f));
        }
        self
    }
    pub fn config(mut self, c: Config) -> Self {
        self.config = c;
        self
    }
    pub fn observer(mut self, o: Arc<dyn Observer>) -> Self {
        self.observer = Some(o);
        self
    }
    pub fn build(self) -> Result<Engine, Error> {
        let rules = self.rules.ok_or_else(|| Error::new("engine", "no rules"))?;
        let mut frontend = self
            .frontend
            .ok_or_else(|| Error::new("engine", "no frontend"))?;
        let scopes: Vec<(String, Vec<String>)> = rules
            .routing
            .routes
            .iter()
            .map(|r| (r.name.clone(), r.sees.clone()))
            .collect();
        let mut plan = run::plan(rules.pipeline, rules.modules, &self.natives, &scopes)?;
        plan.declared
            .extend(frontend.kinds().iter().map(|k| intern(k)));
        for s in &rules.routing.sets {
            let scope = s
                .scopes
                .first()
                .and_then(|n| plan.scope_names.iter().position(|x| x == n))
                .unwrap_or(0);
            let settings = |n: &str| plan.settings[scope].get(n).cloned().unwrap_or_default();
            frontend.load(&s.name, &settings)?;
        }
        let vocab = Vocabulary {
            edges: plan.program.edges.clone(),
        };
        Ok(Engine {
            plan,
            frontend,
            routing: rules.routing,
            config: self.config,
            observer: self.observer.unwrap_or_else(|| Arc::new(())),
            vocab,
        })
    }
}

pub struct Engine {
    plan: run::Plan,
    frontend: Box<dyn Frontend>,
    routing: Routing,
    config: Config,
    observer: Arc<dyn Observer>,
    vocab: Vocabulary,
}

#[derive(Clone, Debug)]
pub struct Failure {
    pub name: String,
    pub reason: String,
}

#[derive(Clone, Default)]
pub struct Output {
    bytes: Vec<u8>,
}

impl Output {
    pub fn chunks(&self) -> impl Iterator<Item = Result<&[u8], Error>> {
        ::std::iter::once(Ok(self.bytes.as_slice()))
    }
}

#[derive(Clone, Default)]
pub struct Report {
    pub output: Output,
}

#[derive(Clone, Default)]
pub struct Session {
    held: Vec<(String, Fingerprint, Option<String>)>,
    store: Store,
    failures: Vec<Failure>,
}

pub struct Link<'a> {
    pub kind: EdgeKind,
    pub from: Node<'a>,
    pub to: Node<'a>,
}

impl Session {
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }
    pub fn stale(&self, name: &str, print: Fingerprint) -> bool {
        !self.held.iter().any(|h| h.0 == name && h.1 == print)
    }
    pub fn tree_names(&self) -> impl Iterator<Item = &str> {
        self.store
            .files
            .iter()
            .filter(|f| f.set == intern("files"))
            .map(|f| f.tree.name.as_str())
    }
    pub fn failures(&self) -> &[Failure] {
        &self.failures
    }
    pub fn resolve(&self, at: Loc) -> Node<'_> {
        self.store.node(at)
    }
    pub fn nodes(&self) -> impl Iterator<Item = Node<'_>> {
        (0..self.store.files.len()).map(|i| {
            self.store.node(Loc {
                tree: i as u32,
                node: self.store.files[i].tree.root,
            })
        })
    }
    pub fn links(&self) -> impl Iterator<Item = Link<'_>> {
        self.store.files.iter().enumerate().flat_map(move |(i, f)| {
            f.edges.iter().enumerate().flat_map(move |(k, a)| {
                let mut from: Vec<&u32> = a[0].out.keys().collect();
                from.sort();
                from.into_iter().flat_map(move |n| {
                    a[0].out[n].iter().map(move |e| Link {
                        kind: EdgeKind(k as u16),
                        from: self.store.node(Loc {
                            tree: i as u32,
                            node: *n,
                        }),
                        to: self.store.node(e.other),
                    })
                })
            })
        })
    }
    pub fn save(&self, path: &Path, _: &Engine) -> ::std::io::Result<()> {
        let mut out = Vec::new();
        for (name, print, text) in &self.held {
            let text = text.as_deref().unwrap_or("\u{0}");
            for part in [name.as_bytes(), &print.0[..], text.as_bytes()] {
                out.extend_from_slice(&(part.len() as u64).to_le_bytes());
                out.extend_from_slice(part);
            }
        }
        ::std::fs::write(path, out)
    }
    pub fn open(path: &Path, _: &Engine) -> ::std::io::Result<Session> {
        let bytes = ::std::fs::read(path)?;
        let mut parts = Vec::new();
        let mut at = 0;
        while at + 8 <= bytes.len() {
            let n = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap_or_default()) as usize;
            parts.push(&bytes[at + 8..at + 8 + n]);
            at += 8 + n;
        }
        let mut held = Vec::new();
        for c in parts.chunks(3) {
            let [name, print, text] = c else { break };
            let mut p = [0u8; 20];
            p.copy_from_slice(print);
            let text = String::from_utf8_lossy(text).into_owned();
            held.push((
                String::from_utf8_lossy(name).into_owned(),
                Fingerprint(p),
                (text != "\u{0}").then_some(text),
            ));
        }
        Ok(Session {
            held,
            ..Session::default()
        })
    }
}

impl Engine {
    pub fn builder() -> EngineBuilder {
        EngineBuilder::default()
    }
    pub fn config(&self) -> &Config {
        &self.config
    }
    pub fn vocab(&self) -> &Vocabulary {
        &self.vocab
    }
    pub fn routing(&self) -> &Routing {
        &self.routing
    }
    fn scope(&self, route: &str) -> u32 {
        self.plan
            .scope_names
            .iter()
            .position(|s| s == route)
            .unwrap_or(0) as u32
    }
    fn kill(&self, stop: &Stop) {
        self.observer.on("", Event::Killed(stop));
    }
    pub fn run(
        &self,
        session: Session,
        inputs: &[Input<'_>],
        source: &Source<'_>,
        meter: &Meter,
    ) -> Result<(Session, Report), Stop> {
        meter.spend()?;
        let mut held: Vec<(String, Fingerprint, Option<String>, Option<String>)> = Vec::new();
        for i in inputs {
            let kept = session
                .held
                .iter()
                .find(|h| h.0 == i.name && h.1 == i.print);
            let (text, skipped) = match (i.content, kept) {
                (Content::Skipped(r), _) => (None, Some(r.to_owned())),
                (Content::Text(t), _) => (Some(t.to_owned()), None),
                (Content::Unread, Some(k)) => (k.2.clone(), None),
                (Content::Unread, None) => match source(i.name) {
                    Some(b) => (Some(String::from_utf8_lossy(&b).into_owned()), None),
                    None => (
                        None,
                        Some(
                            self.plan
                                .failures
                                .get("unread")
                                .cloned()
                                .unwrap_or_default(),
                        ),
                    ),
                },
            };
            held.push((i.name.to_owned(), i.print, text, skipped));
        }
        held.sort_by(|a, b| a.0.cmp(&b.0));
        let mut store = Store {
            kinds: self.plan.program.edges.len(),
            ..Store::default()
        };
        let mut failures = Vec::new();
        let (files, project, failed) = (intern("files"), intern("project"), intern("failures"));
        let mut routed: Vec<(usize, &str)> = Vec::new();
        for (idx, (name, print, text, skipped)) in held.iter().enumerate() {
            let Some(route) = self.routing.route(name) else {
                continue;
            };
            let scope = self.scope(route);
            let mut fail = |reason: String, store: &mut Store| {
                if reason.is_empty() {
                    return;
                }
                let input = Input {
                    name,
                    grammar: Some(route),
                    print: *print,
                    bytes: 0,
                    content: Content::Skipped(&reason),
                };
                if let Ok((t, _)) =
                    self.frontend
                        .build("failures", &[input], &self.vocab, &self.config, meter)
                {
                    store.add(t, failed, scope);
                }
                failures.push(Failure {
                    name: name.clone(),
                    reason,
                });
            };
            match (text, skipped) {
                (_, Some(r)) => {
                    if !r.is_empty() {
                        self.kill(&Stop {
                            label: r.clone(),
                            ..Stop::new(r, name, Axis::Fail, 0, 0)
                        });
                    }
                    fail(r.clone(), &mut store)
                }
                (Some(t), None) => {
                    let input = Input {
                        name,
                        grammar: Some(route),
                        print: *print,
                        bytes: t.len() as u64,
                        content: Content::Text(t),
                    };
                    match self
                        .frontend
                        .build(route, &[input], &self.vocab, &self.config, meter)
                    {
                        Ok((tree, cut)) => {
                            if let Some(c) = cut {
                                self.kill(&c);
                            }
                            store.add(tree, files, scope);
                            routed.push((idx, route));
                        }
                        Err(stop) => {
                            let label = self
                                .plan
                                .failures
                                .get(&stop.reason)
                                .cloned()
                                .unwrap_or_else(|| stop.reason.clone());
                            self.kill(&Stop {
                                label: label.clone(),
                                ..stop
                            });
                            fail(label, &mut store)
                        }
                    }
                }
                (None, None) => {}
            }
        }
        for set in &self.routing.sets {
            let members: Vec<Input<'_>> = held
                .iter()
                .enumerate()
                .filter(|(i, h)| {
                    routed
                        .iter()
                        .any(|r| r.0 == *i && set.scopes.iter().any(|s| s == r.1))
                        || (h.2.is_some() && self.frontend.joins(&set.name, &h.0))
                })
                .map(|(_, h)| Input {
                    name: &h.0,
                    grammar: None,
                    print: h.1,
                    bytes: h.2.as_ref().map_or(0, |t| t.len() as u64),
                    content: h.2.as_deref().map_or(Content::Unread, Content::Text),
                })
                .collect();
            if !routed.iter().any(|r| set.scopes.iter().any(|s| s == r.1)) {
                continue;
            }
            if let Ok((t, _)) =
                self.frontend
                    .build(&set.name, &members, &self.vocab, &self.config, meter)
            {
                let scope = set.scopes.first().map_or(0, |s| self.scope(s));
                store.add(t, project, scope);
            }
        }
        let mut out = Vec::new();
        let mount = |host: u32, grammar: &str, name: &str, text: &str| {
            let host = &self.plan.scope_names[host as usize];
            let route = self.routing.routes.iter().find(|r| r.name == *host)?;
            let input = Input {
                name,
                grammar: Some(grammar),
                print: Fingerprint::of(text.as_bytes()),
                bytes: text.len() as u64,
                content: Content::Text(text),
            };
            let (tree, _) = (self.frontend)
                .build(grammar, &[input], &self.vocab, &self.config, meter)
                .ok()?;
            let scope = self.scope(&tree.grammar);
            route
                .embeds
                .contains(&tree.grammar)
                .then_some((tree, scope))
        };
        run::walk(&self.plan, &mut store, &mut out, &mount, meter)?;
        let held = held.into_iter().map(|h| (h.0, h.1, h.2)).collect();
        Ok((
            Session {
                held,
                store,
                failures,
            },
            Report {
                output: Output { bytes: out },
            },
        ))
    }
}
