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
use ::std::time::Instant;

use rayon::prelude::*;

pub use crate::base::{Error, Fingerprint, Loc, Span, Val, Vals, intern, resolve};
pub use crate::core::Core;
pub use crate::eval::{Cx, Module, Native};
pub use crate::run::{Axis, Config, Event, Meter, Observer, Outcome, Stop};
pub use crate::std::Std;
pub use crate::store::{Edge, Store};
pub use crate::term::{Call, Env};
pub use crate::tree::{EdgeKind, Node, NodeSpec, Tree};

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
    fn joins(&self, set: &str, name: &str) -> bool;
    fn build(
        &self,
        grammar: &str,
        inputs: &[Input<'_>],
        config: &Config,
        limits: &Meter,
    ) -> Result<(Tree, Option<Stop>), Stop>;
}

#[derive(Clone, Debug)]
pub struct Route {
    pub name: String,
    pub reads: Vec<String>,
    pub embeds: Vec<String>,
    pub sees: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct WholeSet {
    pub name: String,
    pub of: String,
    pub scopes: Vec<String>,
}

#[derive(Clone)]
pub struct Routing {
    pub routes: Vec<Route>,
    pub sets: Vec<WholeSet>,
    pub route: Arc<dyn Fn(&str) -> Option<&'static str> + Send + Sync>,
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
        let plan = load::plan(rules.pipeline, rules.modules, &self.natives, &scopes)?;
        for s in &rules.routing.sets {
            for n in &s.scopes {
                let scope = plan.scope_names.iter().position(|x| x == n).unwrap_or(0);
                let settings = |n: &str| plan.settings[scope].get(n).cloned().unwrap_or_default();
                frontend.load(&s.name, &settings)?;
            }
        }
        Ok(Engine {
            plan,
            frontend,
            routing: rules.routing,
            config: self.config,
            observer: self.observer,
        })
    }
}

pub struct Engine {
    plan: load::Plan,
    frontend: Box<dyn Frontend>,
    routing: Routing,
    config: Config,
    observer: Option<Arc<dyn Observer>>,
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
    held: Vec<(String, Fingerprint, Option<String>, Option<String>)>,
    store: Store,
    failures: Vec<Failure>,
    files: u32,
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
        (self.store.files.iter().filter(|f| f.set == self.files)).map(|f| f.tree.name.as_str())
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
            f.edges
                .iter()
                .filter(|e| e.0.1 == 0)
                .flat_map(move |(&(k, _), a)| {
                    let mut from: Vec<&u32> = a.out.keys().collect();
                    from.sort();
                    from.into_iter().flat_map(move |n| {
                        a.out[n].iter().map(move |e| Link {
                            kind: EdgeKind(k),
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
        for (name, print, text, skipped) in &self.held {
            let gone = format!("\u{0}{}", skipped.as_deref().unwrap_or(""));
            let text = text.as_ref().unwrap_or(&gone);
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
            let skipped = text.strip_prefix('\u{0}').map(str::to_owned);
            held.push((
                String::from_utf8_lossy(name).into_owned(),
                Fingerprint(p),
                skipped.is_none().then_some(text),
                skipped,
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
    pub fn edge_kind(&self, s: &str) -> Option<EdgeKind> {
        let i = self.plan.program.edges.iter().position(|e| e == s)?;
        Some(EdgeKind(i as u16))
    }
    pub fn routing(&self) -> &Routing {
        &self.routing
    }
    fn scope(&self, route: &str) -> u32 {
        (self.plan.scope_names.iter().position(|s| s == route)).unwrap_or(0) as u32
    }
    fn kill(&self, stop: &Stop) {
        if let Some(o) = &self.observer {
            o.on(Event::Killed(stop));
        }
    }
    pub fn run(
        &self,
        session: Session,
        inputs: &[Input<'_>],
        source: &Source<'_>,
        meter: &Meter,
    ) -> Result<(Session, Report), Stop> {
        meter.spend()?;
        let started = Instant::now();
        let mut store = Store::default();
        let mut failures = Vec::new();
        let set = |role: &str| self.plan.sets.get(role).copied().unwrap_or(0);
        let (files, failed) = (set("per_input"), set("failures"));
        let label = |r: &str| (self.plan.failures.get(r).cloned()).unwrap_or_else(|| r.into());
        let mut held = Vec::new();
        for i in inputs {
            let kept = session
                .held
                .iter()
                .find(|h| h.0 == i.name && h.1 == i.print);
            let (text, skipped) = match (i.content, kept) {
                (Content::Skipped(r), _) => (None, Some(r.to_owned())),
                (Content::Text(t), _) => (Some(t.to_owned()), None),
                (Content::Unread, Some(k)) => (k.2.clone(), k.3.clone()),
                (Content::Unread, None) => match source(i.name).map(String::from_utf8) {
                    Some(Ok(t)) => (Some(t), None),
                    _ => (None, Some(label("unread"))),
                },
            };
            if (self.routing.route)(i.name).is_none()
                && let Ok((t, _)) =
                    (self.frontend).build(resolve(failed), &[*i], &self.config, meter)
            {
                store.add(t, failed, 0);
            }
            held.push((i.name.to_owned(), i.print, text, skipped));
        }
        held.sort_by(|a, b| a.0.cmp(&b.0));
        let failed_tree = |name: &str, grammar: &str, reason: &str| {
            let input = Input {
                name,
                grammar: Some(grammar),
                print: Fingerprint::default(),
                bytes: 0,
                content: Content::Skipped(reason),
            };
            let built = self
                .frontend
                .build(resolve(failed), &[input], &self.config, meter);
            Some(built.ok()?.0)
        };
        let mut routed: Vec<Option<&str>> = vec![None; held.len()];
        let built: Vec<_> = held
            .par_iter()
            .map(|(name, print, text, skipped)| {
                let (route, t) = ((self.routing.route)(name)?, text.as_ref()?);
                let input = Input {
                    name,
                    grammar: Some(route),
                    print: *print,
                    bytes: t.len() as u64,
                    content: Content::Text(t),
                };
                skipped
                    .is_none()
                    .then(|| self.frontend.build(route, &[input], &self.config, meter))
            })
            .collect();
        for ((idx, (name, _, text, skipped)), built) in held.iter().enumerate().zip(built) {
            let Some(route) = (self.routing.route)(name) else {
                continue;
            };
            let scope = self.scope(route);
            let mut fail = |reason: String, store: &mut Store| {
                if reason.is_empty() {
                    return;
                }
                if let Some(t) = failed_tree(name, route, &reason) {
                    store.add(t, failed, scope);
                }
                failures.push(Failure {
                    name: name.clone(),
                    reason,
                });
            };
            match (text, skipped) {
                (_, Some(r)) => {
                    if *r == label("unread") {
                        self.kill(&Stop {
                            label: r.clone(),
                            ..Stop::new(r, name, Axis::Fail, 0, 0)
                        });
                    }
                    fail(r.clone(), &mut store)
                }
                (Some(_), None) => match built.expect("built for every routed text") {
                    Ok((tree, cut)) => {
                        if let Some(c) = cut {
                            self.kill(&c);
                        }
                        store.add(tree, files, scope);
                        routed[idx] = Some(route);
                    }
                    Err(stop) => {
                        let label = label(&stop.reason);
                        self.kill(&Stop {
                            label: label.clone(),
                            ..stop
                        });
                        fail(label, &mut store)
                    }
                },
                (None, None) => {}
            }
        }
        for set in &self.routing.sets {
            let members: Vec<Input<'_>> = held
                .iter()
                .enumerate()
                .filter(|(i, h)| {
                    routed[*i].is_some_and(|r| set.scopes.iter().any(|s| s == r))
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
            if !routed
                .iter()
                .flatten()
                .any(|r| set.scopes.iter().any(|s| s == r))
            {
                continue;
            }
            if let Ok((mut t, _)) = self
                .frontend
                .build(&set.name, &members, &self.config, meter)
            {
                let mut scopes = set.scopes.iter().map(|s| self.scope(s));
                let host = scopes.next().unwrap_or(0);
                t.mounts.extend(scopes.map(|s| (tree::NONE, s)));
                store.add(t, intern(&set.of), host);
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
                .build(grammar, &[input], &self.config, meter)
                .ok()?;
            let scope = self.scope(&tree.grammar);
            route
                .embeds
                .contains(&tree.grammar)
                .then_some((tree, scope))
        };
        if let Some(o) = &self.observer {
            let (phase, ns) = ("intake", started.elapsed().as_nanos() as u64);
            o.on(Event::Phase {
                phase,
                ns,
                counts: [store.files.len(), 0, 0, 0],
            });
        }
        let cuts = run::walk(
            &self.plan,
            &mut store,
            &mut out,
            (&mount, &failed_tree),
            (meter, &self.config.budgets),
            self.observer.as_deref(),
        )?;
        for (name, label, reason) in cuts {
            self.kill(&Stop {
                label: label.clone(),
                ..Stop::new(&label, &name, Axis::Time, 0, 0)
            });
            failures.push(Failure { name, reason });
        }
        Ok((
            Session {
                held,
                store,
                failures,
                files,
            },
            Report {
                output: Output { bytes: out },
            },
        ))
    }
}
