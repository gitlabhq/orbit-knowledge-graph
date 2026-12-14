use std::io;
use std::path::Path;
use std::sync::{Arc, LazyLock};

use orbit_utils::vfs::{Decision, File, Vfs};
use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use tree_vm_next::base::symbols::SymbolTable;
use tree_vm_next::sink::{Event, Sink, SinkConfig, SinkReader, identity_bytes};
use tree_vm_next::tree::{NONE, Tree};
use tree_vm_next::vm::run::run_phases;
use tree_vm_next::{BoundPlan, Config, Fingerprint, Session};
use tree_vm_utils::load_plan;

use crate::error::Error;
use crate::frontend::project::ProjectTree;
use crate::frontend::{PreparedGrammar, failed_tree};
use crate::language::{Language, Routing, routing};
use crate::modules::bind_all;

#[derive(Clone, Copy)]
pub enum Content<'a> {
    Unread,
    Text(&'a str),
    Bytes(&'a [u8]),
    Skipped(&'a str),
}

#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub name: &'a str,
    pub grammar: Option<&'a str>,
    pub print: Fingerprint,
    pub bytes: u64,
    pub content: Content<'a>,
}

#[derive(Clone, Debug)]
pub struct Failure {
    pub name: String,
    pub reason: String,
    pub cut: bool,
}

#[derive(Default)]
pub struct Report {
    pub output: SinkReader,
    pub removed: Vec<String>,
    pub failures: Vec<Failure>,
}

struct SharedPlan {
    plan: BoundPlan,
    settings: Vec<FxHashMap<String, Vec<Vec<String>>>>,
    sets: FxHashMap<String, u32>,
}

impl SharedPlan {
    fn scope_idx(&self, name: &str) -> Option<usize> {
        self.plan.ir.scope_names.iter().position(|s| s == name)
    }
}

static SHARED_PLAN: LazyLock<Result<Arc<SharedPlan>, String>> = LazyLock::new(|| {
    let pipeline = crate::config::source("config/pipeline.yaml", crate::config::PIPELINE);
    let modules: Vec<_> = crate::config::modules()
        .iter()
        .map(|&(p, t)| (p.to_owned(), t.to_owned()))
        .collect();
    let scopes: Vec<_> = Language::all()
        .map(|lang| {
            let sees = lang
                .group_members()
                .into_iter()
                .map(|m| m.name().to_owned())
                .collect();
            (lang.name().to_owned(), sees)
        })
        .collect();
    let loaded = load_plan(pipeline, &modules, &scopes)?;
    Ok(Arc::new(SharedPlan {
        plan: bind_all(loaded.plan),
        settings: loaded.settings,
        sets: loaded.sets,
    }))
});

pub struct EngineBuilder {
    enabled: Vec<String>,
    vm_config: Config,
    max_tree_depth: usize,
}

impl EngineBuilder {
    pub fn budget_ms(mut self, ms: u64) -> Self {
        self.vm_config.budget_ms = ms;
        self
    }

    pub fn max_tree_depth(mut self, depth: usize) -> Self {
        self.max_tree_depth = depth;
        self
    }

    pub fn build(self) -> Result<Engine, Error> {
        let shared = SHARED_PLAN
            .as_ref()
            .map_err(|msg| Error::Load(msg.clone()))?
            .clone();
        let enabled_refs: Vec<&str> = self.enabled.iter().map(String::as_str).collect();
        let route_table = routing(&enabled_refs);
        let mut projects = FxHashMap::default();
        for set in &route_table.sets {
            let mut project = ProjectTree::default();
            for scope_name in &set.scopes {
                if let Some(sc) = shared.scope_idx(scope_name) {
                    let getter =
                        |key: &str| shared.settings[sc].get(key).cloned().unwrap_or_default();
                    project
                        .load(&getter)
                        .map_err(|msg| Error::load("project_settings", msg))?;
                }
            }
            projects.insert(set.name.clone(), project);
        }
        Ok(Engine {
            shared,
            routing: route_table,
            projects,
            vm_config: self.vm_config,
            max_tree_depth: self.max_tree_depth,
        })
    }
}

pub fn engine(enabled: &[&str]) -> EngineBuilder {
    EngineBuilder {
        enabled: enabled.iter().map(|&name| name.to_owned()).collect(),
        vm_config: Config::default(),
        max_tree_depth: 0,
    }
}

type ParseResult<'a> = Result<(Tree, &'static str), (&'a str, Option<&'static str>, u32)>;

fn read_content(
    content: Content<'_>,
    name: &str,
    source: &(dyn Fn(&str) -> Option<Arc<[u8]>> + Sync),
) -> Option<Arc<[u8]>> {
    match content {
        Content::Text(t) => Some(Arc::from(t.as_bytes())),
        Content::Bytes(b) => Some(Arc::from(b)),
        Content::Unread => source(name),
        Content::Skipped(_) => None,
    }
}

fn parse_input<'a>(
    input: &Input<'a>,
    route_name: Option<&'static str>,
    scope: u32,
    prepared: &FxHashMap<&'static str, PreparedGrammar>,
    symbols: &SymbolTable,
    source: &(dyn Fn(&str) -> Option<Arc<[u8]>> + Sync),
    max_depth: usize,
) -> ParseResult<'a> {
    if let Content::Skipped(reason) = input.content {
        return Err((
            reason,
            route_name,
            if route_name.is_some() { scope } else { 0 },
        ));
    }
    let Some(lang) = route_name.and_then(Language::named) else {
        return Err(("", None, 0));
    };
    let Some(bytes) = read_content(input.content, input.name, source) else {
        return Err(("unread", Some(lang.name()), scope));
    };
    if bytes.contains(&0) {
        return Err(("skip_binary", Some(lang.name()), scope));
    }
    let parsed = match prepared.get(lang.name()) {
        Some(grammar) => grammar.parse(bytes, input.name, symbols, max_depth),
        None => lang
            .grammar()
            .parse(bytes, input.name, lang.name(), symbols, max_depth),
    };
    match parsed {
        Some(tree) => Ok((tree, lang.name())),
        None => Err(("skip_timeout_parse", Some(lang.name()), scope)),
    }
}

fn upsert_tree(
    session: &mut Session,
    existing: Option<u32>,
    tree: Tree,
    set: u32,
    scope: u32,
    print: Fingerprint,
) {
    match existing {
        Some(id) => session.replace_tree_full(id, tree, set, scope, print),
        None => {
            session.add_tree_with_print(tree, set, scope, print);
        }
    }
}

pub struct Engine {
    shared: Arc<SharedPlan>,
    routing: Routing,
    projects: FxHashMap<String, ProjectTree>,
    vm_config: Config,
    max_tree_depth: usize,
}

impl Engine {
    pub fn save_session(&self, session: &Session, path: &Path) -> io::Result<()> {
        session.save(path, self.shared.plan.ir.program_hash, true)
    }

    pub fn read_session_files(&self, path: &Path) -> io::Result<Vec<(String, Fingerprint)>> {
        Session::read_file_list(path, self.shared.plan.ir.program_hash)
    }

    pub fn open_session(&self, path: &Path) -> io::Result<Session> {
        let mut session = Session::open(
            path,
            self.shared.plan.ir.program_hash,
            &self.shared.plan.ir.scope_kinds,
        )?;
        session.cfg = self.vm_config.clone();
        Ok(session)
    }

    pub fn setting(&self, set_name: &str, key: &str) -> Vec<Vec<String>> {
        let scopes = match set_name.strip_prefix("project.") {
            Some(group) => crate::language::members(group),
            None => vec![set_name],
        };
        let mut out = Vec::new();
        for scope_name in scopes {
            if let Some(sc) = self.shared.scope_idx(scope_name)
                && let Some(vals) = self.shared.settings[sc].get(key)
            {
                out.extend(vals.iter().cloned());
            }
        }
        out
    }

    fn scope_id(&self, name: &str) -> u32 {
        self.shared.scope_idx(name).unwrap_or(0) as u32
    }

    fn set_sym(&self, session: &Session, role: &str, fallback: &str) -> u32 {
        self.shared
            .sets
            .get(role)
            .copied()
            .unwrap_or_else(|| session.symbols.intern(fallback))
    }

    fn sync_projects(
        &self,
        session: &mut Session,
        inputs: &[Input<'_>],
        routed: &[Option<&'static str>],
        project_set: u32,
        source: &(dyn Fn(&str) -> Option<Arc<[u8]>> + Sync),
    ) {
        for set in &self.routing.sets {
            let group_scopes: Vec<u32> = set.scopes.iter().map(|s| self.scope_id(s)).collect();
            let host = group_scopes.first().copied().unwrap_or(0);
            let existing = session
                .items
                .iter()
                .position(|e| e.set == project_set && e.base_scope == host)
                .map(|i| i as u32);
            if !routed
                .iter()
                .flatten()
                .any(|r| set.scopes.iter().any(|s| s == r))
            {
                if let Some(id) = existing
                    && session.items[id as usize].alive
                {
                    session.remove_tree(id);
                }
                continue;
            }
            let Some(project) = self.projects.get(&set.name) else {
                continue;
            };
            let mut members = Vec::new();
            let mut hash_buf = Vec::new();
            for (idx, input) in inputs.iter().enumerate() {
                let is_manifest =
                    !matches!(input.content, Content::Skipped(_)) && project.accepts(input.name);
                let is_routed = routed[idx].is_some_and(|r| set.scopes.iter().any(|s| s == r));
                if is_manifest || is_routed {
                    members.push((idx, is_manifest));
                    hash_buf.extend_from_slice(input.name.as_bytes());
                    hash_buf.push(u8::from(is_manifest));
                    if is_manifest {
                        hash_buf.extend_from_slice(&input.print.0);
                    }
                    hash_buf.push(0);
                }
            }
            let proj_print = Fingerprint::of(&hash_buf);
            if existing.is_some_and(|id| {
                let e = &session.items[id as usize];
                e.alive && e.fingerprint == proj_print
            }) {
                continue;
            }
            let manifests: Vec<Option<String>> = members
                .iter()
                .map(|&(idx, is_manifest)| {
                    is_manifest
                        .then(|| read_content(inputs[idx].content, inputs[idx].name, source))
                        .flatten()
                        .and_then(|b| std::str::from_utf8(&b).ok().map(str::to_owned))
                })
                .collect();
            let refs: Vec<_> = members
                .iter()
                .zip(&manifests)
                .map(|(&(idx, _), text)| (inputs[idx].name, text.as_deref()))
                .collect();
            let mut proj_tree = project.tree(&refs, &session.symbols);
            for &extra in group_scopes.iter().skip(1) {
                proj_tree.mounts.push((NONE, extra));
            }
            upsert_tree(session, existing, proj_tree, project_set, host, proj_print);
        }
    }

    pub fn run(
        &self,
        mut session: Session,
        inputs: &[Input<'_>],
        source: &(dyn Fn(&str) -> Option<Arc<[u8]>> + Sync),
        cancel: &(dyn Fn() -> bool + Sync),
    ) -> Result<(Session, Report), Error> {
        if cancel() {
            return Err(Error::Killed("cancelled".to_owned()));
        }
        if session.symbols.is_empty() {
            session.symbols = self.shared.plan.ir.symbols.clone();
            session.bits = self.shared.plan.ir.bits.clone();
        }
        session.cfg = self.vm_config.clone();

        let files_set = self.set_sym(&session, "per_input", "files");
        let project_set = self.set_sym(&session, "whole", "project");
        let fail_set = self.set_sym(&session, "failures", "failures");

        let mut report = Report::default();
        let input_names: FxHashSet<&str> = inputs.iter().map(|i| i.name).collect();
        let removed: Vec<_> = session
            .items
            .iter()
            .enumerate()
            .filter(|(_, e)| {
                e.alive
                    && e.set != project_set
                    && !e.tree.name.is_empty()
                    && !input_names.contains(e.tree.name.as_str())
            })
            .map(|(idx, e)| (idx as u32, e.tree.name.clone()))
            .collect();

        let mut routed: Vec<Option<&'static str>> = vec![None; inputs.len()];
        let mut stale = Vec::new();
        for (idx, input) in inputs.iter().enumerate() {
            let route_name = input
                .grammar
                .and_then(|g| Language::named(g).or_else(|| Language::from_alias(g)))
                .map(Language::name)
                .or_else(|| (self.routing.route)(input.name));
            if !session.stale(input.name, input.print)
                && let Some(existing_id) = session.item_id(input.name)
            {
                if session.items[existing_id as usize].set == files_set {
                    routed[idx] = route_name;
                }
            } else {
                stale.push((idx, route_name));
            }
        }

        let symbols = &session.symbols;
        let mut prepared = FxHashMap::default();
        for &(_, route_name) in &stale {
            if let Some(name) = route_name
                && !prepared.contains_key(name)
                && let Some(lang) = Language::named(name)
            {
                prepared.insert(name, PreparedGrammar::new(lang.grammar(), name, symbols));
            }
        }
        let parsed: Vec<Option<(usize, ParseResult<'_>)>> = stale
            .par_iter()
            .map(|&(idx, route_name)| {
                if cancel() {
                    return None;
                }
                let scope = route_name.map_or(0, |name| self.scope_id(name));
                Some((
                    idx,
                    parse_input(
                        &inputs[idx],
                        route_name,
                        scope,
                        &prepared,
                        symbols,
                        source,
                        self.max_tree_depth,
                    ),
                ))
            })
            .collect();
        if cancel() {
            return Err(Error::Killed("cancelled".to_owned()));
        }

        let parsed_ready: Vec<(usize, ParseResult<'_>)> = parsed.into_iter().flatten().collect();
        let mut to_invalidate = FxHashSet::default();
        for &(id, _) in &removed {
            to_invalidate.insert(id);
        }
        for &(idx, _) in &parsed_ready {
            if let Some(id) = session.item_id(inputs[idx].name) {
                to_invalidate.insert(id);
            }
        }
        session.invalidate_trees(&to_invalidate);

        for (id, name) in removed {
            session.mark_removed(id);
            report.removed.push(name);
        }

        for (idx, outcome) in parsed_ready {
            let input = &inputs[idx];
            let (tree, set, scope) = match outcome {
                Ok((tree, lang)) => {
                    routed[idx] = Some(lang);
                    (tree, files_set, self.scope_id(lang))
                }
                Err((reason, lang, scope)) => {
                    if !reason.is_empty() {
                        report.failures.push(Failure {
                            name: input.name.to_owned(),
                            reason: reason.to_owned(),
                            cut: true,
                        });
                    }
                    (
                        failed_tree(input.name, input.bytes, reason, lang, &session.symbols),
                        fail_set,
                        scope,
                    )
                }
            };
            match session.item_id(input.name) {
                Some(id) => session.set_tree_entry(id, tree, set, scope, input.print),
                None => {
                    session.add_tree_with_print(tree, set, scope, input.print);
                }
            }
        }

        self.sync_projects(&mut session, inputs, &routed, project_set, source);

        let mut mount_prepared = prepared;
        for route in &self.routing.routes {
            for embed in &route.embeds {
                if let Some(target) = Language::named(embed)
                    && !mount_prepared.contains_key(target.name())
                {
                    mount_prepared.insert(
                        target.name(),
                        PreparedGrammar::new(target.grammar(), target.name(), &session.symbols),
                    );
                }
            }
        }

        let shared = &self.shared;
        let route_table = &self.routing;
        let max_depth = self.max_tree_depth;
        let mount = |host: u32, grammar_name: &str, name: &str, text: &str, syms: &SymbolTable| {
            let host_name = &shared.plan.ir.scope_names[host as usize];
            let route = route_table.routes.iter().find(|r| r.name == *host_name)?;
            let target =
                Language::named(grammar_name).or_else(|| Language::from_alias(grammar_name))?;
            if !route.embeds.iter().any(|e| e == target.name()) {
                return None;
            }
            let scope = shared.scope_idx(target.name())? as u32;
            let bytes = Arc::from(text.as_bytes());
            let tree = match mount_prepared.get(target.name()) {
                Some(grammar) => grammar.parse(bytes, name, syms, max_depth)?,
                None => target
                    .grammar()
                    .parse(bytes, name, target.name(), syms, max_depth)?,
            };
            Some((tree, scope))
        };

        let out_sink = Sink::to_tempfile(
            SinkConfig {
                compress: true,
                zstd_level: 1,
                ..SinkConfig::default()
            },
            identity_bytes,
        )?;
        let events: Sink<Event> = Sink::noop();

        for phase_idx in 0..shared.plan.ir.phases.len() {
            if cancel() || session.aborted() {
                drop(out_sink);
                return Err(Error::Killed("cancelled".to_owned()));
            }
            run_phases(
                &shared.plan,
                phase_idx..phase_idx + 1,
                &mut session,
                &mount,
                &out_sink,
                &events,
            );
        }

        report.output = out_sink.finish()?;
        let _ = events.finish();
        Ok((session, report))
    }
}

pub fn names(session: &Session) -> impl Iterator<Item = &str> {
    session.alive_names()
}

pub fn content_print(repository: &Vfs<()>, path: &str) -> Fingerprint {
    Fingerprint::of(&repository.read(path).unwrap_or_default())
}

pub fn index(
    engine: &Engine,
    session: Session,
    repository: &Vfs<()>,
    print: &dyn Fn(&Vfs<()>, &str) -> Fingerprint,
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<(Session, Report), Error> {
    let held: Vec<(&File<'static, ()>, Fingerprint, Option<String>)> = repository
        .files()
        .map(|file| {
            let fp = print(repository, &file.path);
            let skipped = match file.decision() {
                _ if !session.stale(&file.path, fp) => None,
                Decision::List(reason) => Some(format!("skip_{reason}")),
                _ if !file.keeps() => Some(String::new()),
                _ => None,
            };
            (file, fp, skipped)
        })
        .collect();
    let inputs: Vec<_> = held
        .iter()
        .map(|(file, fp, skipped)| Input {
            name: &file.path,
            grammar: None,
            print: *fp,
            bytes: file.size,
            content: match skipped {
                Some(reason) => Content::Skipped(reason),
                None => Content::Unread,
            },
        })
        .collect();
    let fresh = session.is_empty();
    let source = |name: &str| repository.read(name).ok();
    engine
        .run(session, &inputs, &source, cancel)
        .map_err(|err| match fresh {
            true => err,
            false => Error::Reindex {
                cause: Box::new(err),
            },
        })
}
