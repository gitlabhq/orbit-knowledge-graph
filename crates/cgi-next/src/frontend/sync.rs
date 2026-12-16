use std::sync::Arc;

use orbit_utils::vfs::{Decision, Vfs};
use rayon::prelude::*;
use rustc_hash::FxHashSet;
use tree_vm_next::base::symbols::Sym;
use tree_vm_next::tree::{NONE, Tree};
use tree_vm_next::{Fingerprint, Session};

use crate::CompiledPlan;
use crate::error::Error;
use crate::frontend::project::ProjectTree;
use crate::frontend::{failed_tree, prepared_grammar};
use crate::language::{Language, Routing, routing};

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
pub struct SyncReport {
    pub removed: Vec<String>,
    pub failures: Vec<Failure>,
}

type ParseResult<'a> = Result<(Tree, &'static str), (&'a str, Option<&'static str>, u32)>;

fn find_lang(name: &str) -> Option<Language> {
    Language::named(name).or_else(|| Language::from_alias(name))
}

pub(crate) fn parse_with(
    lang: Language,
    bytes: Arc<[u8]>,
    name: &str,
    max_depth: usize,
) -> Option<Tree> {
    match prepared_grammar(lang.name()) {
        Some(grammar) => grammar.parse(bytes, name, max_depth),
        None => lang.grammar().parse(bytes, name, lang.name(), max_depth),
    }
}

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
    match parse_with(lang, bytes, input.name, max_depth) {
        Some(tree) => Ok((tree, lang.name())),
        None => Err(("skip_timeout_parse", Some(lang.name()), scope)),
    }
}

fn scope_id(compiled: &CompiledPlan, name: &str) -> u32 {
    compiled.scope_idx(name).unwrap_or(0) as u32
}

fn set_sym(compiled: &CompiledPlan, role: &str, fallback: &str) -> Sym {
    compiled
        .sets
        .get(role)
        .copied()
        .unwrap_or_else(|| Sym::from_str(fallback))
}

fn check_cancel(cancel: &(dyn Fn() -> bool + Sync)) -> Result<(), Error> {
    if cancel() {
        Err(Error::Killed("cancelled".to_owned()))
    } else {
        Ok(())
    }
}

fn sync_projects(
    session: &mut Session,
    compiled: &CompiledPlan,
    route_table: &Routing,
    inputs: &[Input<'_>],
    routed: &[Option<&'static str>],
    project_set: Sym,
    source: &(dyn Fn(&str) -> Option<Arc<[u8]>> + Sync),
) -> Result<(), Error> {
    for set in &route_table.sets {
        let group_scopes: Vec<u32> = set.scopes.iter().map(|s| scope_id(compiled, s)).collect();
        let host = group_scopes.first().copied().unwrap_or(0);
        let host_name = &compiled.plan.program.scope_names[host as usize];
        let existing = session
            .items
            .iter()
            .position(|e| {
                e.set == project_set
                    && compiled
                        .plan
                        .program
                        .scope_names
                        .get(e.scope as usize)
                        .is_some_and(|s| s == host_name)
            })
            .map(|i| i as u32);
        let in_group = |route: &str| set.scopes.iter().any(|s| s == route);
        if !routed.iter().flatten().any(|r| in_group(r)) {
            if let Some(id) = existing
                && session.items[id as usize].alive
            {
                session.remove_tree(id);
            }
            continue;
        }
        let mut project = ProjectTree::default();
        project
            .load(&|key| compiled.setting(&set.name, key))
            .map_err(|msg| Error::load("project_settings", msg))?;
        let mut members = Vec::new();
        let mut hash_buf = Vec::new();
        for (idx, input) in inputs.iter().enumerate() {
            let is_manifest =
                !matches!(input.content, Content::Skipped(_)) && project.accepts(input.name);
            let is_routed = routed[idx].is_some_and(in_group);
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
            let entry = &session.items[id as usize];
            entry.alive && entry.fingerprint == proj_print
        }) {
            continue;
        }
        let manifests: Vec<(&str, Option<String>)> = members
            .iter()
            .map(|&(idx, is_manifest)| {
                let text = is_manifest
                    .then(|| read_content(inputs[idx].content, inputs[idx].name, source))
                    .flatten()
                    .and_then(|b| std::str::from_utf8(&b).ok().map(str::to_owned));
                (inputs[idx].name, text)
            })
            .collect();
        let refs: Vec<_> = manifests.iter().map(|(n, t)| (*n, t.as_deref())).collect();
        let mut proj_tree = project.tree(&refs);
        for &extra in group_scopes.iter().skip(1) {
            proj_tree.mounts.push((NONE, extra));
        }
        match existing {
            Some(id) => session.replace_tree_full(id, "", proj_tree, project_set, host, proj_print),
            None => {
                session.add_tree_with_print("", proj_tree, project_set, host, proj_print);
            }
        }
    }
    Ok(())
}

pub fn sync(
    session: &mut Session,
    compiled: &CompiledPlan,
    enabled: &[&str],
    inputs: &[Input<'_>],
    source: &(dyn Fn(&str) -> Option<Arc<[u8]>> + Sync),
    max_tree_depth: usize,
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<SyncReport, Error> {
    check_cancel(cancel)?;
    if session.bits.is_empty() && !compiled.plan.program.bits.is_empty() {
        session.bits = compiled.plan.program.bits.clone();
        session.register_long_strings(&compiled.plan.program.long_strings);
    }

    let route_table = routing(enabled);
    let files_set = set_sym(compiled, "per_input", "files");
    let project_set = set_sym(compiled, "whole", "project");
    let fail_set = set_sym(compiled, "failures", "failures");

    let mut report = SyncReport::default();
    let input_names: FxHashSet<&str> = inputs.iter().map(|i| i.name).collect();
    let removed: Vec<_> = session
        .items
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            e.alive
                && e.set != project_set
                && !e.name.is_empty()
                && !input_names.contains(e.name.as_str())
        })
        .map(|(idx, e)| (idx as u32, e.name.clone()))
        .collect();

    let mut routed: Vec<Option<&'static str>> = vec![None; inputs.len()];
    let mut stale = Vec::new();
    for (idx, input) in inputs.iter().enumerate() {
        let route_name = input
            .grammar
            .and_then(find_lang)
            .map(Language::name)
            .or_else(|| (route_table.route)(input.name));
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

    let mut to_invalidate: FxHashSet<u32> = removed.iter().map(|&(id, _)| id).collect();
    to_invalidate.extend(
        stale
            .iter()
            .filter_map(|&(idx, _)| session.item_id(inputs[idx].name)),
    );
    check_cancel(cancel)?;
    session.invalidate_trees(&to_invalidate);

    let removed_ids: Vec<u32> = removed.iter().map(|&(id, _)| id).collect();
    session.mark_removed_trees(&removed_ids);
    report
        .removed
        .extend(removed.into_iter().map(|(_, name)| name));

    let wave_size = session.store.budget().wave_size.max(256);
    for wave in stale.chunks(wave_size) {
        check_cancel(cancel)?;
        let parsed: Vec<_> = wave
            .par_iter()
            .filter_map(|&(idx, route_name)| {
                (!cancel()).then(|| {
                    let scope = route_name.map_or(0, |name| scope_id(compiled, name));
                    (
                        idx,
                        parse_input(&inputs[idx], route_name, scope, source, max_tree_depth),
                    )
                })
            })
            .collect();
        check_cancel(cancel)?;
        for (idx, outcome) in parsed {
            let input = &inputs[idx];
            let (tree, set, scope) = match outcome {
                Ok((tree, lang)) => {
                    routed[idx] = Some(lang);
                    (tree, files_set, scope_id(compiled, lang))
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
                        failed_tree(input.name, input.bytes, reason, lang),
                        fail_set,
                        scope,
                    )
                }
            };
            match session.item_id(input.name) {
                Some(id) => {
                    session.set_tree_entry(id, input.name, tree, set, scope, input.print);
                }
                None => {
                    session.add_tree_with_print(input.name, tree, set, scope, input.print);
                }
            }
        }
        let _ = session.flush_if_over_budget();
    }

    sync_projects(
        session,
        compiled,
        &route_table,
        inputs,
        &routed,
        project_set,
        source,
    )?;
    resolve_variants(session, compiled, project_set);
    Ok(report)
}

fn resolve_variants(session: &mut Session, compiled: &CompiledPlan, project_set: Sym) {
    for (&base_scope, conds) in &compiled.variants {
        let limit = base_scope + (1u32 << conds.len());
        let mut items: Vec<u32> = (0..session.items.len() as u32)
            .filter(|&id| {
                let e = &session.items[id as usize];
                e.alive && e.scope >= base_scope && e.scope < limit
            })
            .collect();
        if items.is_empty() {
            continue;
        }
        items.sort_by_key(|&id| u8::from(session.items[id as usize].set != project_set));
        let mask = conds.iter().enumerate().fold(0u32, |acc, (bit, pats)| {
            let matched = items.iter().any(|&item_id| {
                pats.iter().any(|&pat_id| {
                    tree_vm_next::vm::run::any_match(
                        &compiled.plan,
                        session,
                        item_id,
                        base_scope as usize,
                        pat_id,
                    )
                })
            });
            acc | ((matched as u32) << bit)
        });
        for item_id in items {
            session.set_item_scope(item_id, base_scope + mask);
        }
    }
}

pub fn content_print(repository: &Vfs<()>, path: &str) -> Fingerprint {
    Fingerprint::of(&repository.read(path).unwrap_or_default())
}

pub fn sync_vfs(
    session: &mut Session,
    compiled: &CompiledPlan,
    enabled: &[&str],
    repository: &Vfs<()>,
    only: Option<&FxHashSet<&str>>,
    print: &dyn Fn(&Vfs<()>, &str) -> Fingerprint,
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<SyncReport, Error> {
    let held: Vec<_> = repository
        .files()
        .filter(|file| only.is_none_or(|set| set.contains(file.path.as_ref())))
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
            content: skipped.as_deref().map_or(Content::Unread, Content::Skipped),
        })
        .collect();
    let source = |name: &str| repository.read(name).ok();
    sync(session, compiled, enabled, &inputs, &source, 0, cancel)
}
