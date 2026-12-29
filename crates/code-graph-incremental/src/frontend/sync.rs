use std::cmp::Reverse;
use std::sync::Arc;

use orbit_utils::vfs::{Decision, Vfs};
use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use tree_vm_next::base::symbols::{ROOT, Sym};
use tree_vm_next::base::val::TRUE;
use tree_vm_next::tree::{NONE, Tree};
use tree_vm_next::vm::{any_match, run_local_tree};
use tree_vm_next::{Fingerprint, Session};

use crate::CompiledPlan;
use crate::error::Error;
use crate::frontend::project::ProjectTree;
use crate::frontend::{ParseLimits, failed_tree};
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

#[derive(Clone, Copy, Debug, Default)]
pub struct SyncLimits {
    pub max_inputs: usize,
    pub max_tree_depth: usize,
    pub max_manifest_bytes: u64,
    pub file_parse_ms: Option<u64>,
}

#[derive(Default)]
pub struct SyncReport {
    pub removed: Vec<String>,
    pub failures: Vec<Failure>,
    pub limited: Vec<Failure>,
    pub parsed_candidates: usize,
}

type ParseResult<'a> = Result<(Tree, &'static str, bool), (&'a str, Option<&'static str>, u32)>;

fn find_lang(name: &str) -> Option<Language> {
    Language::named(name).or_else(|| Language::from_alias(name))
}

pub(crate) fn parse_with(
    lang: Language,
    bytes: Arc<[u8]>,
    name: &str,
    limits: ParseLimits,
) -> Option<(Tree, bool)> {
    lang.grammar().parse(bytes, name, lang.name(), limits)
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
    limits: ParseLimits,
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
    match parse_with(lang, bytes, input.name, limits) {
        Some((tree, truncated)) => Ok((tree, lang.name(), truncated)),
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

#[allow(clippy::too_many_arguments)]
fn sync_projects(
    session: &mut Session,
    compiled: &CompiledPlan,
    route_table: &Routing,
    inputs: &[Input<'_>],
    routed: &[Option<&'static str>],
    project_set: Sym,
    max_manifest_bytes: u64,
    source: &(dyn Fn(&str) -> Option<Arc<[u8]>> + Sync),
    limited: &mut Vec<Failure>,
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
                    && e.scope != 0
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
        let mut manifest_bytes = 0u64;
        for (idx, input) in inputs.iter().enumerate() {
            let mut is_manifest =
                !matches!(input.content, Content::Skipped(_)) && project.accepts(input.name);
            if is_manifest && max_manifest_bytes > 0 {
                if manifest_bytes.saturating_add(input.bytes) > max_manifest_bytes {
                    is_manifest = false;
                    limited.push(Failure {
                        name: input.name.to_owned(),
                        reason: "set_bytes".to_owned(),
                        cut: false,
                    });
                } else {
                    manifest_bytes += input.bytes;
                }
            }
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
        session.put_tree(existing, "", proj_tree, project_set, host, proj_print);
    }

    let unrouted: Vec<&str> = inputs
        .iter()
        .enumerate()
        .filter(|&(idx, _)| routed[idx].is_none())
        .map(|(_, input)| input.name)
        .collect();
    let existing_root = session
        .items
        .iter()
        .position(|e| e.set == project_set && e.scope == 0)
        .map(|i| i as u32);
    if unrouted.is_empty() {
        if let Some(id) = existing_root
            && session.items[id as usize].alive
        {
            session.remove_tree(id);
        }
    } else {
        let mut hash_buf = Vec::new();
        for name in &unrouted {
            hash_buf.extend_from_slice(name.as_bytes());
            hash_buf.push(0);
        }
        let proj_print = Fingerprint::of(&hash_buf);
        if !existing_root.is_some_and(|id| {
            let entry = &session.items[id as usize];
            entry.alive && entry.fingerprint == proj_print
        }) {
            let refs: Vec<(&str, Option<&str>)> = unrouted.iter().map(|&n| (n, None)).collect();
            let proj_tree = ProjectTree::default().tree(&refs);
            session.put_tree(existing_root, "", proj_tree, project_set, 0, proj_print);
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
    limits: SyncLimits,
    cancel: &(dyn Fn() -> bool + Sync),
) -> Result<SyncReport, Error> {
    sync_with(
        session,
        compiled,
        enabled,
        inputs,
        source,
        &|_| None,
        limits,
        cancel,
    )
}

#[allow(clippy::too_many_arguments)]
fn sync_with(
    session: &mut Session,
    compiled: &CompiledPlan,
    enabled: &[&str],
    inputs: &[Input<'_>],
    source: &(dyn Fn(&str) -> Option<Arc<[u8]>> + Sync),
    skip_reason: &(dyn Fn(&str) -> Option<String> + Sync),
    limits: SyncLimits,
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
    let mut accepted = 0usize;
    for (idx, input) in inputs.iter().enumerate() {
        let mut route_name = input
            .grammar
            .and_then(find_lang)
            .map(Language::name)
            .or_else(|| (route_table.route)(input.name));
        if route_name.is_some() && !matches!(input.content, Content::Skipped(_)) {
            if limits.max_inputs > 0 && accepted >= limits.max_inputs {
                route_name = None;
            } else {
                accepted += 1;
            }
        }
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
    report.parsed_candidates = accepted;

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

    let mut provisional_routed = routed.clone();
    for &(idx, route_name) in &stale {
        if !matches!(inputs[idx].content, Content::Skipped(_)) {
            provisional_routed[idx] = route_name;
        }
    }
    sync_projects(
        session,
        compiled,
        &route_table,
        inputs,
        &provisional_routed,
        project_set,
        limits.max_manifest_bytes,
        source,
        &mut report.limited,
    )?;

    let run_local = compiled
        .plan
        .program
        .phases
        .first()
        .is_some_and(|p| p.local && p.walks == [files_set]);
    let mut early_variant: FxHashMap<u32, u32> = FxHashMap::default();
    if run_local && !compiled.variants.is_empty() {
        for (&base_scope, conds) in &compiled.variants {
            let full_mask = (1u32 << conds.len()) - 1;
            let limit = base_scope + (1u32 << conds.len());
            let proj_ids: Vec<u32> = (0..session.items.len() as u32)
                .filter(|&id| {
                    let e = &session.items[id as usize];
                    e.alive && e.set == project_set && e.scope >= base_scope && e.scope < limit
                })
                .collect();
            if proj_ids.is_empty() {
                continue;
            }
            let mask = conds.iter().enumerate().fold(0u32, |acc, (bit, pats)| {
                let matched = proj_ids.iter().any(|&item_id| {
                    pats.iter().any(|&pat_id| {
                        any_match(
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
            if mask == full_mask {
                early_variant.insert(base_scope, base_scope + mask);
            }
        }
    }

    let mut group_counts: FxHashMap<u32, usize> = FxHashMap::default();
    for &(_, route_name) in &stale {
        let sc = route_name.map_or(0, |name| scope_id(compiled, name));
        *group_counts
            .entry(compiled.plan.program.scope_group(sc))
            .or_insert(0) += 1;
    }
    stale.sort_unstable_by_key(|&(idx, route_name)| {
        let sc = route_name.map_or(0, |name| scope_id(compiled, name));
        let g = compiled.plan.program.scope_group(sc);
        (Reverse(group_counts[&g]), g, inputs[idx].bytes, idx)
    });

    let bits = session.bits.clone();
    let cold_sync = session.phase_limit == 0;
    let wave_size = session.store.budget().wave_size.max(32);
    let wave_bytes = (session.store.budget().share(1) as u64).max(2 << 20);
    let mut wave_start = 0;
    while wave_start < stale.len() {
        let mut wave_end = wave_start;
        let mut acc_bytes = 0u64;
        while wave_end < stale.len() && wave_end - wave_start < wave_size {
            let b = inputs[stale[wave_end].0].bytes;
            if wave_end > wave_start
                && acc_bytes.saturating_add(b) > wave_bytes
                && (wave_end - wave_start >= 16 || b > (1 << 20))
            {
                break;
            }
            acc_bytes = acc_bytes.saturating_add(b);
            wave_end += 1;
        }
        let wave = &stale[wave_start..wave_end];
        wave_start = wave_end;
        check_cancel(cancel)?;
        let reserved: Vec<_> = wave
            .iter()
            .map(|&(idx, route_name)| {
                let input = &inputs[idx];
                let raw_scope = route_name.map_or(0, |name| scope_id(compiled, name));
                let init_scope = early_variant.get(&raw_scope).copied().unwrap_or(raw_scope);
                let init_set = if route_name.is_some() {
                    files_set
                } else {
                    fail_set
                };
                let id = session.reserve_item(input.name, init_set, init_scope, input.print);
                (id, idx, route_name, init_scope)
            })
            .collect();
        let parsed: Vec<_> = reserved
            .par_iter()
            .filter_map(|&(id, idx, route_name, init_scope)| {
                (!cancel()).then(|| {
                    let input = &inputs[idx];
                    let outcome = parse_input(
                        input,
                        route_name,
                        init_scope,
                        source,
                        ParseLimits {
                            max_depth: limits.max_tree_depth,
                            timeout_ms: limits.file_parse_ms,
                        },
                    );
                    let (mut tree, set, scope, lang, reason, truncated, was_skipped) = match outcome
                    {
                        Ok((tree, lang, truncated)) => (
                            tree,
                            files_set,
                            scope_id(compiled, lang),
                            Some(lang),
                            "",
                            truncated,
                            false,
                        ),
                        Err((reason, lang, scope)) => {
                            let lazy_skip = (reason == "unread")
                                .then(|| skip_reason(input.name))
                                .flatten();
                            let eff_reason = lazy_skip.as_deref().unwrap_or(reason);
                            (
                                failed_tree(input.name, input.bytes, eff_reason, lang),
                                fail_set,
                                scope,
                                None,
                                if lazy_skip.is_some() { "" } else { reason },
                                false,
                                lazy_skip.is_some() || matches!(input.content, Content::Skipped(_)),
                            )
                        }
                    };
                    tree.bits = bits.clone();
                    tree.set_tag(tree.root, ROOT, TRUE);
                    let eff_scope = early_variant.get(&scope).copied().unwrap_or(scope);
                    let can_run_local = run_local
                        && set == files_set
                        && (!compiled.variants.contains_key(&scope)
                            || early_variant.contains_key(&scope));
                    let (tree, cold, d_bytes, edges) = if can_run_local {
                        run_local_tree(&compiled.plan, session, id, eff_scope, tree)
                    } else {
                        tree.rebuild_cache();
                        let cold = tree.cold.take();
                        (tree, cold, None, (Vec::new(), None, Default::default()))
                    };
                    let cold = cold.unwrap_or_default();
                    let tree_encoded = tree_vm_next::sst::to_bytes(&tree);
                    let cold_encoded = tree_vm_next::sst::to_bytes(&cold);
                    (
                        id,
                        idx,
                        tree,
                        tree_encoded,
                        cold_encoded,
                        d_bytes,
                        edges,
                        set,
                        eff_scope,
                        lang,
                        reason,
                        truncated,
                        was_skipped,
                    )
                })
            })
            .collect();
        check_cancel(cancel)?;
        let mut deltas = Vec::new();
        for (
            id,
            idx,
            tree,
            tree_encoded,
            cold_encoded,
            d_bytes,
            edges,
            set,
            scope,
            lang,
            reason,
            truncated,
            was_skipped,
        ) in parsed
        {
            let input = &inputs[idx];
            if let Some(lang) = lang {
                routed[idx] = Some(lang);
                if truncated {
                    report.limited.push(Failure {
                        name: input.name.to_owned(),
                        reason: "depth".to_owned(),
                        cut: false,
                    });
                }
            } else if !reason.is_empty() && !was_skipped {
                report.failures.push(Failure {
                    name: input.name.to_owned(),
                    reason: reason.to_owned(),
                    cut: true,
                });
            }
            session.set_item_meta(id, set, scope, false);
            if !edges.0.is_empty() || d_bytes.is_some() {
                session.write_local_edges(id, edges, cold_sync, &mut deltas);
            }
            session.store_encoded_tree(id, tree, tree_encoded, Some(cold_encoded), d_bytes);
        }
        if !deltas.is_empty() {
            session
                .rel
                .commit_with(&mut session.store, &deltas, cold_sync)
                .expect("commit local edges");
        }
        let _ = session.flush_if_over_budget();
    }

    if routed != provisional_routed {
        let mut ignored = Vec::new();
        sync_projects(
            session,
            compiled,
            &route_table,
            inputs,
            &routed,
            project_set,
            limits.max_manifest_bytes,
            source,
            &mut ignored,
        )?;
    }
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
                    any_match(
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
            let set = session.items[item_id as usize].set;
            session.set_item_meta(item_id, set, base_scope + mask, true);
        }
    }
}

pub fn content_print(repository: &Vfs<()>, path: &str) -> Fingerprint {
    Fingerprint::of(&repository.read(path).unwrap_or_default())
}

#[allow(clippy::too_many_arguments)]
pub fn sync_vfs(
    session: &mut Session,
    compiled: &CompiledPlan,
    enabled: &[&str],
    repository: &Vfs<()>,
    only: Option<&FxHashSet<&str>>,
    limits: SyncLimits,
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
    let skip_reason = |name: &str| {
        repository.stat(name).ok().and_then(|s| match s.decision {
            Some(Decision::List(reason)) => Some(format!("skip_{reason}")),
            _ => None,
        })
    };
    sync_with(
        session,
        compiled,
        enabled,
        &inputs,
        &source,
        &skip_reason,
        limits,
        cancel,
    )
}
