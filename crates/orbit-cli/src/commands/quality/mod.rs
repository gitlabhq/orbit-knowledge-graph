use std::collections::{BTreeSet, HashSet};
use std::path::PathBuf;

use anyhow::{Context, Result};

use crate::commands::setup::spec;
use crate::workspace;

use cycles::{confirm_moves, dependencies, file_edges};
use dead::{DeadScope, dead_functions};
use gate::{BaseGraph, Renames, changed_definitions, diff_ranges, gate_violations, resolve_commit};
use graph::{Graph, TEST_CODE, TestCode, all_modules, module_of, used_symbols};
use hotspots::hotspots;
use report::Report;
use shallow::shallow_modules;

mod cycles;
mod dead;
mod gate;
mod git;
mod graph;
mod hotspots;
mod layers;
mod report;
mod shallow;

const GATE_FAILED_EXIT_CODE: i32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, clap::ValueEnum)]
pub(crate) enum Rule {
    Cycles,
    Layers,
    Hotspots,
    Dead,
    Shallow,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, clap::ValueEnum)]
pub(crate) enum Format {
    #[default]
    Text,
    Json,
}

pub(crate) struct Options {
    pub rules: Vec<Rule>,
    pub repo: Option<PathBuf>,
    pub db: Option<PathBuf>,
    pub diff: Option<String>,
    pub gate: bool,
    pub limit: usize,
    pub depth: Option<usize>,
    pub format: Format,
}

pub(crate) fn run(options: Options) -> Result<()> {
    anyhow::ensure!(
        spec::nightly_enabled(),
        "`{} quality` is a nightly feature; set ORBIT_NIGHTLY=1 to try it",
        spec::launcher()
    );
    let rules: BTreeSet<Rule> = if options.rules.is_empty() {
        [
            Rule::Cycles,
            Rule::Layers,
            Rule::Shallow,
            Rule::Hotspots,
            Rule::Dead,
        ]
        .into()
    } else {
        options.rules.iter().copied().collect()
    };
    let workspace::IndexedRepo { git, client } =
        workspace::open_indexed(options.repo.clone(), options.db.clone())?;
    let graph = Graph {
        client: &client,
        params: [git.project_id.into(), git.commit_sha.clone().into()],
    };

    let layer_rules = layers::load(&git.repo_path)?;
    if let Some(config) = &layer_rules {
        for pattern in &config.test_symbols {
            regex::Regex::new(pattern)
                .with_context(|| format!("invalid test_symbols pattern `{pattern}`"))?;
        }
        let _ = TEST_CODE.set(TestCode {
            paths: config.test_paths.clone(),
            symbols: config.test_symbols.clone(),
        });
    }
    anyhow::ensure!(
        layer_rules.is_some() || !(options.rules.contains(&Rule::Layers)),
        "the layers rule needs {} in the repository; see `{} quality --help`",
        layers::CONFIG_PATH,
        spec::launcher()
    );
    let no_config = layers::Config::default();
    let config = layer_rules.as_ref().unwrap_or(&no_config);
    let check_cycles = rules.contains(&Rule::Cycles);
    let check_layers = rules.contains(&Rule::Layers) && !config.layers.is_empty();
    let check_forbid = rules.contains(&Rule::Layers) && !config.forbid.is_empty();
    let check_dead = rules.contains(&Rule::Dead);
    let check_shallow = rules.contains(&Rule::Shallow);
    let has_gate_check =
        check_cycles || check_layers || check_forbid || check_dead || check_shallow;

    if let Some(base) = &options.diff {
        resolve_commit(&git.repo_path, base)?;
    }
    let changed_ids: HashSet<i64> = match (&options.diff, options.gate && check_dead) {
        (Some(base), true) => {
            let hunks = diff_ranges(&git.repo_path, base)?;
            changed_definitions(&graph, &hunks)?
        }
        _ => HashSet::new(),
    };
    let base = match (&options.diff, options.gate && has_gate_check) {
        (Some(base), true) => Some(BaseGraph::index(&git.repo_path, base)?),
        _ => None,
    };

    let deps = match check_cycles || check_layers {
        true => Some(dependencies(&graph, options.depth)?),
        false => None,
    };
    let layer_violations = match (&deps, check_layers) {
        (Some(deps), true) => Some(layers::check(&config.layers, file_edges(&deps.files))),
        _ => None,
    };
    let symbol_uses = match check_forbid {
        true => {
            let uses = used_symbols(&graph)?;
            Some(layers::check_symbols(
                &config.forbid,
                uses.iter().map(|(f, s, l)| (f.as_str(), s.as_str(), *l)),
            ))
        }
        false => None,
    };
    let cycles = match (&deps, check_cycles) {
        (Some(deps), true) => Some(confirm_moves(
            deps.cycles.clone(),
            &graph,
            &git.repo_path,
            options.depth,
        )?),
        _ => None,
    };
    let hotspots = match rules.contains(&Rule::Hotspots) {
        true => Some(hotspots(&graph, &git.repo_path, options.limit)?),
        false => None,
    };
    let dead = match check_dead {
        true => Some(dead_functions(
            &graph,
            &git.repo_path,
            &config.dead,
            DeadScope::All,
        )?),
        false => None,
    };
    let shallow = match check_shallow {
        true => Some(shallow_modules(&graph, &config.shallow, options.depth)?),
        false => None,
    };

    let violations = match &base {
        Some(base) => {
            let reader = base.open()?;
            let base_graph = Graph {
                client: &reader,
                params: [base.project_id.into(), base.commit_sha.clone().into()],
            };
            let renames = Renames::between(&git.repo_path, &base.commit_sha, &git.commit_sha)?;
            let module_renames = match check_cycles || check_shallow {
                true => {
                    let base_dirs = all_modules(&base_graph, options.depth)?;
                    let head_dirs = all_modules(&graph, options.depth)?;
                    renames.module_map(&base_dirs, &head_dirs, options.depth)
                }
                false => std::collections::HashMap::new(),
            };
            let remap_module = |module: &str| {
                module_renames
                    .get(module)
                    .cloned()
                    .unwrap_or_else(|| module.to_string())
            };
            let base_deps = match check_cycles || check_layers {
                true => Some(dependencies(&base_graph, options.depth)?),
                false => None,
            };
            let base_layer_violations: HashSet<(String, String, String)> =
                match (&base_deps, check_layers) {
                    (Some(base_deps), true) => {
                        layers::check(&config.layers, file_edges(&base_deps.files))
                            .into_iter()
                            .map(|v| (v.rule, renames.file(&v.from), renames.file(&v.to)))
                            .collect()
                    }
                    _ => HashSet::new(),
                };
            let base_modules: HashSet<(String, String)> = match (&base_deps, check_cycles) {
                (Some(base_deps), true) => base_deps
                    .files
                    .keys()
                    .map(|(from, to)| {
                        (
                            remap_module(&module_of(from, options.depth)),
                            remap_module(&module_of(to, options.depth)),
                        )
                    })
                    .filter(|(from, to)| from != to)
                    .collect(),
                _ => HashSet::new(),
            };
            let base_uses: HashSet<(String, String, String)> = match symbol_uses {
                Some(_) => layers::check_symbols(
                    &config.forbid,
                    used_symbols(&base_graph)?
                        .iter()
                        .map(|(f, s, l)| (f.as_str(), s.as_str(), *l)),
                )
                .into_iter()
                .map(|u| (u.rule, renames.file(&u.file), u.matched))
                .collect(),
                None => HashSet::new(),
            };
            let head_dead = dead.as_deref().unwrap_or_default();
            let names: HashSet<String> = head_dead.iter().map(|f| f.name.clone()).collect();
            let base_dead: HashSet<(String, String)> = match check_dead && !names.is_empty() {
                true => dead_functions(
                    &base_graph,
                    &git.repo_path,
                    &config.dead,
                    DeadScope::Names(&names),
                )?
                .into_iter()
                .map(|f| (renames.file(&f.file), f.name))
                .collect(),
                false => HashSet::new(),
            };
            let base_shallow: HashSet<(String, String)> = match check_shallow {
                true => shallow_modules(&base_graph, &config.shallow, options.depth)?
                    .into_iter()
                    .map(|m| (remap_module(&m.caller), remap_module(&m.module)))
                    .collect(),
                false => HashSet::new(),
            };
            let mut found = gate_violations(
                cycles.as_deref().unwrap_or_default(),
                &base_modules,
                head_dead,
                &changed_ids,
                &base_dead,
            );
            found.extend(
                shallow
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .filter(|m| !base_shallow.contains(&(m.caller.clone(), m.module.clone())))
                    .map(|m| {
                        format!(
                            "the change makes {} shallow: {} uses {} of its {} functions and types ({}), above {:.0}%",
                            m.module,
                            m.caller,
                            m.used,
                            m.surface,
                            m.examples.join(", "),
                            config.shallow.max_used_share * 100.0
                        )
                    }),
            );
            found.extend(
                layer_violations
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .filter(|v| {
                        !base_layer_violations.contains(&(
                            v.rule.clone(),
                            v.from.clone(),
                            v.to.clone(),
                        ))
                    })
                    .map(|v| {
                        format!(
                            "the change adds {} -> {}, which breaks layer `{}`: {}",
                            v.from, v.to, v.rule, v.example
                        )
                    }),
            );
            found.extend(
                symbol_uses
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .filter(|u| {
                        !base_uses.contains(&(u.rule.clone(), u.file.clone(), u.matched.clone()))
                    })
                    .map(|u| {
                        format!(
                            "the change uses {} in {}:{}, which breaks `{}`",
                            u.symbol, u.file, u.line, u.rule
                        )
                    }),
            );
            found
        }
        None => Vec::new(),
    };
    let report = Report {
        repo: git.repo_path.display().to_string(),
        commit: git.short_sha().to_string(),
        base: options.diff.clone(),
        limit: options.limit,
        cycles,
        layers: layer_violations,
        layers_configured: layer_rules.as_ref().map(|c| c.layers.len()),
        symbol_uses,
        forbid_configured: layer_rules.as_ref().map(|c| c.forbid.len()),
        hotspots,
        shallow,
        shallow_share: config.shallow.max_used_share,
        dead,
        violations: options.gate.then_some(violations),
    };
    match options.format {
        Format::Text => print!("{}", report.text()),
        Format::Json => println!("{}", serde_json::to_string_pretty(&report.json())?),
    }
    let failed = report.violations.as_ref().is_some_and(|v| !v.is_empty());
    drop(base);
    if failed {
        std::process::exit(GATE_FAILED_EXIT_CODE);
    }
    Ok(())
}
