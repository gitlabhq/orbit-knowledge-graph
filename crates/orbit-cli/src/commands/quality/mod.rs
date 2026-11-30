use std::collections::{BTreeSet, HashSet};
use std::path::PathBuf;

use anyhow::{Context, Result};

use crate::commands::setup::spec;
use crate::workspace;

use cycles::{confirm_moves, dependencies, file_edges};
use dead::{DeadScope, dead_functions};
use gate::{BaseGraph, Renames, changed_definitions, diff_ranges, gate_violations};
use graph::{Graph, TEST_CODE, TestCode, module_of, used_symbols};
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

    let hunks = match &options.diff {
        Some(base) => Some(diff_ranges(&git.repo_path, base)?),
        None => None,
    };
    let changed = match &hunks {
        Some(hunks) => Some(changed_definitions(&graph, hunks)?),
        None => None,
    };
    let changed_ids: HashSet<i64> = changed.unwrap_or_default();
    let base = match (&options.diff, options.gate) {
        (Some(base), true) => Some(BaseGraph::index(&git.repo_path, base)?),
        _ => None,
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
    let has_layers = layer_rules.as_ref().is_some_and(|c| !c.layers.is_empty());
    let wants_deps = rules.contains(&Rule::Cycles) || options.gate || has_layers;
    let deps = match wants_deps {
        true => Some(dependencies(&graph, options.depth)?),
        false => None,
    };
    let layer_violations = match (&layer_rules, &deps) {
        (Some(config), Some(deps)) if rules.contains(&Rule::Layers) || options.gate => {
            Some(layers::check(&config.layers, file_edges(&deps.files)))
        }
        _ => None,
    };
    let symbol_uses = match &layer_rules {
        Some(config)
            if !config.forbid.is_empty() && (rules.contains(&Rule::Layers) || options.gate) =>
        {
            let uses = used_symbols(&graph)?;
            Some(layers::check_symbols(
                &config.forbid,
                uses.iter().map(|(f, s, l)| (f.as_str(), s.as_str(), *l)),
            ))
        }
        _ => None,
    };
    let cycles = match &deps {
        Some(deps) => Some(confirm_moves(deps.cycles.clone(), &graph, &git.repo_path)?),
        None => None,
    };
    let hotspots = match rules.contains(&Rule::Hotspots) {
        true => Some(hotspots(&graph, &git.repo_path, options.limit)?),
        false => None,
    };
    let no_config = layers::Config::default();
    let config = layer_rules.as_ref().unwrap_or(&no_config);
    let dead = match (rules.contains(&Rule::Dead), options.gate) {
        (true, _) => Some(dead_functions(
            &graph,
            &git.repo_path,
            &config.dead,
            DeadScope::All,
        )?),
        (false, true) => Some(dead_functions(
            &graph,
            &git.repo_path,
            &config.dead,
            DeadScope::Ids(&changed_ids),
        )?),
        (false, false) => None,
    };

    let shallow = match rules.contains(&Rule::Shallow) || options.gate {
        true => Some(shallow_modules(&graph, &config.shallow, options.depth)?),
        false => None,
    };

    let violations = match (&base, &deps) {
        (Some(base), Some(_)) => {
            let reader = base.open()?;
            let base_graph = Graph {
                client: &reader,
                params: [base.project_id.into(), base.commit_sha.clone().into()],
            };
            let renames = Renames::between(&git.repo_path, &base.commit_sha, &git.commit_sha)?;
            let base_files: HashSet<(String, String)> = dependencies(&base_graph, options.depth)?
                .files
                .into_keys()
                .map(|(from, to)| (renames.file(&from), renames.file(&to)))
                .collect();
            let base_modules: HashSet<(String, String)> = base_files
                .iter()
                .map(|(from, to)| (module_of(from, options.depth), module_of(to, options.depth)))
                .filter(|(from, to)| from != to)
                .collect();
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
            let base_dead: HashSet<(String, String)> = match names.is_empty() {
                true => HashSet::new(),
                false => dead_functions(
                    &base_graph,
                    &git.repo_path,
                    &config.dead,
                    DeadScope::Names(&names),
                )?
                .into_iter()
                .map(|f| (renames.file(&f.file), f.name))
                .collect(),
            };
            let base_shallow: HashSet<(String, String)> =
                shallow_modules(&base_graph, &config.shallow, options.depth)?
                    .into_iter()
                    .map(|m| (m.caller, m.module))
                    .collect();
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
                    .filter(|v| !base_files.contains(&(v.from.clone(), v.to.clone())))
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
        _ => Vec::new(),
    };
    let report = Report {
        repo: git.repo_path.display().to_string(),
        commit: git.short_sha().to_string(),
        base: options.diff.clone(),
        limit: options.limit,
        cycles: cycles.filter(|_| rules.contains(&Rule::Cycles)),
        layers: layer_violations.filter(|_| rules.contains(&Rule::Layers)),
        layers_configured: layer_rules.as_ref().map(layers::Config::rule_count),
        symbol_uses: symbol_uses.filter(|_| rules.contains(&Rule::Layers)),
        hotspots,
        shallow: shallow.filter(|_| rules.contains(&Rule::Shallow)),
        shallow_share: config.shallow.max_used_share,
        dead: dead.filter(|_| rules.contains(&Rule::Dead)),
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
