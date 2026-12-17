mod calls;
mod defs;
mod find;
mod function;
mod kind;
mod listing;
mod local;
mod outside;
mod qualifier;
mod rank;
mod remote;
mod render;
mod scan;
mod stdin;
mod term;

pub(crate) use qualifier::gitlab_prefixes;

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Result;
use orbit_search::RecallFilter;

use crate::remote::grep::{Outcome, graph_kind, searched_kind};
use local::LocalBackend;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Output {
    #[default]
    Lines,
    Files,
    Count,
    Quiet,
    FileRows,
    Directories,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Listing {
    Files,
    WithoutMatch,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Options {
    pub(crate) fixed: bool,
    pub(crate) ignore_case: bool,
    pub(crate) smart_case: bool,
    pub(crate) only_matching: bool,
    pub(crate) line_number: bool,
    pub(crate) null: bool,
    pub(crate) word: bool,
    pub(crate) invert: bool,
    pub(crate) before: usize,
    pub(crate) after: usize,
    pub(crate) function_context: bool,
    pub(crate) max_count: Option<u64>,
    pub(crate) globs: Vec<String>,
    pub(crate) types: Vec<String>,
    pub(crate) types_not: Vec<String>,
    pub(crate) max_columns: Option<usize>,
    pub(crate) output: Output,
    pub(crate) listing: Option<Listing>,
    pub(crate) no_index: bool,
}

#[derive(Debug)]
pub(crate) struct NoMatches;

impl std::fmt::Display for NoMatches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no matches")
    }
}

impl std::error::Error for NoMatches {}

pub(crate) async fn run(
    query: Option<String>,
    repo: Option<PathBuf>,
    db: Option<PathBuf>,
    mut paths: Vec<String>,
    mut options: Options,
) -> Result<()> {
    let query = match options.fixed {
        true => query,
        false => query.map(|query| or_word(&query)),
    };

    match (options.listing, &query) {
        (Some(Listing::Files), _) => return listing::list(repo.as_deref(), &paths, &options),
        (Some(Listing::WithoutMatch), Some(query)) => {
            return listing::without_match(repo.as_deref(), &paths, query, &options);
        }
        (Some(Listing::WithoutMatch), None) => {
            anyhow::bail!("orbit grep needs a pattern, as with rg")
        }
        (None, _) => {}
    }
    if let (Some(query), true) = (&query, paths.is_empty() && stdin::is_piped()) {
        return stdin::search(query, &options);
    }

    let sections = qualifier::apply(query, &mut options, &mut paths);
    let budget = crate::remote::grep::Budget::default();
    let mut found = false;
    for section in sections {
        if found {
            println!();
        }
        let mut options = options.clone();
        if section.query.as_deref() == Some(".") && section.kinds.is_empty() {
            options.output = Output::Files;
        }
        let filter = RecallFilter {
            kinds: section.kinds,
        };
        match search(
            section.query,
            repo.clone(),
            db.clone(),
            paths.clone(),
            filter,
            options,
            &budget,
        )
        .await
        {
            Ok(()) => found = true,
            Err(error) if error.is::<NoMatches>() => {}
            Err(error) => return Err(error),
        }
    }

    match found {
        true => Ok(()),
        false => Err(NoMatches.into()),
    }
}

async fn search(
    query: Option<String>,
    repo: Option<PathBuf>,
    db: Option<PathBuf>,
    paths: Vec<String>,
    mut filter: RecallFilter,
    options: Options,
    budget: &crate::remote::grep::Budget,
) -> Result<()> {
    if let Some(query) = &query
        && filter.kinds.is_empty()
        && outside::applies(repo.as_deref(), &paths)
    {
        return outside::search(query, &paths, &options);
    }

    let root = crate::workspace::git_toplevel(repo.as_deref().unwrap_or(Path::new("."))).ok();
    let exists = |path: &str| {
        Path::new(path).exists() || root.as_ref().is_some_and(|root| root.join(path).exists())
    };
    let indexed = || indexed_checkouts(db.clone());
    let route = remote::route(
        query.as_deref(),
        repo.as_deref(),
        paths,
        &filter.kinds,
        &options,
        remote::Checkouts {
            exists: &exists,
            indexed: &indexed,
        },
        budget,
    )?;
    for reason in &route.skipped {
        eprintln!("orbit: {reason}");
    }
    let label = query.clone().unwrap_or_default();
    if let Some(error) = budget.rate_limited() {
        return Err(error.into());
    }
    let mut pending = tokio::task::JoinSet::new();
    let remote_count = route.remote.len();
    for (index, request) in route.remote.into_iter().enumerate() {
        let label = label.clone();
        pending.spawn(async move { (index, crate::remote::grep::search(request, label).await) });
    }
    if remote_count > 0 {
        if route.local.is_empty() {
            filter
                .kinds
                .retain(|kind| searched_kind(kind).is_none() && graph_kind(kind).is_none());
            if !filter.kinds.is_empty() {
                eprintln!(
                    "orbit: skipping hosted {}; use `{} query`",
                    filter.kinds.join(", "),
                    crate::commands::setup::spec::launcher()
                );
            }
        } else {
            filter.kinds.retain(|kind| {
                kind.eq_ignore_ascii_case("File")
                    || (searched_kind(kind).is_none() && graph_kind(kind).is_none())
            });
        }
    }
    let (mut found, mut printed) = (false, false);
    for target in route.local {
        if printed {
            println!();
        }
        found |= local(
            query.clone(),
            target.repo,
            db.clone(),
            target.paths,
            filter.clone(),
            options.clone(),
        )?;
        printed = true;
    }
    let mut outcomes = Vec::with_capacity(remote_count);
    let mut rate_limit_error = None;
    while let Some(joined) = pending.join_next().await {
        match joined {
            Ok((_, Outcome::RateLimited(error))) => {
                rate_limit_error.get_or_insert(error);
            }
            Ok(item) => outcomes.push(item),
            Err(error) => outcomes.push((remote_count, Outcome::Failed(error.to_string()))),
        }
    }
    outcomes.sort_by_key(|(index, _)| *index);
    for (_, outcome) in outcomes {
        match outcome {
            Outcome::Found(text) => {
                let mut out = std::io::stdout().lock();
                if printed {
                    writeln!(out)?;
                }
                write!(out, "{text}")?;
                out.flush()?;
                (found, printed) = (true, true);
            }
            Outcome::NoMatches(reason) => eprintln!("orbit: {reason}"),
            Outcome::Skipped(reason) => eprintln!("orbit: GitLab search skipped: {reason}"),
            Outcome::Failed(reason) => eprintln!("orbit: GitLab search failed: {reason}"),
            Outcome::Empty | Outcome::RateLimited(_) => {}
        }
    }
    if let Some(error) = rate_limit_error.or_else(|| budget.rate_limited()) {
        return Err(error.into());
    }
    match found {
        true => Ok(()),
        false => Err(NoMatches.into()),
    }
}

fn indexed_checkouts(db: Option<PathBuf>) -> Vec<(PathBuf, String, String)> {
    if db.is_some() {
        return Vec::new();
    }
    let Ok(manifest) = crate::workspace::Workspace::open_default().map(|w| w.manifest_path())
    else {
        return Vec::new();
    };
    if !manifest.exists() {
        return Vec::new();
    }
    let Ok(batches) = crate::database::manifest::read(
        &manifest,
        "SELECT repo_path FROM _orbit_manifest WHERE CAST(status AS VARCHAR) = 'indexed'",
    ) else {
        return Vec::new();
    };
    duckdb_client::string_column(&batches, "repo_path")
        .into_iter()
        .map(PathBuf::from)
        .filter_map(|checkout| {
            let (host, full_path) = crate::remote::origin::project(&checkout)?;
            Some((checkout, host, full_path))
        })
        .collect()
}

fn local(
    query: Option<String>,
    repo: Option<PathBuf>,
    db: Option<PathBuf>,
    paths: Vec<String>,
    mut filter: RecallFilter,
    mut options: Options,
) -> Result<bool> {
    let languages = kind::languages(&mut filter.kinds);
    options.types.extend(languages);

    let Some(query) = query else {
        anyhow::bail!("orbit grep needs a pattern, as with rg");
    };
    let terms = term::parse_query(&query, options.fixed).ok_or_else(|| {
        anyhow::anyhow!(
            "no usable search terms in query: {query:?} — for a file's definitions and \
             connections, run `{} context <path>`",
            crate::commands::setup::spec::launcher()
        )
    })?;

    let mut notes: Vec<String> = Vec::new();
    let root = crate::workspace::git_toplevel(repo.as_deref().unwrap_or(Path::new(".")))?;
    let git = crate::workspace::git_info(&root)?;
    let scope = find::scope(&root, &paths, &mut notes);
    let find::Found { mut hits, terms } = find::find(&root, &scope, terms, &options, &mut notes)?;

    let qualified = calls::Qualified::from_terms(&terms, &options)?;
    let sites = qualified.call_sites(&root, &scope, &options)?;
    let edited = find::edited_files(&root, &git, db.clone(), hits.iter().chain(&sites), &options);

    let backend = LocalBackend::open(git, db, options.no_index)?;
    let qualified = qualified.defined_in(backend.client(), backend.git())?;
    hits.extend(qualified.own_sites(sites));
    let kinds = resolve_kinds(&backend, &filter.kinds)?;
    if let (Some(shape), Output::Lines) = (kinds.output, options.output) {
        options.output = shape;
    }

    hits.sort_by(|a, b| {
        (a.file.as_str(), a.line, a.context).cmp(&(b.file.as_str(), b.line, b.context))
    });
    hits.dedup_by(|later, earlier| later.file == earlier.file && later.line == earlier.line);
    defs::attach_definitions(
        backend.client(),
        backend.git(),
        &mut hits,
        &terms,
        &kinds.definitions,
        &edited,
    )?;
    let text = term::matcher(&terms, &options)?;
    calls::attach_calls(
        backend.client(),
        backend.git(),
        &mut hits,
        &qualified.matchers(&text),
    )?;
    qualified.keep_resolved(&mut hits, &text, &mut notes);
    notes.extend(calls::summary(&hits));
    if matches!(options.output, Output::Lines | Output::Files) {
        notes.extend(calls::callers(
            backend.client(),
            backend.git(),
            &hits,
            &terms,
        )?);
    }
    if options.function_context {
        function::expand(&backend.git().repo_path, &mut hits, &mut notes);
    }

    let stale: BTreeSet<&str> = hits
        .iter()
        .map(|hit| hit.file.as_str())
        .filter(|file| edited.contains(*file))
        .collect();
    if !stale.is_empty() {
        let files: Vec<&str> = stale.into_iter().collect();
        notes.push(format!(
            "edited since index, so no definitions for {}",
            files.join(", ")
        ));
    }

    let lookup = match kinds.shown.is_empty() {
        true => None,
        false => defs::lookup(&backend.git().repo_path, &hits, &terms, &options),
    };
    let rendered = render::render(&hits, &terms, &options, lookup.as_deref(), &mut notes)?;
    emit(&rendered, &notes)?;
    Ok(hits.iter().any(|hit| !hit.context))
}

fn emit(rendered: &str, notes: &[String]) -> Result<()> {
    let mut out = std::io::stdout().lock();
    write!(out, "{rendered}")?;
    out.flush()?;

    for note in notes {
        eprintln!("orbit: {note}");
    }
    Ok(())
}

static OR_WORD: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"\s+OR\s+").expect("valid pattern"));

fn or_word(query: &str) -> String {
    OR_WORD.replace_all(query, "|").into_owned()
}

fn resolve_kinds(backend: &LocalBackend, requested: &[String]) -> Result<kind::Kinds> {
    if requested.is_empty() {
        return Ok(kind::Kinds::default());
    }
    let git = backend.git();
    let batches = backend.client().query_arrow_json(
        "SELECT DISTINCT definition_type AS kind FROM gl_definition
         WHERE project_id = ?1 AND commit_sha = ?2 ORDER BY 1",
        &[git.project_id.into(), git.commit_sha.clone().into()],
    )?;
    let known = duckdb_client::string_column(&batches, "kind");
    let kinds = kind::resolve(requested, &known)?;
    let launcher = crate::commands::setup::spec::launcher();
    let hosted = kinds.hosted.join(", ");
    let ci = kinds.hosted.iter().any(|kind| {
        matches!(
            kind.to_ascii_lowercase().as_str(),
            "pipeline" | "job" | "stage"
        )
    });
    let graph = kinds
        .hosted
        .iter()
        .find(|kind| searched_kind(kind).is_none())
        .map(|kind| {
            format!(
                ", or `{launcher} grep gitlab:{}:words`",
                kind.to_ascii_lowercase()
            )
        })
        .unwrap_or_default();
    anyhow::ensure!(
        !ci || kinds.hosted.len() < requested.len(),
        "{hosted} isn't searchable here; read CI with `{launcher} context` (the current branch's MR \
         and CI), `{launcher} context branch:name`, `pipeline:ID`, or `job:ID`{graph}"
    );
    let blobs_only = kinds
        .hosted
        .iter()
        .all(|kind| kind.eq_ignore_ascii_case(crate::remote::grep::BLOBS));
    anyhow::ensure!(
        !blobs_only || kinds.hosted.is_empty() || kinds.hosted.len() < requested.len(),
        "{hosted} searches GitLab code; `{launcher} grep` searches GitLab blobs only without \
         local paths, file filters, or local-only flags"
    );
    anyhow::ensure!(
        kinds.hosted.is_empty() || kinds.hosted.len() < requested.len(),
        "{hosted} lives in the hosted graph; `{launcher} grep` searches GitLab for work items, \
         merge requests, commits, notes, milestones, users, projects, groups, branches, and \
         blobs only without paths or file filters{graph}. Otherwise use `{launcher} query`"
    );
    if !kinds.hosted.is_empty() {
        eprintln!("orbit: skipping hosted {hosted}; use `{launcher} query`");
    }
    if !kinds.unknown.is_empty() {
        eprintln!(
            "orbit: ignoring unknown {}; kinds here: File, Directory, Definition, {}",
            kinds.unknown.join(", "),
            known.join(", ")
        );
    }
    Ok(kinds)
}
