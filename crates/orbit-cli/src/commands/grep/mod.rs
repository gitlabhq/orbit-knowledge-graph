mod defs;
mod kind;
mod local;
mod qualifier;
mod rank;
mod remote;
mod render;
mod scan;
mod term;

pub(crate) use qualifier::gitlab_prefixes;
pub(crate) use rank::is_test;

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Result;
use orbit_search::{RecallFilter, query_alternatives};

use crate::remote::grep::{Outcome, graph_kind, searched_kind};
use local::LocalBackend;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Output {
    #[default]
    Lines,
    Files,
    FilesWithout,
    FileList,
    Count,
    Quiet,
    FileRows,
    Directories,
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
    pub(crate) max_count: Option<u64>,
    pub(crate) globs: Vec<String>,
    pub(crate) types: Vec<String>,
    pub(crate) types_not: Vec<String>,
    pub(crate) max_columns: Option<usize>,
    pub(crate) output: Output,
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
    if options.output == Output::FileList {
        return list_files(repo.as_deref(), &paths, &options);
    }
    let query = match options.fixed {
        true => query,
        false => query.map(|query| or_word(&query)),
    };
    if let (Some(query), true) = (&query, paths.is_empty() && stdin_is_piped()) {
        return search_stdin(query, &options);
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
    let pending: Vec<_> = route
        .remote
        .into_iter()
        .map(|request| tokio::spawn(crate::remote::grep::search(request, label.clone())))
        .collect();
    if !pending.is_empty() {
        filter
            .kinds
            .retain(|kind| searched_kind(kind).is_none() && graph_kind(kind).is_none());
        if route.local.is_empty() && !filter.kinds.is_empty() {
            eprintln!(
                "orbit: skipping hosted {}; use `{} query`",
                filter.kinds.join(", "),
                crate::commands::setup::spec::launcher()
            );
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
    for task in pending {
        match task
            .await
            .unwrap_or_else(|error| Outcome::Failed(error.to_string()))
        {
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
            Outcome::Empty => {}
        }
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
    options.types.extend(languages.iter().cloned());
    let launcher = crate::commands::setup::spec::launcher();
    let alternatives = match &query {
        Some(query) => query_alternatives(query).map_err(|_| {
            anyhow::anyhow!(
                "no usable search terms in query: {query:?} — for a file's definitions and \
                 connections, run `{launcher} context <path>`"
            )
        })?,
        None => Vec::new(),
    };

    let mut terms: Vec<term::Term> = alternatives.iter().map(|a| term::Term::parse(a)).collect();
    if options.fixed {
        terms = terms.iter().map(term::Term::literal).collect();
    }
    let mut notes: Vec<String> = Vec::new();
    let scan = match query.is_some() {
        true => {
            let mut matcher = term::matcher(&terms, &options).or_else(|_| {
                terms = terms.iter().map(term::Term::literal).collect();
                term::matcher(&terms, &options)
            })?;
            let root = crate::workspace::git_toplevel(repo.as_deref().unwrap_or(Path::new(".")))?;
            let scope = crate::workspace::repo_relative_paths(&root, &paths);
            let scope = resolve_missing(&root, scope, &mut notes);
            let mut hits = scan::scan(&root, &scope, &matcher, &options)?;
            if options.output == Output::FilesWithout {
                let matched: std::collections::BTreeSet<&str> = hits
                    .iter()
                    .filter(|hit| !hit.context)
                    .map(|hit| hit.file.as_str())
                    .collect();
                let mut missing: Vec<String> = scan::files(&root, &scope, &options)?
                    .into_iter()
                    .filter(|file| !matched.contains(file.as_str()))
                    .collect();
                missing.sort();
                print_paths(&missing, &options)?;
                return Ok(!missing.is_empty());
            }
            if !options.fixed && !options.invert && !hits.iter().any(|hit| !hit.context) {
                let folded: Vec<term::Term> = terms.iter().map(term::Term::fold).collect();
                let folded_matcher = term::matcher(&folded, &options)?;
                let found = scan::scan(&root, &scope, &folded_matcher, &options)?;
                if found.iter().any(|hit| !hit.context) {
                    notes.push(format!(
                        "{NOTE}0 exact matches; showing matches that ignore case, `_`, and `-`"
                    ));
                    (hits, terms, matcher) = (found, folded, folded_matcher);
                }
            }
            if !scope.is_empty()
                && options.output == Output::Lines
                && !options.invert
                && !hits.iter().any(|hit| !hit.context)
            {
                notes.extend(matches_above(&root, &scope, &matcher, &options)?);
            }
            let words: Vec<term::Term> = terms
                .iter()
                .filter(|term| !term.is_regex())
                .flat_map(|term| term.raw.split_whitespace().map(term::Term::parse))
                .collect();
            if words.len() > terms.len()
                && !options.fixed
                && !options.invert
                && options.output == Output::Lines
                && !hits.iter().any(|hit| !hit.context)
            {
                let any = scan::scan(&root, &scope, &term::matcher(&words, &options)?, &options)?;
                let mut found: std::collections::HashMap<&str, std::collections::BTreeSet<usize>> =
                    Default::default();
                for hit in any.iter().filter(|hit| !hit.context) {
                    let matched = found.entry(hit.file.as_str()).or_default();
                    matched.extend((0..words.len()).filter(|&w| words[w].mentions(&hit.text)));
                }
                let most = found
                    .values()
                    .map(|matched| matched.len())
                    .max()
                    .unwrap_or(0);
                if most > 1 {
                    let keep: std::collections::HashSet<String> = found
                        .iter()
                        .filter(|(_, matched)| matched.len() == most)
                        .map(|(file, _)| file.to_string())
                        .collect();
                    let (kept, files) = most_words(
                        any.into_iter()
                            .filter(|hit| keep.contains(&hit.file))
                            .collect(),
                        &words,
                    );
                    hits = kept;
                    let more = match files.saturating_sub(FALLBACK_FILES) {
                        0 => String::new(),
                        more => format!(
                            "; {more} more files have them too, so add a word or a path to narrow it"
                        ),
                    };
                    notes.push(format!(
                        "{NOTE}0 lines contain {:?}; showing the files with {most} of its {} words, \
                         up to {FALLBACK_LINES} lines each with the most of them{more}",
                        alternatives.join("|"),
                        words.len()
                    ));
                    terms = words;
                }
            }
            let mut files: Vec<&str> = hits.iter().map(|h| h.file.as_str()).collect();
            files.sort();
            files.dedup();
            use crate::commands::index::incremental::{Freshness, refresh};
            let refreshed = match options.no_index {
                true => None,
                false => refresh(&root, db.clone(), &files).ok(),
            };
            let edited = match refreshed {
                Some(Freshness::Fresh | Freshness::Refreshed) => Default::default(),
                Some(Freshness::Stale(changed)) => changed.into_iter().collect(),
                Some(Freshness::NotIncremental) | None => {
                    crate::workspace::edited_since_index(&root, &files)
                }
            };
            Some((hits, edited))
        }
        false => None,
    };
    let backend = LocalBackend::open(repo, db, options.no_index)?;
    let kinds = resolve_kinds(&backend, &filter.kinds)?;
    if let (Some(shape), Output::Lines) = (kinds.output, options.output) {
        options.output = shape;
    }
    let (kinds, shown) = (kinds.definitions, kinds.shown);

    let mut out = std::io::stdout().lock();
    let Some((mut hits, edited)) = scan else {
        anyhow::bail!("orbit grep needs a pattern, as with rg");
    };
    let alternatives = terms;
    hits.sort_by(|a, b| a.file.cmp(&b.file).then(a.line.cmp(&b.line)));
    defs::attach_definitions(
        backend.client(),
        backend.git(),
        &mut hits,
        &alternatives,
        &kinds,
        &edited,
    )?;
    let stale: std::collections::BTreeSet<&str> = hits
        .iter()
        .map(|hit| hit.file.as_str())
        .filter(|file| edited.contains(*file))
        .collect();
    if !stale.is_empty() {
        let files: Vec<&str> = stale.into_iter().collect();
        notes.push(format!(
            "{NOTE}edited since index, so no definitions for {}",
            files.join(", ")
        ));
    }
    let lookup = match shown.is_empty() {
        true => None,
        false => render::lookup(&backend.git().repo_path, &hits, &alternatives, &options),
    };
    let rendered = render::render(
        &hits,
        &alternatives,
        &options,
        lookup.as_deref(),
        &mut notes,
    )?;
    write!(out, "{rendered}")?;
    for note in &notes {
        eprintln!("orbit: {}", note.trim_start_matches(NOTE));
    }
    out.flush()?;
    Ok(hits.iter().any(|hit| !hit.context))
}

const NOTE: &str = "» ";

fn stdin_is_piped() -> bool {
    #[cfg(unix)]
    {
        use std::os::fd::AsFd;
        use std::os::unix::fs::FileTypeExt;
        std::io::stdin()
            .as_fd()
            .try_clone_to_owned()
            .map(std::fs::File::from)
            .and_then(|file| file.metadata())
            .is_ok_and(|meta| meta.file_type().is_fifo() || meta.is_file())
    }
    #[cfg(not(unix))]
    {
        false
    }
}

fn search_stdin(query: &str, options: &Options) -> Result<()> {
    use grep_matcher::Matcher;
    use std::io::Read;

    let alternatives = query_alternatives(query)
        .map_err(|_| anyhow::anyhow!("no usable search terms in query: {query:?}"))?;
    let terms: Vec<term::Term> = alternatives
        .iter()
        .map(|raw| match options.fixed {
            true => term::Term::parse(raw).literal(),
            false => term::Term::parse(raw),
        })
        .collect();
    let matcher = term::matcher(&terms, options)?;
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let mut out = std::io::stdout().lock();
    let mut matched = 0u64;
    for (index, line) in input.lines().enumerate() {
        if matcher.is_match(line.as_bytes())? == options.invert {
            continue;
        }
        if options.max_count.is_some_and(|max| matched >= max) {
            break;
        }
        matched += 1;
        if options.output != Output::Lines {
            continue;
        }
        let prefix = match options.line_number {
            true => format!("{}:", index + 1),
            false => String::new(),
        };
        match options.only_matching && !options.invert {
            true => matcher.find_iter(line.as_bytes(), |found| {
                writeln!(out, "{prefix}{}", &line[found.start()..found.end()]).is_ok()
            })?,
            false => writeln!(out, "{prefix}{line}")?,
        }
    }
    if options.output == Output::Count {
        writeln!(out, "{matched}")?;
    }
    match matched {
        0 => Err(NoMatches.into()),
        _ => Ok(()),
    }
}

fn list_files(repo: Option<&Path>, paths: &[String], options: &Options) -> Result<()> {
    let root = crate::workspace::git_toplevel(repo.unwrap_or(Path::new(".")))?;
    let scope = crate::workspace::repo_relative_paths(&root, paths);
    let mut files = scan::files(&root, &scope, options)?;
    files.sort();
    print_paths(&files, options)?;
    match files.is_empty() {
        true => Err(NoMatches.into()),
        false => Ok(()),
    }
}

fn print_paths(files: &[String], options: &Options) -> Result<()> {
    let end = if options.null { '\0' } else { '\n' };
    let mut out = std::io::stdout().lock();
    for file in files {
        write!(out, "{file}{end}")?;
    }
    Ok(out.flush()?)
}

const FALLBACK_LINES: usize = 4;
const FALLBACK_FILES: usize = 5;
const ELSEWHERE_FILES: usize = 3;

fn most_words(hits: Vec<scan::Hit>, words: &[term::Term]) -> (Vec<scan::Hit>, usize) {
    let mut by_file: std::collections::BTreeMap<String, Vec<(usize, scan::Hit)>> =
        Default::default();
    for hit in hits.into_iter().filter(|hit| !hit.context) {
        let count = words.iter().filter(|word| word.mentions(&hit.text)).count();
        by_file
            .entry(hit.file.clone())
            .or_default()
            .push((count, hit));
    }
    let files = by_file.len();
    let mut ranked: Vec<(usize, usize, Vec<scan::Hit>)> = by_file
        .into_values()
        .map(|mut lines| {
            lines.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.line.cmp(&b.1.line)));
            let best = lines.first().map_or(0, |(count, _)| *count);
            let at_best = lines.iter().filter(|(count, _)| *count == best).count();
            let mut lines: Vec<scan::Hit> = lines
                .into_iter()
                .take(FALLBACK_LINES)
                .map(|(_, hit)| hit)
                .collect();
            lines.sort_by_key(|hit| hit.line);
            (best, at_best, lines)
        })
        .collect();
    ranked.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    let kept = ranked
        .into_iter()
        .take(FALLBACK_FILES)
        .flat_map(|(_, _, lines)| lines)
        .collect();
    (kept, files)
}

static OR_WORD: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"\s+OR\s+").expect("valid pattern"));

fn or_word(query: &str) -> String {
    OR_WORD.replace_all(query, "|").into_owned()
}

fn parents(scope: &[String]) -> Option<Vec<String>> {
    if scope.is_empty() {
        return None;
    }
    let mut up: Vec<String> = scope
        .iter()
        .filter_map(|path| {
            path.trim_end_matches('/')
                .rsplit_once('/')
                .map(|(dir, _)| dir.to_string())
        })
        .collect();
    if up.len() < scope.len() {
        return Some(Vec::new());
    }
    up.sort();
    up.dedup();
    let kept: Vec<String> = up
        .iter()
        .filter(|path| {
            !up.iter()
                .any(|outer| outer != *path && path.starts_with(&format!("{outer}/")))
        })
        .cloned()
        .collect();
    Some(kept)
}
fn matches_above(
    root: &Path,
    scope: &[String],
    matcher: &grep_regex::RegexMatcher,
    options: &Options,
) -> Result<Option<String>> {
    let mut level = scope.to_vec();
    while let Some(parents) = parents(&level) {
        let wider = scan::scan(root, &parents, matcher, options)?;
        let mut files: Vec<(&str, usize)> = Vec::new();
        for hit in wider.iter().filter(|hit| !hit.context) {
            match files.last_mut() {
                Some((file, count)) if *file == hit.file => *count += 1,
                _ => files.push((hit.file.as_str(), 1)),
            }
        }
        if !files.is_empty() {
            let shown = match parents.is_empty() {
                true => "the repository".to_string(),
                false => parents.join(", "),
            };
            let lines: usize = files.iter().map(|(_, count)| count).sum();
            files.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
            let named: Vec<&str> = files
                .iter()
                .take(ELSEWHERE_FILES)
                .map(|(file, _)| *file)
                .collect();
            return Ok(Some(format!(
                "{NOTE}0 matching lines in {}; {lines} in {} files of {shown}, most in {}",
                scope.join(", "),
                files.len(),
                named.join(", ")
            )));
        }
        level = parents;
    }
    Ok(None)
}

const PATH_CANDIDATES: usize = 3;

fn resolve_missing(root: &Path, scope: Vec<String>, notes: &mut Vec<String>) -> Vec<String> {
    let root_text = format!("{}/", root.to_string_lossy().trim_end_matches('/'));
    let scope: Vec<String> = scope
        .into_iter()
        .map(|path| {
            path.strip_prefix(&root_text)
                .map(str::to_string)
                .unwrap_or(path)
        })
        .collect();
    let missing = |path: &String| !path.contains(['*', '?', '[']) && !root.join(path).exists();
    if !scope.iter().any(missing) {
        return scope;
    }
    let tracked: Vec<String> = crate::workspace::repository_at(root)
        .index_files()
        .unwrap_or_default()
        .into_iter()
        .filter(|file| file.tracked)
        .map(|file| file.path.to_string_lossy().into_owned())
        .collect();
    let mut resolved = Vec::new();
    for path in scope {
        if !missing(&path) {
            resolved.push(path);
            continue;
        }
        let segments: Vec<&str> = path
            .split('/')
            .filter(|s| !s.is_empty() && *s != ".")
            .collect();
        let Some(last) = segments.last().copied() else {
            resolved.push(path);
            continue;
        };
        let mut found: Vec<String> = tracked
            .iter()
            .filter_map(|file| {
                let parts: Vec<&str> = file.split('/').collect();
                let at = parts.iter().position(|part| *part == last)?;
                Some(parts[..=at].join("/"))
            })
            .collect();
        found.sort();
        found.dedup();
        let shared = |candidate: &str| {
            let parts: Vec<&str> = candidate.split('/').collect();
            segments.iter().filter(|s| parts.contains(s)).count()
        };
        found.sort_by_key(|c| (std::cmp::Reverse(shared(c)), is_test(c), c.len(), c.clone()));
        found.truncate(PATH_CANDIDATES);
        if found.is_empty() {
            resolved.push(path);
            continue;
        }
        notes.push(format!(
            "{NOTE}{path} not found; searched {}",
            found.join(", ")
        ));
        resolved.extend(found);
    }
    resolved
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
    anyhow::ensure!(
        kinds.hosted.is_empty() || kinds.hosted.len() < requested.len(),
        "{hosted} lives in the hosted graph; `{launcher} grep` searches GitLab for work items, \
         merge requests, commits, notes, milestones, users, projects, and groups only without \
         paths or file filters{graph}. Otherwise use `{launcher} query`"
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
