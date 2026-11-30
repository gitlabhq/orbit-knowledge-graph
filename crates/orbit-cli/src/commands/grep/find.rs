use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::Result;
use grep_regex::RegexMatcher;

use super::rank::is_test;
use super::scan::{self, Hit};
use super::term::{self, Term};
use super::{Options, Output};
use crate::workspace::GitInfo;

const PATH_CANDIDATES: usize = 3;
const FALLBACK_LINES: usize = 4;
const FALLBACK_FILES: usize = 5;
const ELSEWHERE_FILES: usize = 3;

struct WordFiles {
    hits: Vec<Hit>,
    words: Vec<Term>,
    note: String,
}

pub(super) struct Found {
    pub(super) hits: Vec<Hit>,
    pub(super) terms: Vec<Term>,
    pub(super) edited: BTreeSet<String>,
}

pub(super) fn find(
    root: &Path,
    git: &GitInfo,
    scope: &[String],
    terms: Vec<Term>,
    options: &Options,
    db: Option<PathBuf>,
    notes: &mut Vec<String>,
) -> Result<Found> {
    let (mut terms, mut matcher) = term::matcher_or_literal(terms, options)?;
    let mut hits = scan::scan(root, scope, &matcher, options)?;
    let recover = !options.invert && options.output == Output::Lines;

    if !options.fixed && !options.invert && !matches(&hits) {
        let folded: Vec<Term> = terms.iter().map(Term::fold).collect();
        let folded_matcher = term::matcher(&folded, options)?;
        let found = scan::scan(root, scope, &folded_matcher, options)?;
        if matches(&found) {
            notes.push("0 exact matches; showing matches that ignore case, `_`, and `-`".into());
            (hits, terms, matcher) = (found, folded, folded_matcher);
        }
    }

    if recover && !scope.is_empty() && !matches(&hits) {
        notes.extend(matches_above(root, scope, &matcher, options)?);
    }

    if recover
        && !options.fixed
        && !matches(&hits)
        && let Some(best) = best_word_files(root, scope, &terms, options)?
    {
        notes.push(best.note);
        (hits, terms) = (best.hits, best.words);
    }

    let edited = edited_files(root, git, db, &hits, options);
    Ok(Found {
        hits,
        terms,
        edited,
    })
}

fn matches(hits: &[Hit]) -> bool {
    hits.iter().any(|hit| !hit.context)
}

fn edited_files(
    root: &Path,
    git: &GitInfo,
    db: Option<PathBuf>,
    hits: &[Hit],
    options: &Options,
) -> BTreeSet<String> {
    use crate::commands::index::incremental::{Freshness, refresh};

    let mut files: Vec<&str> = hits.iter().map(|hit| hit.file.as_str()).collect();
    files.sort();
    files.dedup();

    let refreshed = match options.no_index {
        true => None,
        false => refresh(git, db, &files).ok(),
    };
    match refreshed {
        Some(Freshness::Fresh | Freshness::Refreshed) => Default::default(),
        Some(Freshness::Stale(changed)) => changed.into_iter().collect(),
        Some(Freshness::NotIncremental) | None => {
            crate::workspace::edited_since_index(root, &files)
        }
    }
}

fn best_word_files(
    root: &Path,
    scope: &[String],
    terms: &[Term],
    options: &Options,
) -> Result<Option<WordFiles>> {
    let words: Vec<Term> = terms
        .iter()
        .filter(|term| !term.is_regex())
        .flat_map(|term| term.raw.split_whitespace().map(Term::parse))
        .collect();
    if words.len() <= terms.len() {
        return Ok(None);
    }

    let any = scan::scan(root, scope, &term::matcher(&words, options)?, options)?;
    let mut found: HashMap<&str, BTreeSet<usize>> = HashMap::new();
    for hit in any.iter().filter(|hit| !hit.context) {
        let matched = found.entry(hit.file.as_str()).or_default();
        matched.extend((0..words.len()).filter(|&w| words[w].mentions(&hit.text)));
    }

    let most = found.values().map(BTreeSet::len).max().unwrap_or(0);
    if most < 2 {
        return Ok(None);
    }

    let keep: HashSet<String> = found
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

    let more = match files.saturating_sub(FALLBACK_FILES) {
        0 => String::new(),
        more => format!("; {more} more files have them too, so add a word or a path to narrow it"),
    };
    let query: Vec<&str> = terms.iter().map(|term| term.raw.as_str()).collect();
    let note = format!(
        "0 lines contain {:?}; showing the files with {most} of its {} words, \
         up to {FALLBACK_LINES} lines each with the most of them{more}",
        query.join("|"),
        words.len()
    );
    Ok(Some(WordFiles {
        hits: kept,
        words,
        note,
    }))
}

fn most_words(hits: Vec<Hit>, words: &[Term]) -> (Vec<Hit>, usize) {
    let mut by_file: BTreeMap<String, Vec<(usize, Hit)>> = BTreeMap::new();
    for hit in hits.into_iter().filter(|hit| !hit.context) {
        let count = words.iter().filter(|word| word.mentions(&hit.text)).count();
        by_file
            .entry(hit.file.clone())
            .or_default()
            .push((count, hit));
    }

    let files = by_file.len();
    let mut ranked: Vec<(usize, usize, Vec<Hit>)> = by_file
        .into_values()
        .map(|mut lines| {
            lines.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.line.cmp(&b.1.line)));
            let best = lines.first().map_or(0, |(count, _)| *count);
            let at_best = lines.iter().filter(|(count, _)| *count == best).count();
            let mut lines: Vec<Hit> = lines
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
    matcher: &RegexMatcher,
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
                "0 matching lines in {}; {lines} in {} files of {shown}, most in {}",
                scope.join(", "),
                files.len(),
                named.join(", ")
            )));
        }

        level = parents;
    }
    Ok(None)
}

pub(super) fn scope(root: &Path, paths: &[String], notes: &mut Vec<String>) -> Vec<String> {
    let scope = crate::workspace::repo_relative_paths(root, paths);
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

        notes.push(format!("{path} not found; searched {}", found.join(", ")));
        resolved.extend(found);
    }
    resolved
}
