use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use anyhow::Result;
use duckdb_client::{DuckDbClient, i64_column, string_column};
use grep_matcher::Matcher;
use grep_regex::RegexMatcher;

use super::Options;
use super::scan::{self, Hit};
use super::term::Term;
use crate::workspace::GitInfo;

type CalleesBySource = HashMap<i64, Vec<(String, String)>>;

const CALLEES: &str = "SELECT e.source_id AS source, d.name AS name, d.fqn AS fqn,
  COALESCE((
    SELECT o.name FROM gl_definition o
    WHERE o.project_id = d.project_id AND o.commit_sha = d.commit_sha
      AND o.file_path = d.file_path AND o.id <> d.id
      AND lower(o.definition_type) IN ('class', 'enum', 'impl', 'interface', 'struct', 'trait')
      AND o.start_line <= d.start_line AND d.end_line <= o.end_line
    ORDER BY o.end_line - o.start_line
    LIMIT 1
  ), '') AS owner
FROM gl_edge e
JOIN gl_definition d ON d.id = e.target_id
WHERE e.relationship_kind = 'CALLS' AND e.source_kind = 'Definition'
  AND e.target_kind = 'Definition' AND d.project_id = ?1 AND d.commit_sha = ?2
  AND e.source_id IN (SELECT unnest(string_split(?3, ','))::BIGINT)";

static CALLED_NAME: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"([A-Za-z_][A-Za-z0-9_]*)\s*(?:::<[^()]*>\s*)?\(")
        .expect("valid called name regex")
});

static QUALIFIED_NAME: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"^[A-Za-z_][A-Za-z0-9_]*(?:(?:::|\.|#)[A-Za-z_][A-Za-z0-9_]*)+$")
        .expect("valid qualified name regex")
});

const SUMMARY_MIN_MATCHES: usize = 10;
const SUMMARY_TYPES: usize = 5;

static FQN_SEPARATOR: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"::|[.#/\\]").expect("valid separator regex"));

pub(super) struct Qualified {
    labels: Vec<String>,
    sites: Option<RegexMatcher>,
}

impl Qualified {
    pub(super) fn from_terms(terms: &[Term]) -> Result<Self> {
        let labels: Vec<String> = terms
            .iter()
            .map(|term| term.raw.as_str())
            .filter(|raw| QUALIFIED_NAME.is_match(raw))
            .map(short_label)
            .collect();

        let names: BTreeSet<&str> = labels
            .iter()
            .filter_map(|label| label.rsplit("::").next())
            .collect();
        let sites = match names.is_empty() {
            true => None,
            false => Some(RegexMatcher::new_line_matcher(&format!(
                r"\b(?:{})\s*(?:::<[^()]*>\s*)?\(",
                names.into_iter().collect::<Vec<_>>().join("|")
            ))?),
        };
        Ok(Self { labels, sites })
    }

    pub(super) fn call_sites(
        &self,
        root: &Path,
        scope: &[String],
        options: &Options,
    ) -> Result<Vec<Hit>> {
        let Some(sites) = &self.sites else {
            return Ok(Vec::new());
        };
        let options = Options {
            before: 0,
            after: 0,
            ..options.clone()
        };
        scan::scan(root, scope, sites, &options)
    }

    pub(super) fn matchers<'a>(&'a self, text: &'a RegexMatcher) -> Vec<&'a RegexMatcher> {
        std::iter::once(text).chain(self.sites.as_ref()).collect()
    }

    pub(super) fn keep_resolved(
        &self,
        hits: &mut Vec<Hit>,
        text: &RegexMatcher,
        notes: &mut Vec<String>,
    ) {
        if self.labels.is_empty() {
            return;
        }

        let mut unresolved = 0;
        hits.retain(|hit| {
            let names_target = hit.calls.iter().any(|call| self.labels.contains(call));
            let defines_target = hit.def.as_ref().is_some_and(|def| {
                let owner = def.owner.as_deref().unwrap_or_default();
                hit.line == def.start && self.labels.contains(&format!("{owner}::{}", def.name))
            });
            let mentions_target = text.is_match(hit.text.as_bytes()).unwrap_or(false);
            let keep = hit.context || names_target || defines_target || mentions_target;

            unresolved += usize::from(!keep && hit.calls.is_empty());
            keep
        });

        if unresolved > 0 {
            let names: Vec<&str> = self
                .labels
                .iter()
                .filter_map(|label| label.rsplit("::").next())
                .collect();
            notes.push(format!(
                "{unresolved} more calls to {}( have no resolved type, so they are not shown; \
                 search the bare name to see them",
                names.join("(, ")
            ));
        }
    }
}

pub(super) fn summary(hits: &[Hit]) -> Option<String> {
    let matched: Vec<&Hit> = hits.iter().filter(|hit| !hit.context).collect();
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for call in matched.iter().flat_map(|hit| &hit.calls) {
        *counts.entry(call.as_str()).or_default() += 1;
    }
    if matched.len() < SUMMARY_MIN_MATCHES || counts.len() < 2 {
        return None;
    }

    let mut ranked: Vec<(&str, usize)> = counts.into_iter().collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    let shown: Vec<String> = ranked
        .iter()
        .take(SUMMARY_TYPES)
        .map(|(label, count)| format!("{label} ({count})"))
        .collect();
    let labeled: usize = ranked.iter().map(|(_, count)| count).sum();
    Some(format!(
        "{labeled} of {} matching lines call a resolved type: {}; grep 'Type::method' lists the calls to one",
        matched.len(),
        shown.join(", ")
    ))
}

pub(super) fn attach_calls(
    client: &DuckDbClient,
    git: &GitInfo,
    hits: &mut [Hit],
    matchers: &[&RegexMatcher],
) -> Result<()> {
    let mut sources_by_file: HashMap<String, Vec<String>> = HashMap::new();
    let sources: BTreeSet<i64> = hits
        .iter()
        .filter(|hit| !hit.context)
        .filter_map(|hit| hit.def.as_ref().map(|def| def.id))
        .collect();
    if sources.is_empty() {
        return Ok(());
    }

    let callees = callees_by_source(client, git, &sources)?;
    for hit in hits.iter_mut().filter(|hit| !hit.context) {
        let Some(def) = &hit.def else {
            continue;
        };
        let Some(targets) = callees.get(&def.id) else {
            continue;
        };

        let mut matched = Vec::new();
        for matcher in matchers {
            matcher.find_iter(hit.text.as_bytes(), |found| {
                matched.push(found.start()..found.end());
                true
            })?;
        }

        for called in CALLED_NAME.captures_iter(&hit.text) {
            let Some(name) = called.get(1) else {
                continue;
            };
            let searched = matched
                .iter()
                .any(|span| span.start < name.end() && name.start() < span.end);
            let declared = hit.line == def.start && name.as_str() == def.name;
            if !searched || declared {
                continue;
            }

            let labels: BTreeSet<&String> = targets
                .iter()
                .filter(|(target, _)| target == name.as_str())
                .map(|(_, label)| label)
                .collect();
            let Some(&label) = labels.first().filter(|_| labels.len() == 1) else {
                continue;
            };

            let source = sources_by_file
                .entry(hit.file.clone())
                .or_insert_with(|| read_lines(&git.repo_path.join(&hit.file)));
            if receivers(source, def.start, def.end, name.as_str()).len() > 1 {
                continue;
            }
            if !hit.calls.contains(label) {
                hit.calls.push(label.clone());
            }
        }
    }
    Ok(())
}

fn callees_by_source(
    client: &DuckDbClient,
    git: &GitInfo,
    sources: &BTreeSet<i64>,
) -> Result<CalleesBySource> {
    let list = sources
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let batches = client.query_arrow_json(
        CALLEES,
        &[
            git.project_id.into(),
            git.commit_sha.clone().into(),
            list.into(),
        ],
    )?;
    let (ids, names, fqns, owners) = (
        i64_column(&batches, "source"),
        string_column(&batches, "name"),
        string_column(&batches, "fqn"),
        string_column(&batches, "owner"),
    );

    let mut by_source = CalleesBySource::new();
    for i in 0..ids.len() {
        let label = match owners[i].is_empty() {
            true => short_label(&fqns[i]),
            false => format!("{}::{}", owners[i], names[i]),
        };
        by_source
            .entry(ids[i])
            .or_default()
            .push((names[i].clone(), label));
    }
    Ok(by_source)
}

fn read_lines(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

fn receivers(source: &[String], start: usize, end: usize, name: &str) -> BTreeSet<String> {
    let Ok(call) = regex::Regex::new(&format!(
        r"(?:^|[^A-Za-z0-9_$])({})\s*(?:::<[^()]*>\s*)?\(",
        regex::escape(name)
    )) else {
        return BTreeSet::new();
    };

    let mut found = BTreeSet::new();
    let mut previous = "";
    for line in source.iter().take(end).skip(start.saturating_sub(1)) {
        for site in call.captures_iter(line) {
            let Some(site) = site.get(1) else {
                continue;
            };
            let before = line[..site.start()].trim();
            let before = match before {
                "." | "?." | "::" | "->" => format!("{}{before}", previous.trim()),
                _ => before.to_string(),
            };
            found.insert(receiver_of(&before));
        }
        if !line.trim().is_empty() {
            previous = line;
        }
    }
    found
}

fn receiver_of(before: &str) -> String {
    let member = [".", "?.", "::", "->"]
        .iter()
        .any(|operator| before.ends_with(operator));
    if !member {
        return String::new();
    }

    let receiver: String = before
        .chars()
        .rev()
        .take_while(|c| c.is_alphanumeric() || "_$#@.:?->()[]".contains(*c))
        .collect();
    receiver.chars().rev().collect()
}

fn short_label(path: &str) -> String {
    let parts: Vec<&str> = FQN_SEPARATOR.split(path).collect();
    parts[parts.len().saturating_sub(2)..].join("::")
}
