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

const CALLEES: &str = "SELECT e.source_id AS source, d.name AS name, d.fqn AS fqn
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

pub(super) fn attach_calls(
    client: &DuckDbClient,
    git: &GitInfo,
    hits: &mut [Hit],
    matchers: &[&RegexMatcher],
) -> Result<()> {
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
    let (ids, names, fqns) = (
        i64_column(&batches, "source"),
        string_column(&batches, "name"),
        string_column(&batches, "fqn"),
    );

    let mut by_source = CalleesBySource::new();
    for i in 0..ids.len() {
        by_source
            .entry(ids[i])
            .or_default()
            .push((names[i].clone(), short_label(&fqns[i])));
    }
    Ok(by_source)
}

fn short_label(path: &str) -> String {
    let parts: Vec<&str> = FQN_SEPARATOR.split(path).collect();
    parts[parts.len().saturating_sub(2)..].join("::")
}
