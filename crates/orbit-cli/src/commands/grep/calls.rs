use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use anyhow::Result;
use duckdb_client::{DuckDbClient, i64_column, string_column};
use grep_matcher::Matcher;
use grep_regex::RegexMatcher;

use super::Options;
use super::rank::is_test;
use super::scan::{self, Hit};
use super::term::Term;
use crate::workspace::GitInfo;

type CalleesBySource = HashMap<i64, Vec<(String, String)>>;

macro_rules! owner_column {
    () => {
        "COALESCE((
    SELECT o.name FROM gl_definition o
    WHERE o.project_id = d.project_id AND o.commit_sha = d.commit_sha
      AND o.file_path = d.file_path AND o.id <> d.id
      AND lower(o.definition_type) IN ('class', 'enum', 'impl', 'interface', 'struct', 'trait')
      AND o.start_line <= d.start_line AND d.end_line <= o.end_line
    ORDER BY o.end_line - o.start_line
    LIMIT 1
  ), '') AS owner"
    };
}

const CALLEES: &str = concat!(
    "SELECT e.source_id AS source, d.name AS name, d.fqn AS fqn, ",
    owner_column!(),
    "
FROM gl_edge e
JOIN gl_definition d ON d.id = e.target_id
WHERE e.relationship_kind = 'CALLS' AND e.source_kind = 'Definition'
  AND e.target_kind = 'Definition' AND d.project_id = ?1 AND d.commit_sha = ?2
  AND e.source_id IN (SELECT unnest(string_split(?3, ','))::BIGINT)"
);

const DEFINITIONS_NAMED: &str = concat!(
    "SELECT d.name AS name, d.fqn AS fqn, ",
    owner_column!(),
    "
FROM gl_definition d
WHERE d.project_id = ?1 AND d.commit_sha = ?2
  AND d.name IN (SELECT unnest(string_split(?3, ',')))"
);

const MEMBER: &str = r"(?:\.|&\.|::|->)\s*";
const CALL_ARGUMENTS: &str = r"\s*(?:::<[^()]*>\s*)?\(";

static IDENTIFIER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"[A-Za-z_][A-Za-z0-9_]*\b[?!]?").expect("valid identifier regex")
});

static ESCAPE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"\\(.)").expect("valid escape regex"));

static NAME_CHAIN: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"[A-Za-z_][A-Za-z0-9_]*(?:(?:::|\.|#)[A-Za-z_][A-Za-z0-9_]*[?!]?)+")
        .expect("valid name chain regex")
});

static FQN_SEPARATOR: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"::|[.#/\\]").expect("valid separator regex"));

const CALLERS: &str = concat!(
    "SELECT d.name AS name, d.file_path AS file, CAST(d.start_line AS BIGINT) AS line, ",
    owner_column!(),
    "
FROM gl_edge e
JOIN gl_definition d ON d.id = e.source_id
WHERE e.relationship_kind = 'CALLS' AND e.target_id = ?1 AND e.source_kind = 'Definition'
  AND d.project_id = ?2 AND d.commit_sha = ?3
ORDER BY d.file_path, d.start_line"
);

const CALLABLE_KINDS: &[&str] = &["function", "method", "constructor", "property"];
const CALLERS_MAX_DEFINITIONS: usize = 5;
const CALLERS_SHOWN: usize = 20;
const CALLERS_SHOWN_EACH: usize = 10;

const SUMMARY_MIN_MATCHES: usize = 10;
const SUMMARY_TYPES: usize = 5;

pub(super) struct Qualified {
    labels: Vec<String>,
    sites: Option<RegexMatcher>,
    call_shaped: Option<regex::Regex>,
}

impl Qualified {
    pub(super) fn from_terms(terms: &[Term], options: &Options) -> Result<Self> {
        match options.invert {
            true => Self::from_labels(Vec::new()),
            false => Self::from_labels(type_qualified_labels(terms)),
        }
    }

    pub(super) fn defined_in(self, client: &DuckDbClient, git: &GitInfo) -> Result<Self> {
        if self.labels.is_empty() {
            return Ok(self);
        }

        let names: BTreeSet<&str> = self
            .labels
            .iter()
            .filter_map(|label| label.rsplit("::").next())
            .collect();
        let list = names.into_iter().collect::<Vec<_>>().join(",");
        let batches = client.query_arrow_json(
            DEFINITIONS_NAMED,
            &[
                git.project_id.into(),
                git.commit_sha.clone().into(),
                list.into(),
            ],
        )?;
        let (names, fqns, owners) = (
            string_column(&batches, "name"),
            string_column(&batches, "fqn"),
            string_column(&batches, "owner"),
        );

        let mut defined = BTreeSet::new();
        for i in 0..names.len() {
            defined.insert(label_of(&owners[i], &names[i], &fqns[i]));
        }
        let labels = self
            .labels
            .into_iter()
            .filter(|label| defined.contains(label))
            .collect();
        Self::from_labels(labels)
    }

    pub(super) fn own_sites(&self, sites: Vec<Hit>) -> Vec<Hit> {
        let Some(matcher) = &self.sites else {
            return Vec::new();
        };
        sites
            .into_iter()
            .filter(|hit| matcher.is_match(hit.text.as_bytes()).unwrap_or(false))
            .collect()
    }

    fn from_labels(labels: Vec<String>) -> Result<Self> {
        let names: BTreeSet<String> = labels
            .iter()
            .filter_map(|label| label.rsplit("::").next())
            .map(name_pattern)
            .collect();
        if names.is_empty() {
            return Ok(Self {
                labels,
                sites: None,
                call_shaped: None,
            });
        }

        let any_name = format!("(?:{})", names.into_iter().collect::<Vec<_>>().join("|"));
        Ok(Self {
            labels,
            sites: Some(RegexMatcher::new_line_matcher(&word_pattern(&any_name))?),
            call_shaped: Some(regex::Regex::new(&call_pattern(&any_name))?),
        })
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

            let call_shaped = self
                .call_shaped
                .as_ref()
                .is_some_and(|call| call.is_match(&hit.text));
            unresolved += usize::from(!keep && hit.calls.is_empty() && call_shaped);
            keep
        });

        if unresolved > 0 {
            let names: BTreeSet<&str> = self
                .labels
                .iter()
                .filter_map(|label| label.rsplit("::").next())
                .collect();
            notes.push(format!(
                "{unresolved} more calls to {}( have no resolved type, so they are not shown; \
                 search the bare name to see them",
                names.into_iter().collect::<Vec<_>>().join("(, ")
            ));
        }
    }
}

fn type_qualified_labels(terms: &[Term]) -> Vec<String> {
    let mut labels: Vec<String> = Vec::new();
    for term in terms {
        let unescaped = ESCAPE.replace_all(&term.raw, |found: &regex::Captures| {
            match found.get(1).map(|c| c.as_str()) {
                Some(c) if "bBsSwWdDAzZ<>".contains(c) => " ".to_string(),
                Some(c) => c.to_string(),
                None => String::new(),
            }
        });
        for chain in NAME_CHAIN.find_iter(&unescaped) {
            let parts: Vec<&str> = FQN_SEPARATOR.split(chain.as_str()).collect();
            let [.., owner, method] = parts[..] else {
                continue;
            };
            let label = format!("{owner}::{method}");
            if owner.starts_with(|c: char| c.is_ascii_uppercase()) && !labels.contains(&label) {
                labels.push(label);
            }
        }
    }
    labels
}

pub(super) fn callers(
    client: &DuckDbClient,
    git: &GitInfo,
    hits: &[Hit],
    terms: &[Term],
) -> Result<Vec<String>> {
    let mut defined = Vec::new();
    let mut seen = BTreeSet::new();
    for hit in hits.iter().filter(|hit| !hit.context) {
        let Some(def) = &hit.def else {
            continue;
        };
        let kind = def.kind.to_lowercase();
        let callable =
            CALLABLE_KINDS.contains(&kind.as_str()) && (kind != "property" || def.end > def.start);
        if hit.line == def.start && callable && seen.insert(def.id) {
            defined.push((hit, def));
        }
    }
    let named: Vec<_> = defined
        .iter()
        .copied()
        .filter(|(_, def)| terms.iter().any(|term| term.names(&def.name)))
        .collect();
    if !named.is_empty() {
        defined = named;
    }
    let production: Vec<_> = defined
        .iter()
        .copied()
        .filter(|(hit, _)| !hit.in_tests)
        .collect();
    if !production.is_empty() {
        defined = production;
    }
    if defined.is_empty() || defined.len() > CALLERS_MAX_DEFINITIONS {
        return Ok(Vec::new());
    }

    let shown_each = match defined.len() {
        1 => CALLERS_SHOWN,
        _ => CALLERS_SHOWN_EACH,
    };
    let mut notes = Vec::new();
    for (hit, def) in defined {
        let batches = client.query_arrow_json(
            CALLERS,
            &[
                def.id.into(),
                git.project_id.into(),
                git.commit_sha.clone().into(),
            ],
        )?;
        let (names, files, lines, owners) = (
            string_column(&batches, "name"),
            string_column(&batches, "file"),
            i64_column(&batches, "line"),
            string_column(&batches, "owner"),
        );
        if names.is_empty() {
            continue;
        }

        let mut shown = Vec::new();
        for i in 0..names.len().min(shown_each) {
            let owner = match owners[i].is_empty() {
                true => String::new(),
                false => format!("{}::", owners[i]),
            };
            let mark = if is_test(&files[i]) { " [test]" } else { "" };
            shown.push(format!(
                "{owner}{} ({}:{}){mark}",
                names[i], files[i], lines[i]
            ));
        }
        let rest = match names.len() > shown_each {
            true => format!("; {} more", names.len() - shown_each),
            false => String::new(),
        };
        let target = match &def.owner {
            Some(owner) => format!("{owner}::{}", def.name),
            None => def.name.clone(),
        };
        let unresolved = unresolved_calls(hits, &def.name);
        let check = match unresolved {
            0 => String::new(),
            n => format!(
                ". {n} matching lines call {}( with no resolved type; check them",
                def.name
            ),
        };
        notes.push(format!(
            "the graph resolves {} callers of {target} ({}:{}); calls it could not resolve are not listed: {}{rest}{check}",
            names.len(),
            hit.file,
            def.start,
            shown.join(", ")
        ));
    }
    Ok(notes)
}

fn unresolved_calls(hits: &[Hit], name: &str) -> usize {
    let Ok(call) = regex::Regex::new(&call_pattern(&name_pattern(name))) else {
        return 0;
    };
    hits.iter()
        .filter(|hit| !hit.context && hit.calls.is_empty())
        .filter(|hit| hit.def.as_ref().is_none_or(|def| def.start != hit.line))
        .filter(|hit| call.is_match(&hit.text))
        .count()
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
    let labeled = matched.iter().filter(|hit| !hit.calls.is_empty()).count();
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

        for name in IDENTIFIER.find_iter(&hit.text) {
            let searched = matched
                .iter()
                .any(|span| span.start < name.end() && name.start() < span.end);
            let declared = hit.line == def.start && name.as_str() == def.name;
            let constant = name.as_str().starts_with(|c: char| c.is_ascii_uppercase())
                && !hit.text[name.end()..].trim_start().starts_with('(');
            if !searched || declared || constant {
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
        let label = label_of(&owners[i], &names[i], &fqns[i]);
        by_source
            .entry(ids[i])
            .or_default()
            .push((names[i].clone(), label));
    }
    Ok(by_source)
}

fn label_of(owner: &str, name: &str, fqn: &str) -> String {
    match owner.is_empty() {
        true => short_label(fqn),
        false => format!("{owner}::{name}"),
    }
}

fn call_pattern(name: &str) -> String {
    format!(r"{MEMBER}({name})(?:{CALL_ARGUMENTS})?|(?:^|[^A-Za-z0-9_$.:])({name}){CALL_ARGUMENTS}")
}

fn word_pattern(name: &str) -> String {
    format!(r"(?:^|[^A-Za-z0-9_$])({name})")
}

fn name_pattern(name: &str) -> String {
    let base = name.trim_end_matches(['?', '!']);
    format!(
        r"{}\b{}",
        regex::escape(base),
        regex::escape(&name[base.len()..])
    )
}

fn read_lines(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

fn receivers(source: &[String], start: usize, end: usize, name: &str) -> BTreeSet<String> {
    let Ok(call) = regex::Regex::new(&word_pattern(&name_pattern(name))) else {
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
