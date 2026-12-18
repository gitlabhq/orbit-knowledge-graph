use std::path::{Path, PathBuf};

use anyhow::Result;
use orbit_search::query_alternatives;

use super::term::Term;
use super::{Options, Output, kind};
use crate::remote::grep::{Budget, Request, Target, graph_kind, searched_kind};
use crate::remote::token;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Local {
    pub(super) repo: Option<PathBuf>,
    pub(super) paths: Vec<String>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Route {
    pub(super) local: Vec<Local>,
    pub(super) remote: Vec<Request>,
    pub(super) skipped: Vec<String>,
}

pub(super) struct Checkouts<'a> {
    pub(super) exists: &'a dyn Fn(&str) -> bool,
    pub(super) indexed: &'a dyn Fn() -> Vec<(PathBuf, String, String)>,
}

#[derive(Debug, PartialEq, Eq)]
enum PathTarget {
    Local(String),
    GitLab(Target),
}

fn classify(path: &str, exists: &dyn Fn(&str) -> bool) -> PathTarget {
    if let Some(typed) = token::typed(path) {
        if typed.names("Project") {
            return PathTarget::GitLab(Target::ProjectId(typed.id));
        }
        if typed.names("Group") {
            return PathTarget::GitLab(Target::GroupId(typed.id));
        }
    }
    let named = token::is_url(path) || token::is_namespace_path(path);
    match !exists(path) && named {
        true => PathTarget::GitLab(Target::Namespace(path.to_string())),
        false => PathTarget::Local(path.to_string()),
    }
}

pub(super) fn route(
    query: Option<&str>,
    repo: Option<&Path>,
    paths: Vec<String>,
    kinds: &[String],
    options: &Options,
    checkouts: Checkouts<'_>,
    budget: &Budget,
) -> Result<Route> {
    let (mut local_paths, mut targets) = (Vec::new(), Vec::new());
    for path in paths {
        match classify(&path, checkouts.exists) {
            PathTarget::Local(path) => local_paths.push(path),
            PathTarget::GitLab(target) => targets.push(target),
        }
    }
    let mut route = Route::default();
    if targets.iter().any(|t| matches!(t, Target::Namespace(_))) {
        let indexed = (checkouts.indexed)();
        for target in &mut targets {
            let Target::Namespace(path) = target else {
                continue;
            };
            if let Some((checkout, _, full_path)) = indexed.iter().find(|(_, host, full_path)| {
                token::namespace(path, host).eq_ignore_ascii_case(full_path)
            }) {
                route.local.push(Local {
                    repo: Some(checkout.clone()),
                    paths: Vec::new(),
                });
                *target = Target::Project(full_path.clone());
            }
        }
    }
    if let Some(kind) = kinds.iter().find(|kind| graph_kind(kind).is_some()) {
        return graph_route(query, repo, targets, local_paths, kind, options, budget);
    }
    let searchable = searchable(query, kinds, &gitlab_text_options(kinds, options));
    let remote_only = searchable.is_some() && !kinds.is_empty() && every_kind_hosted(kinds);
    let explicit = !targets.is_empty();
    if targets.is_empty() && local_paths.is_empty() && !searched_kinds(kinds).is_empty() {
        targets.push(Target::Origin(
            repo.map_or_else(|| PathBuf::from("."), Path::to_path_buf),
        ));
    }
    if !local_paths.is_empty() || !explicit {
        route.local.insert(
            0,
            Local {
                repo: repo.map(Path::to_path_buf),
                paths: local_paths,
            },
        );
    }
    if remote_only {
        route.local.clear();
    }
    let Some(keywords) = searchable else {
        let named: Vec<String> = targets
            .iter()
            .filter(|target| target.explicit())
            .map(target_name)
            .collect();
        let reason = format!(
            "GitLab search of {} needs a plain search: literal terms without -l, -c, -q, -v, \
             -g, -t, or a code kind such as def:",
            named.join(", ")
        );
        anyhow::ensure!(named.is_empty() || !route.local.is_empty(), "{reason}");
        if !named.is_empty() {
            route.skipped.push(reason);
        }
        return Ok(route);
    };
    for target in targets.drain(..) {
        route.remote.push(Request {
            target,
            keywords: keywords.clone(),
            kinds: searched_kinds(kinds),
            graph: None,
            budget: budget.clone(),
        });
    }
    Ok(route)
}

fn graph_route(
    query: Option<&str>,
    repo: Option<&Path>,
    mut targets: Vec<Target>,
    local_paths: Vec<String>,
    kind: &str,
    options: &Options,
    budget: &Budget,
) -> Result<Route> {
    let launcher = crate::commands::setup::spec::launcher();
    let entity = graph_kind(kind).unwrap_or(kind);
    anyhow::ensure!(
        local_paths.is_empty(),
        "{entity} is searched in GitLab, not in {}; name a GitLab project or group with repo:",
        local_paths.join(", ")
    );
    let literal = Options {
        fixed: true,
        ..options.clone()
    };
    let keywords = searchable(query, &[], &literal)
        .filter(|_| !options.word)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "{entity} search matches text inside fields, without -w, -l, -c, -q, -v, -g, or -t; use `{launcher} query`"
            )
        })?;
    if targets.is_empty() {
        targets.push(Target::Origin(
            repo.map_or_else(|| PathBuf::from("."), Path::to_path_buf),
        ));
    }
    let remote = targets
        .into_iter()
        .map(|target| Request {
            target,
            keywords: keywords.clone(),
            kinds: Vec::new(),
            graph: Some(kind.to_string()),
            budget: budget.clone(),
        })
        .collect();
    Ok(Route {
        remote,
        ..Route::default()
    })
}

fn target_name(target: &Target) -> String {
    match target {
        Target::Origin(_) => "origin".into(),
        Target::Project(path) | Target::Namespace(path) => path.clone(),
        Target::ProjectId(id) => format!("Project[{id}]"),
        Target::GroupId(id) => format!("Group[{id}]"),
    }
}

fn gitlab_text_options(kinds: &[String], options: &Options) -> Options {
    Options {
        fixed: options.fixed || !searched_kinds(kinds).is_empty(),
        ..options.clone()
    }
}

fn searchable(query: Option<&str>, kinds: &[String], options: &Options) -> Option<Vec<String>> {
    let filtered =
        !options.globs.is_empty() || !options.types.is_empty() || !options.types_not.is_empty();
    if options.output != Output::Lines || options.invert || filtered {
        return None;
    }
    if !kinds.is_empty() && searched_kinds(kinds).is_empty() {
        return None;
    }
    let keywords: Vec<String> = query_alternatives(query?)
        .ok()?
        .into_iter()
        .filter(|alternative| options.fixed || !Term::parse(alternative).is_regex())
        .collect();
    (!keywords.is_empty()).then_some(keywords)
}

fn searched_kinds(kinds: &[String]) -> Vec<&'static str> {
    let mut searched: Vec<&'static str> = Vec::new();
    for kind in kinds.iter().filter_map(|kind| searched_kind(kind)) {
        if !searched.contains(&kind) {
            searched.push(kind);
        }
    }
    searched
}

fn every_kind_hosted(kinds: &[String]) -> bool {
    let hosted = kind::resolve(kinds, &[])
        .map(|resolved| resolved.hosted)
        .unwrap_or_default();
    kinds.iter().all(|kind| {
        searched_kind(kind).is_some() || hosted.iter().any(|node| node.eq_ignore_ascii_case(kind))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(list: &[&str]) -> Vec<String> {
        list.iter().map(|kind| kind.to_string()).collect()
    }

    fn routed(query: &str, kind_list: &[&str], options: &Options) -> Route {
        let checkouts = Checkouts {
            exists: &|_| false,
            indexed: &Vec::new,
        };
        route(
            Some(query),
            None,
            Vec::new(),
            &kinds(kind_list),
            options,
            checkouts,
            &Budget::default(),
        )
        .unwrap()
    }

    #[test]
    fn dotted_terms_search_gitlab_kinds_literally() {
        for (query, kind, searched) in [
            ("jest.mock", "WorkItem", "WorkItem"),
            ("v1.13", "MergeRequest", "MergeRequest"),
            ("README.md", "MergeRequest", "MergeRequest"),
        ] {
            let route = routed(query, &[kind], &Options::default());
            assert!(route.local.is_empty(), "{query}");
            assert_eq!(route.remote.len(), 1, "{query}");
            assert_eq!(route.remote[0].keywords, vec![query.to_string()]);
            assert_eq!(route.remote[0].kinds, vec![searched]);
        }
    }

    #[test]
    fn regex_without_a_kind_stays_local() {
        let route = routed("jest.mock", &[], &Options::default());
        assert!(route.remote.is_empty());
        assert_eq!(route.local.len(), 1);
    }

    #[test]
    fn code_kind_with_a_dot_stays_local() {
        let route = routed("foo.bar", &["Definition"], &Options::default());
        assert!(route.remote.is_empty());
        assert_eq!(route.local.len(), 1);
    }

    #[test]
    fn file_filters_and_output_modes_still_block_gitlab_search() {
        let globbed = Options {
            globs: vec!["*.js".into()],
            ..Options::default()
        };
        let counting = Options {
            output: Output::Count,
            ..Options::default()
        };
        let quiet = Options {
            output: Output::Quiet,
            ..Options::default()
        };
        let inverted = Options {
            invert: true,
            ..Options::default()
        };
        for options in [globbed, counting, quiet, inverted] {
            let route = routed("jest", &["WorkItem"], &options);
            assert!(route.remote.is_empty());
        }
    }
}
