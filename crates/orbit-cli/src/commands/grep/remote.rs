use std::path::{Path, PathBuf};

use anyhow::Result;
use orbit_search::query_alternatives;

use super::term::Term;
use super::{Options, Output, kind};
use crate::remote::grep::{BLOBS, Budget, Request, Target, graph_kind, searched_kind};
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
    if targets.is_empty()
        && local_paths.is_empty()
        && kinds.iter().any(|kind| remote_only_kind(kind))
    {
        targets.push(Target::Origin(
            repo.map_or_else(|| PathBuf::from("."), Path::to_path_buf),
        ));
    }
    if remote_only {
        anyhow::ensure!(
            local_paths.is_empty(),
            "{} is searched in GitLab, not in {}; name a GitLab project or group with repo:",
            kinds.join(", "),
            local_paths.join(", ")
        );
        route.local.clear();
    } else if !local_paths.is_empty() || !explicit {
        route.local.insert(
            0,
            Local {
                repo: repo.map(Path::to_path_buf),
                paths: local_paths,
            },
        );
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
    let remote_kinds = match searched_kinds(kinds) {
        resolved if resolved.is_empty() => vec![BLOBS],
        resolved => resolved,
    };
    let local_covers_blobs = !route.local.is_empty() && remote_kinds.as_slice() == [BLOBS];
    for target in targets.drain(..) {
        if local_covers_blobs && matches!(target, Target::Project(_)) {
            continue;
        }
        route.remote.push(Request {
            target,
            keywords: keywords.clone(),
            kinds: remote_kinds.clone(),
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
        fixed: options.fixed || searched_kinds(kinds).iter().any(|kind| *kind != BLOBS),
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

fn remote_only_kind(kind: &str) -> bool {
    !kind.eq_ignore_ascii_case("File") && searched_kind(kind).is_some()
}

fn every_kind_hosted(kinds: &[String]) -> bool {
    let hosted = kind::resolve(kinds, &[])
        .map(|resolved| resolved.hosted)
        .unwrap_or_default();
    kinds.iter().all(|kind| {
        remote_only_kind(kind) || hosted.iter().any(|node| node.eq_ignore_ascii_case(kind))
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

    fn routed_to_project(query: &str, kind_list: &[&str]) -> Result<Route> {
        let checkouts = Checkouts {
            exists: &|_| false,
            indexed: &Vec::new,
        };
        route(
            Some(query),
            None,
            vec!["my-group/my-project".into()],
            &kinds(kind_list),
            &Options::default(),
            checkouts,
            &Budget::default(),
        )
    }

    #[test]
    fn regex_without_a_kind_is_not_sent_to_gitlab() {
        let err = routed_to_project("jest.mock", &[]).unwrap_err();
        assert!(err.to_string().contains("needs a plain search"), "{err}");
    }

    #[test]
    fn code_kind_with_a_dot_is_not_sent_to_gitlab() {
        let err = routed_to_project("foo.bar", &["Definition"]).unwrap_err();
        assert!(err.to_string().contains("needs a plain search"), "{err}");
    }

    #[test]
    fn regex_on_blob_kind_is_not_forced_literal() {
        let route = routed("alpha.*marker", &["blob"], &Options::default());
        assert!(route.remote.is_empty());
        assert_eq!(route.local.len(), 1);

        let err = routed_to_project("alpha.*marker", &["blob"]).unwrap_err();
        assert!(err.to_string().contains("needs a plain search"), "{err}");
    }

    #[test]
    fn fixed_flag_searches_blob_kind_as_text() {
        let options = Options {
            fixed: true,
            ..Options::default()
        };
        let route = routed("alpha.*marker", &["blob"], &options);
        assert_eq!(route.remote.len(), 1);
        assert_eq!(route.remote[0].keywords, vec!["alpha.*marker"]);
    }

    #[test]
    fn only_gitlab_kinds_force_literal_matching() {
        let options = Options::default();
        assert!(!gitlab_text_options(&[], &options).fixed);
        assert!(!gitlab_text_options(&kinds(&["Definition"]), &options).fixed);
        assert!(!gitlab_text_options(&kinds(&["blobs"]), &options).fixed);
        assert!(!gitlab_text_options(&kinds(&["File"]), &options).fixed);
        assert!(gitlab_text_options(&kinds(&["WorkItem"]), &options).fixed);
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

    fn none_checkouts<'a>(
        exists: &'a dyn Fn(&str) -> bool,
        indexed: &'a dyn Fn() -> Vec<(PathBuf, String, String)>,
    ) -> Checkouts<'a> {
        Checkouts { exists, indexed }
    }

    #[test]
    fn plain_remote_target_defaults_to_blobs_scope() {
        let exists = |_: &str| false;
        let indexed = || Vec::new();
        let routed = route(
            Some("alpha|beta"),
            None,
            vec!["my-group/my-project".into()],
            &[],
            &Options::default(),
            none_checkouts(&exists, &indexed),
            &Budget::default(),
        )
        .unwrap();
        assert!(routed.local.is_empty());
        assert_eq!(routed.remote.len(), 1);
        assert_eq!(routed.remote[0].kinds, vec![BLOBS]);
        assert_eq!(routed.remote[0].keywords, vec!["alpha", "beta"]);
    }

    #[test]
    fn blob_qualifier_routes_to_origin_and_file_qualifier_stays_local() {
        let exists = |_: &str| false;
        let indexed = || Vec::new();

        let blobs = route(
            Some("ci"),
            None,
            vec![],
            &["blobs".into()],
            &Options::default(),
            none_checkouts(&exists, &indexed),
            &Budget::default(),
        )
        .unwrap();
        assert!(blobs.local.is_empty());
        assert_eq!(blobs.remote.len(), 1);
        assert_eq!(blobs.remote[0].kinds, vec![BLOBS]);
        assert!(matches!(blobs.remote[0].target, Target::Origin(_)));

        let local_file = route(
            Some("ci"),
            None,
            vec![],
            &["File".into()],
            &Options::default(),
            none_checkouts(&exists, &indexed),
            &Budget::default(),
        )
        .unwrap();
        assert_eq!(local_file.local.len(), 1);
        assert!(local_file.remote.is_empty());
    }

    #[test]
    fn indexed_checkout_skips_redundant_remote_blobs_only_for_unqualified_search() {
        let exists = |_: &str| false;
        let indexed = || {
            vec![(
                PathBuf::from("/tmp/my-project"),
                "gitlab.com".into(),
                "my-group/my-project".into(),
            )]
        };

        let plain = route(
            Some("ci"),
            None,
            vec!["my-group/my-project".into()],
            &[],
            &Options::default(),
            none_checkouts(&exists, &indexed),
            &Budget::default(),
        )
        .unwrap();
        assert_eq!(plain.local.len(), 1);
        assert!(plain.remote.is_empty());

        let mrs = route(
            Some("ci"),
            None,
            vec!["my-group/my-project".into()],
            &["MergeRequest".into()],
            &Options::default(),
            none_checkouts(&exists, &indexed),
            &Budget::default(),
        )
        .unwrap();
        assert!(mrs.local.is_empty());
        assert_eq!(mrs.remote.len(), 1);
        assert_eq!(mrs.remote[0].kinds, vec!["MergeRequest"]);

        let file_rows = route(
            Some("ci"),
            None,
            vec!["my-group/my-project".into()],
            &["File".into()],
            &Options::default(),
            none_checkouts(&exists, &indexed),
            &Budget::default(),
        )
        .unwrap();
        assert_eq!(file_rows.local.len(), 1);
        assert!(file_rows.remote.is_empty());
    }

    #[test]
    fn hosted_kind_with_local_path_returns_clear_error() {
        let exists = |path: &str| path == "src";
        let indexed = || Vec::new();
        let err = route(
            Some("ci"),
            None,
            vec!["src".into()],
            &["blobs".into()],
            &Options::default(),
            none_checkouts(&exists, &indexed),
            &Budget::default(),
        )
        .unwrap_err();
        let message = err.to_string();
        assert!(message.contains("searched in GitLab"), "{message}");
        assert!(message.contains("src"), "{message}");
    }
}
