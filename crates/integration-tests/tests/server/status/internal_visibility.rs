use std::sync::Arc;

use indexer::schema::version::SCHEMA_VERSION;
use integration_testkit::{GRAPH_SCHEMA_SQL, TestContext, t};
use orbit_server::auth::{ExactGrantPolicy, restrict_exact_grants};
use orbit_server::path_visibility::PathVisibilityCache;
use query_engine::compiler::SecurityContext;

use crate::server::internal_visibility::{caller_context, seed_internal_group_with_private_repo};

fn status_caller_context(
    cache: &PathVisibilityCache,
    internal_access: bool,
    member_paths: &[&str],
) -> SecurityContext {
    restrict_exact_grants(
        caller_context(cache, internal_access, member_paths),
        ExactGrantPolicy::Status,
    )
}

use crate::server::status::fixtures::pinned_schema;

#[tokio::test]
async fn status_rpcs_count_only_visible_groups_and_projects_for_non_members() {
    use orbit_server::indexing_status::IndexingStatusService;
    use orbit_server::item_counts::ItemCountService;
    use orbit_utils::traversal_path::TraversalPath;

    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    seed_internal_group_with_private_repo(&ctx).await;
    let client = Arc::new(ctx.create_client());
    let cache = PathVisibilityCache::new();
    cache.refresh(&client, *SCHEMA_VERSION).await.unwrap();
    let scopes = [TraversalPath::new_unchecked("1/100/")];
    let schema = pinned_schema();
    let items = ItemCountService::new(Arc::clone(&client));
    let indexing = IndexingStatusService::new(Arc::clone(&client));

    let outsider = status_caller_context(&cache, true, &[]);
    let counts = items
        .count_items(&schema, &outsider, &scopes)
        .await
        .unwrap();
    let counts = &counts[0].counts;
    assert_eq!(counts.get("Group"), Some(&1));
    assert_eq!(counts.get("Project"), Some(&1));
    for hidden in ["WorkItem", "Definition", "MergeRequest"] {
        assert!(!counts.contains_key(hidden), "{hidden} leaked: {counts:?}");
    }
    let statuses = indexing
        .read_scope_statuses(&schema, &scopes, &outsider)
        .await;
    assert_eq!(statuses[0].projects.total_known, 1);

    let member = status_caller_context(&cache, true, &["1/100/1002/"]);
    let counts = items.count_items(&schema, &member, &scopes).await.unwrap();
    assert_eq!(counts[0].counts.get("Project"), Some(&2));
    assert_eq!(counts[0].counts.get("Definition").copied().unwrap_or(0), 0);
    let statuses = indexing
        .read_scope_statuses(&schema, &scopes, &member)
        .await;
    assert_eq!(statuses[0].projects.total_known, 2);

    let member_only = status_caller_context(&cache, false, &["1/100/1002/"]);
    let scopes = [TraversalPath::new_unchecked("1/100/1002/")];
    let counts = items
        .count_items(&schema, &member_only, &scopes)
        .await
        .unwrap();
    assert_eq!(counts[0].counts.get("Project"), Some(&1));
}

#[tokio::test]
async fn status_rpcs_stay_membership_only_when_the_cache_grants_nothing() {
    use orbit_server::indexing_status::IndexingStatusService;
    use orbit_server::item_counts::ItemCountService;
    use orbit_utils::traversal_path::TraversalPath;

    let ctx = TestContext::dedicated(&[&GRAPH_SCHEMA_SQL]).await;
    seed_internal_group_with_private_repo(&ctx).await;
    ctx.execute(&format!(
        "INSERT INTO {} (id, name, visibility_level, full_path, created_at, updated_at, archived, last_activity_at, traversal_path, _version, _deleted) VALUES \
         (2001, 'private-root-proj', 'private', 'private-root/p1', now(), now(), false, now(), '1/200/2001/', now64(6), false)",
        t("gl_project")
    ))
    .await;
    let client = Arc::new(ctx.create_client());
    let empty_cache = PathVisibilityCache::new();
    let schema = pinned_schema();
    let items = ItemCountService::new(Arc::clone(&client));
    let indexing = IndexingStatusService::new(Arc::clone(&client));
    let member = status_caller_context(&empty_cache, true, &["1/100/1001/"]);

    let scopes = [
        TraversalPath::new_unchecked("1/200/"),
        TraversalPath::new_unchecked("1/"),
        TraversalPath::new_unchecked("1/100/"),
        TraversalPath::new_unchecked("1/100/1001/"),
    ];
    let statuses = indexing
        .read_scope_statuses(&schema, &scopes, &member)
        .await;
    let totals: Vec<_> = statuses
        .iter()
        .map(|status| status.projects.total_known)
        .collect();
    assert_eq!(totals, vec![0, 1, 1, 1]);

    let counts = items.count_items(&schema, &member, &scopes).await.unwrap();
    let work_items = |index: usize| counts[index].counts.get("WorkItem").copied();
    assert_eq!(work_items(0), None);
    assert!(work_items(3).is_some());
    assert_eq!(work_items(1), work_items(3));
    assert_eq!(work_items(2), work_items(3));

    let group_member = status_caller_context(&empty_cache, true, &["1/100/"]);
    let statuses = indexing
        .read_scope_statuses(&schema, &scopes[3..], &group_member)
        .await;
    let totals: Vec<_> = statuses
        .iter()
        .map(|status| status.projects.total_known)
        .collect();
    assert_eq!(totals, vec![1]);
}
