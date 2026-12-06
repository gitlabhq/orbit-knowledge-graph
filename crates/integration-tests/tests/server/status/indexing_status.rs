use std::sync::Arc;

use integration_testkit::{run_subtests_shared, t};
use orbit_server::indexing_status::{IndexingStatusService, Phase, ProjectCoverage, ScopeStatus};
use orbit_utils::traversal_path::TraversalPath;

use super::fixtures::{
    FAILED_FIRST_PASS, PAGING_FIRST_PASS, STALE_FIRST_PASS, pinned_schema, seed_namespaces,
    seed_plans, seed_project_gap, use_production_query_settings,
};
use crate::common::{GRAPH_SCHEMA_SQL, TestContext};

#[tokio::test]
async fn indexing_status() {
    use_production_query_settings();
    let ctx = TestContext::new(&[*GRAPH_SCHEMA_SQL]).await;
    seed_namespaces(&ctx).await;
    seed_gaps(&ctx).await;

    run_subtests_shared!(
        &ctx,
        ready_when_every_plan_and_project_completed,
        ready_survives_an_incremental_cursor,
        syncing_while_a_first_pass_pages,
        syncing_while_a_started_first_pass_has_no_page_yet,
        syncing_when_only_some_plans_have_checkpoints,
        not_started_without_checkpoints,
        partition_checkpoints_are_ignored,
        domain_syncs_while_an_edge_plan_feeding_it_pages,
        domain_syncs_while_a_derived_plan_feeding_it_pages,
        source_code_follows_project_coverage,
        source_code_waits_for_its_sdlc_plans,
        organization_path_is_unknown,
        unreadable_checkpoints_are_unknown,
        tombstone_clears_the_completion,
        many_scopes_in_request_order,
        projects_count_distinct_ids,
        plan_with_all_attempts_used_is_a_gap,
        plan_without_a_write_for_two_hours_is_a_gap,
        project_with_all_attempts_used_is_a_gap,
        gap_does_not_end_syncing_while_a_plan_pages,
        indexed_project_is_no_longer_a_gap,
        source_code_waits_for_the_project_list,
        only_the_default_branch_counts,
        last_completed_at_is_the_oldest_plan_completion,
        no_last_completed_at_while_a_first_pass_pages,
        phase_reads_a_checkpoint_written_after_the_previous_read,
        a_plan_whose_source_table_is_missing_is_left_out,
        a_domain_stays_listed_until_every_plan_is_source_unavailable,
        a_root_outside_the_allowlist_is_excluded,
        an_allowlisted_root_keeps_its_phase_beside_an_excluded_one,
    );
}

async fn seed_gaps(ctx: &TestContext) {
    seed_plans(ctx, 130, &[("MergeRequest", FAILED_FIRST_PASS)]).await;
    seed_plans(ctx, 131, &[("MergeRequest", STALE_FIRST_PASS)]).await;
    seed_plans(ctx, 134, &[]).await;
    seed_project_gap(ctx, 134, 1340).await;
    seed_plans(ctx, 135, &[("MergeRequest", PAGING_FIRST_PASS)]).await;
    seed_project_gap(ctx, 135, 1350).await;
    seed_plans(ctx, 136, &[]).await;
    seed_project_gap(ctx, 136, 1360).await;
    seed_plans(ctx, 137, &[("Project", PAGING_FIRST_PASS)]).await;
    seed_plans(ctx, 138, &[]).await;

    ctx.execute(&format!(
        "INSERT INTO {} (id, name, visibility_level, traversal_path) VALUES
         (1370, 'Listed Late Project', 'public', '2/137/1370/'),
         (1380, 'Feature Branch Project', 'public', '2/138/1380/')",
        t("gl_project")
    ))
    .await;
    ctx.execute(&format!(
        "INSERT INTO {} (traversal_path, project_id, branch, last_task_id, indexed_at, is_default_branch, _version) VALUES
         ('2/136/1360/', 1360, 'main', 2, now(), true, now64(6) + INTERVAL 1 SECOND),
         ('2/137/1370/', 1370, 'main', 1, now(), true, now64(6)),
         ('2/138/1380/', 1380, 'feature', 1, now(), false, now64(6))",
        t("code_indexing_checkpoint")
    ))
    .await;
}

async fn remove_plan(ctx: &TestContext, root: i64, plan: &str) {
    ctx.execute(&format!(
        "INSERT INTO {} (key, watermark, cursor_values, _version, _deleted) VALUES
         ('ns.{root}.{plan}', now(), '', now64(6) + INTERVAL 1 SECOND, true)",
        t("checkpoint")
    ))
    .await;
}

async fn read(ctx: &TestContext, scopes: &[&str]) -> Vec<ScopeStatus> {
    let scopes: Vec<TraversalPath> = scopes
        .iter()
        .map(|s| TraversalPath::new_unchecked(*s))
        .collect();
    IndexingStatusService::new(Arc::new(ctx.create_client()))
        .read_scope_statuses(&pinned_schema(), &scopes)
        .await
}

async fn read_with_allowlist(
    ctx: &TestContext,
    scopes: &[&str],
    root_namespace_allowlist: Vec<i64>,
) -> Vec<ScopeStatus> {
    let scopes: Vec<TraversalPath> = scopes
        .iter()
        .map(|s| TraversalPath::new_unchecked(*s))
        .collect();
    IndexingStatusService::new(Arc::new(ctx.create_client()))
        .with_root_namespace_allowlist(root_namespace_allowlist)
        .read_scope_statuses(&pinned_schema(), &scopes)
        .await
}

async fn a_root_outside_the_allowlist_is_excluded(ctx: &TestContext) {
    let status = read_with_allowlist(ctx, &["1/112/"], vec![100])
        .await
        .remove(0);

    assert_eq!(status.phase, Phase::Excluded);
    assert_eq!(status.sdlc_phase, Phase::Excluded);
    assert_eq!(status.code_phase, Some(Phase::Excluded));
    assert_eq!(status.last_completed_at, None);
    assert_eq!(status.projects, ProjectCoverage::default());
    assert!(!status.domains.is_empty());
    assert!(status.domains.iter().all(|d| d.phase == Phase::Excluded));
}

async fn an_allowlisted_root_keeps_its_phase_beside_an_excluded_one(ctx: &TestContext) {
    let statuses = read_with_allowlist(ctx, &["1/112/", "1/100/"], vec![100]).await;

    assert_eq!(statuses[0].phase, Phase::Excluded);
    assert_eq!(statuses[1].sdlc_phase, Phase::Ready);
}

async fn read_one(ctx: &TestContext, scope: &str) -> ScopeStatus {
    read(ctx, &[scope]).await.remove(0)
}

fn domain_phase(status: &ScopeStatus, domain: &str) -> Phase {
    status
        .domains
        .iter()
        .find(|d| d.name == domain)
        .unwrap_or_else(|| panic!("domain '{domain}' not found"))
        .phase
}

fn entity_phase(status: &ScopeStatus, entity: &str) -> Option<Phase> {
    status
        .domains
        .iter()
        .flat_map(|d| &d.entities)
        .find(|e| e.name == entity)
        .unwrap_or_else(|| panic!("entity '{entity}' not found"))
        .phase
}

async fn ready_when_every_plan_and_project_completed(ctx: &TestContext) {
    let status = read_one(ctx, "1/112/").await;

    assert_eq!(status.phase, Phase::Ready);
    assert_eq!(status.sdlc_phase, Phase::Ready);
    assert_eq!(status.code_phase, Some(Phase::Ready));
    assert!(status.domains.iter().all(|d| d.phase == Phase::Ready));
}

async fn ready_survives_an_incremental_cursor(ctx: &TestContext) {
    let status = read_one(ctx, "1/100/").await;

    assert_eq!(status.sdlc_phase, Phase::Ready);
    assert_eq!(entity_phase(&status, "Note"), Some(Phase::Ready));
}

async fn syncing_while_a_first_pass_pages(ctx: &TestContext) {
    let status = read_one(ctx, "1/101/").await;

    assert_eq!(status.phase, Phase::Syncing);
    assert_eq!(status.sdlc_phase, Phase::Syncing);
    assert_eq!(domain_phase(&status, "code_review"), Phase::Syncing);
    assert_eq!(domain_phase(&status, "plan"), Phase::Ready);
    assert_eq!(
        domain_phase(&status, "core"),
        Phase::Ready,
        "the IN_PROJECT edges of MergeRequest belong to code_review, not core"
    );
    assert_eq!(domain_phase(&status, "ci"), Phase::Ready);
    assert_eq!(entity_phase(&status, "MergeRequest"), Some(Phase::Syncing));
    assert_eq!(entity_phase(&status, "WorkItem"), Some(Phase::Ready));
}

async fn syncing_while_a_started_first_pass_has_no_page_yet(ctx: &TestContext) {
    let status = read_one(ctx, "1/109/").await;

    assert_eq!(status.sdlc_phase, Phase::Syncing);
    assert_eq!(entity_phase(&status, "MergeRequest"), Some(Phase::Syncing));
}

async fn syncing_when_only_some_plans_have_checkpoints(ctx: &TestContext) {
    let status = read_one(ctx, "1/106/").await;

    assert_eq!(status.sdlc_phase, Phase::Syncing);
    assert_eq!(domain_phase(&status, "core"), Phase::Syncing);
    assert_eq!(domain_phase(&status, "plan"), Phase::NotStarted);
    assert_eq!(entity_phase(&status, "Project"), Some(Phase::Ready));
}

async fn not_started_without_checkpoints(ctx: &TestContext) {
    let status = read_one(ctx, "1/102/").await;

    assert_eq!(status.phase, Phase::NotStarted);
    assert_eq!(status.sdlc_phase, Phase::NotStarted);
    assert_eq!(status.code_phase, None);
    assert_eq!(
        entity_phase(&status, "MergeRequest"),
        Some(Phase::NotStarted)
    );
}

async fn partition_checkpoints_are_ignored(ctx: &TestContext) {
    let status = read_one(ctx, "1/104/").await;

    assert_eq!(status.sdlc_phase, Phase::Ready);
    assert_eq!(domain_phase(&status, "ci"), Phase::Ready);
}

async fn domain_syncs_while_an_edge_plan_feeding_it_pages(ctx: &TestContext) {
    let status = read_one(ctx, "1/105/").await;

    assert_eq!(
        domain_phase(&status, "core"),
        Phase::Syncing,
        "MEMBER_OF points at Group and Project"
    );
    assert_eq!(entity_phase(&status, "Project"), Some(Phase::Ready));
    assert_eq!(domain_phase(&status, "ci"), Phase::Ready);
}

async fn domain_syncs_while_a_derived_plan_feeding_it_pages(ctx: &TestContext) {
    let status = read_one(ctx, "1/108/").await;

    assert_eq!(
        domain_phase(&status, "plan"),
        Phase::Syncing,
        "SystemNote emits MENTIONS from WorkItem"
    );
    assert_eq!(entity_phase(&status, "WorkItem"), Some(Phase::Ready));
    assert_eq!(domain_phase(&status, "ci"), Phase::Ready);
}

async fn source_code_follows_project_coverage(ctx: &TestContext) {
    let partial = read_one(ctx, "1/100/").await;
    assert_eq!(partial.code_phase, Some(Phase::Syncing));
    assert_eq!(domain_phase(&partial, "source_code"), Phase::Syncing);
    assert_eq!(entity_phase(&partial, "Definition"), Some(Phase::Syncing));

    let complete = read_one(ctx, "1/101/").await;
    assert_eq!(complete.code_phase, Some(Phase::Ready));
    assert_eq!(domain_phase(&complete, "source_code"), Phase::Ready);
}

async fn source_code_waits_for_its_sdlc_plans(ctx: &TestContext) {
    let status = read_one(ctx, "1/107/").await;

    assert_eq!(status.code_phase, Some(Phase::Ready));
    assert_eq!(domain_phase(&status, "source_code"), Phase::Syncing);
    assert_eq!(entity_phase(&status, "Definition"), Some(Phase::Ready));
    assert_eq!(entity_phase(&status, "Commit"), Some(Phase::Syncing));
}

async fn organization_path_is_unknown(ctx: &TestContext) {
    let status = read_one(ctx, "1/").await;

    assert_eq!(status.phase, Phase::Unknown);
    assert_eq!(status.sdlc_phase, Phase::Unknown);
    assert_eq!(domain_phase(&status, "code_review"), Phase::Unknown);
    assert_eq!(status.last_completed_at, None);
}

async fn unreadable_checkpoints_are_unknown(ctx: &TestContext) {
    let db = ctx.fork("indexing_status_checkpoints_unreadable").await;
    db.execute(&format!("DROP TABLE {}", t("checkpoint"))).await;

    let status = read_one(&db, "1/100/").await;

    assert_eq!(status.phase, Phase::Unknown);
    assert_eq!(status.sdlc_phase, Phase::Unknown);
    assert_eq!(status.code_phase, Some(Phase::Unknown));
    assert_eq!(domain_phase(&status, "source_code"), Phase::Unknown);
    assert_eq!(status.projects.total_known, 2);
}

async fn tombstone_clears_the_completion(ctx: &TestContext) {
    let db = ctx.fork("indexing_status_tombstone").await;
    seed_plans(&db, 121, &[]).await;
    remove_plan(&db, 121, "MergeRequest").await;

    let status = read_one(&db, "1/121/").await;

    assert_eq!(
        entity_phase(&status, "MergeRequest"),
        Some(Phase::NotStarted)
    );
    assert_eq!(status.sdlc_phase, Phase::Syncing);
}

async fn many_scopes_in_request_order(ctx: &TestContext) {
    let statuses = read(ctx, &["1/101/", "1/100/", "1/100/1000/"]).await;

    let scopes: Vec<&str> = statuses.iter().map(|s| s.scope.as_str()).collect();
    assert_eq!(scopes, ["1/101/", "1/100/", "1/100/1000/"]);
    assert_eq!(statuses[0].sdlc_phase, Phase::Syncing);
    assert_eq!(statuses[1].sdlc_phase, Phase::Ready);
    assert_eq!(statuses[2].sdlc_phase, Phase::Ready);
    assert_eq!(
        statuses[1].projects,
        ProjectCoverage {
            indexed: 1,
            gaps: 0,
            total_known: 2
        }
    );
    assert_eq!(
        statuses[2].projects,
        ProjectCoverage {
            indexed: 1,
            gaps: 0,
            total_known: 1
        }
    );
}

async fn projects_count_distinct_ids(ctx: &TestContext) {
    let db = ctx.fork("indexing_status_projects_distinct_ids").await;
    db.execute(&format!(
        "INSERT INTO {} (id, name, visibility_level, traversal_path, _version, _deleted) VALUES
         (9500, 'Dup Project', 'public', '1/100/9500/', '2024-01-01 00:00:00', false),
         (9500, 'Dup Project Renamed', 'public', '1/100/9500/', '2024-06-01 00:00:00', false)",
        t("gl_project")
    ))
    .await;

    let status = read_one(&db, "1/").await;

    assert_eq!(
        status.projects,
        ProjectCoverage {
            indexed: 4,
            gaps: 0,
            total_known: 6
        }
    );
}

async fn a_plan_whose_source_table_is_missing_is_left_out(ctx: &TestContext) {
    let status = read_one(ctx, "1/141/").await;

    assert!(status.domains.iter().all(|domain| domain.name != "agents"));
    assert_eq!(domain_phase(&status, "code_review"), Phase::Ready);
    assert_eq!(status.sdlc_phase, Phase::Ready);
    assert_eq!(status.phase, Phase::Ready);
    assert!(status.last_completed_at.is_some());
}

async fn a_domain_stays_listed_until_every_plan_is_source_unavailable(ctx: &TestContext) {
    let no_checkpoints = read_one(ctx, "1/102/").await;
    assert_eq!(domain_phase(&no_checkpoints, "agents"), Phase::NotStarted);

    let one_plan_left = read_one(ctx, "1/143/").await;
    assert_eq!(domain_phase(&one_plan_left, "agents"), Phase::Ready);
    assert_eq!(entity_phase(&one_plan_left, "AgentSession"), None);
    assert_eq!(one_plan_left.phase, Phase::Ready);
}

async fn plan_with_all_attempts_used_is_a_gap(ctx: &TestContext) {
    let status = read_one(ctx, "2/130/").await;

    assert_eq!(entity_phase(&status, "MergeRequest"), Some(Phase::Error));
    assert_eq!(domain_phase(&status, "code_review"), Phase::Error);
    assert_eq!(domain_phase(&status, "plan"), Phase::Ready);
    assert_eq!(status.phase, Phase::Error);
}

async fn plan_without_a_write_for_two_hours_is_a_gap(ctx: &TestContext) {
    let status = read_one(ctx, "2/131/").await;

    assert_eq!(entity_phase(&status, "MergeRequest"), Some(Phase::Error));
    assert_eq!(status.sdlc_phase, Phase::Error);
}

async fn project_with_all_attempts_used_is_a_gap(ctx: &TestContext) {
    let status = read_one(ctx, "2/134/").await;

    assert_eq!(
        status.projects,
        ProjectCoverage {
            indexed: 0,
            gaps: 1,
            total_known: 1
        }
    );
    assert_eq!(status.code_phase, Some(Phase::Error));
    assert_eq!(domain_phase(&status, "source_code"), Phase::Error);
    assert_eq!(status.phase, Phase::Error);
}

async fn gap_does_not_end_syncing_while_a_plan_pages(ctx: &TestContext) {
    let status = read_one(ctx, "2/135/").await;

    assert_eq!(status.projects.gaps, 1);
    assert_eq!(domain_phase(&status, "source_code"), Phase::Error);
    assert_eq!(domain_phase(&status, "code_review"), Phase::Syncing);
    assert_eq!(status.phase, Phase::Syncing);
}

async fn indexed_project_is_no_longer_a_gap(ctx: &TestContext) {
    let status = read_one(ctx, "2/136/").await;

    assert_eq!(
        status.projects,
        ProjectCoverage {
            indexed: 1,
            gaps: 0,
            total_known: 1
        }
    );
    assert_eq!(status.phase, Phase::Ready);
}

async fn source_code_waits_for_the_project_list(ctx: &TestContext) {
    let status = read_one(ctx, "2/137/").await;

    assert_eq!(status.projects.indexed, status.projects.total_known);
    assert_eq!(status.code_phase, Some(Phase::Syncing));
    assert_eq!(entity_phase(&status, "Project"), Some(Phase::Syncing));
}

async fn only_the_default_branch_counts(ctx: &TestContext) {
    let status = read_one(ctx, "2/138/").await;

    assert_eq!(
        status.projects,
        ProjectCoverage {
            indexed: 0,
            gaps: 0,
            total_known: 1
        }
    );
    assert_eq!(status.code_phase, Some(Phase::NotStarted));
}

async fn last_completed_at_is_the_oldest_plan_completion(ctx: &TestContext) {
    let status = read_one(ctx, "1/113/").await;

    assert_eq!(
        status.last_completed_at,
        Some("2026-01-01T00:00:00Z".parse().unwrap())
    );
}

async fn no_last_completed_at_while_a_first_pass_pages(ctx: &TestContext) {
    let status = read_one(ctx, "1/101/").await;

    assert_eq!(status.last_completed_at, None);
}

async fn phase_reads_a_checkpoint_written_after_the_previous_read(ctx: &TestContext) {
    let db = ctx.fork("indexing_status_read_after_write").await;
    let before = read_one(&db, "1/101/").await.sdlc_phase;
    db.execute(&format!(
        "INSERT INTO {} (key, watermark, cursor_values, indexed_at, attempts, _version) VALUES
         ('ns.101.MergeRequest', now(), 'null', now(), 0, now64(6) + INTERVAL 1 SECOND)",
        t("checkpoint")
    ))
    .await;
    let after = read_one(&db, "1/101/").await.sdlc_phase;

    assert_eq!((before, after), (Phase::Syncing, Phase::Ready));
}
