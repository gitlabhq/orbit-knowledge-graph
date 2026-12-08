mod first_pass;
mod keyset_paging;
mod partitioning;

use std::sync::Arc;

use super::common::scenarios::SdlcScenarioHandlers;
use super::common::{GRAPH_SCHEMA_SQL, SIPHON_SCHEMA_SQL, TestContext};
use integration_testkit::run_subtests;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn scenario_indexing() {
    let ctx = TestContext::new(&[SIPHON_SCHEMA_SQL, *GRAPH_SCHEMA_SQL]).await;
    integration_testkit::scenario::run_dir(
        &ctx,
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/indexer/scenarios/sdlc"),
        Arc::new(SdlcScenarioHandlers),
    )
    .await;
}

#[tokio::test]
async fn global_indexing() {
    let ctx = TestContext::new(&[SIPHON_SCHEMA_SQL, *GRAPH_SCHEMA_SQL]).await;
    run_subtests!(
        &ctx,
        partitioning::partitioned_initial_load_indexes_all_rows_and_consolidates,
        partitioning::retry_skips_completed_resumes_in_progress_and_pins_watermark,
        partitioning::unfinished_partition_blocks_parent_consolidation,
        partitioning::present_parent_takes_single_pull_path_and_honors_floor,
        partitioning::span_smaller_than_partition_count_falls_back_to_single_run,
        partitioning::an_unreachable_checkpoint_store_backs_off_the_partitioned_load,
        partitioning::an_unreachable_graph_writer_backs_off_the_partitioned_load,
        first_pass::completed_first_pass_resets_attempts_and_sets_indexed_at,
        first_pass::unfinished_first_pass_counts_each_attempt_with_a_session_query_cache,
        first_pass::incremental_run_keeps_indexed_at_and_ends_with_zero_attempts,
        first_pass::missing_destination_table_still_fails_the_run,
        first_pass::stale_page_write_after_completion_keeps_indexed_at,
        first_pass::tombstoned_key_does_not_resurrect_an_old_completion,
    );
}

#[tokio::test]
async fn keyset_paging() {
    let ctx = TestContext::new(&[SIPHON_SCHEMA_SQL, *GRAPH_SCHEMA_SQL]).await;
    run_subtests!(
        &ctx,
        keyset_paging::agent_sessions_page_by_sort_key_without_skips_or_duplicates,
        keyset_paging::full_load_hides_sessions_whose_newest_version_is_an_unmerged_tombstone,
        keyset_paging::pages_keep_every_version_of_their_last_key,
        keyset_paging::agent_sessions_resume_from_a_saved_cursor,
        keyset_paging::agent_sessions_restart_when_the_saved_cursor_has_the_old_sort_key_arity,
        keyset_paging::finding_pages_read_wide_columns_only_for_the_returned_rows,
        keyset_paging::finding_pages_honor_max_block_size,
        keyset_paging::finding_pages_do_not_read_ahead_in_every_part,
    );
}

#[tokio::test]
async fn namespace_indexing() {
    let ctx = TestContext::new(&[SIPHON_SCHEMA_SQL, *GRAPH_SCHEMA_SQL]).await;
    run_subtests!(
        &ctx,
        partitioning::namespaced_entities_partition_by_id_within_scope,
    );
}
