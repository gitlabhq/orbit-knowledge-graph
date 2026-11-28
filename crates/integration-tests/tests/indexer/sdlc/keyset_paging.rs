use arrow::array::{Int64Array, StringArray, UInt64Array};
use futures::StreamExt;
use integration_testkit::t;
use orbit_arrow::ArrowUtils;

use crate::indexer::common::{
    TestContext, entity_handler_with_batch_size, handler_context, namespace_envelope,
};

const PAGE_SIZE: u64 = 2;

const SESSIONS: [(i64, &str, &str); 9] = [
    (0, "1/100/1000/", "2024-01-15 10:00:01.000000"),
    (1, "1/100/1000/", "2024-01-15 10:00:00.000000"),
    (2, "1/100/1000/", "2024-01-15 10:00:00.000000"),
    (3, "1/100/1000/", "2024-01-15 10:00:00.500000"),
    (4, "1/100/1000/", "2024-01-15 10:00:00.500000"),
    (5, "1/100/1000/", "2024-01-15 10:00:00.500001"),
    (6, "1/100/1000/", "2024-01-15 10:00:00.500002"),
    (8, "1/100/1001/", "2024-01-14 09:00:00.250000"),
    (7, "1/100/1001/", "2024-01-14 09:00:00.250000"),
];

async fn seed_sessions(ctx: &TestContext) {
    for (id, traversal_path, started_at) in SESSIONS {
        ctx.execute(&format!(
            "INSERT INTO siphon_ai_governance_sessions \
             (id, namespace_id, project_id, workflow_id, source, flow_type, session_started_at, \
              created_at, updated_at, traversal_path, _siphon_replicated_at, _siphon_watermark) \
             VALUES ({id}, 100, 1000, {id}, 0, 'chat', '{started_at}', '{started_at}', \
                     '{started_at}', '{traversal_path}', '2024-01-15 11:00:00', '2024-01-15 11:00:00')"
        ))
        .await;
    }
}

async fn indexed_session_ids(ctx: &TestContext) -> Vec<i64> {
    let result = ctx
        .query(&format!(
            "SELECT id FROM {} ORDER BY id",
            t("gl_agent_session")
        ))
        .await;
    let ids = ArrowUtils::get_column_by_name::<Int64Array>(&result[0], "id").expect("id column");
    (0..ids.len()).map(|i| ids.value(i)).collect()
}

async fn index_agent_sessions(ctx: &TestContext) {
    entity_handler_with_batch_size(ctx, "AgentSession", PAGE_SIZE)
        .await
        .handle(handler_context(), namespace_envelope(1, 100))
        .await
        .expect("AgentSession handler should succeed");
}

fn expected_ids() -> Vec<i64> {
    let mut ids: Vec<i64> = SESSIONS.iter().map(|(id, ..)| *id).collect();
    ids.sort();
    ids
}

pub async fn agent_sessions_page_by_sort_key_without_skips_or_duplicates(ctx: &TestContext) {
    seed_sessions(ctx).await;

    index_agent_sessions(ctx).await;

    let indexed = indexed_session_ids(ctx).await;
    assert_eq!(
        indexed,
        expected_ids(),
        "paging 9 rows two at a time must neither skip nor repeat a session"
    );
}

pub async fn agent_sessions_resume_from_a_saved_cursor(ctx: &TestContext) {
    seed_sessions(ctx).await;
    ctx.execute(&format!(
        "INSERT INTO {} (key, watermark, cursor_values, _version) \
         VALUES ('ns.100.AgentSession', '2024-01-20 12:00:00.000000', \
                 '{{\"c\":[\"1/100/1000/\",\"2024-01-15 10:00:00.500000\",\"3\"]}}', \
                 '2024-01-20 12:00:00.000000')",
        t("checkpoint")
    ))
    .await;

    index_agent_sessions(ctx).await;

    assert_eq!(
        indexed_session_ids(ctx).await,
        vec![0, 4, 5, 6, 7, 8],
        "resume must continue strictly after the checkpointed (path, started_at, id)"
    );
}

pub async fn agent_sessions_restart_when_the_saved_cursor_has_the_old_sort_key_arity(
    ctx: &TestContext,
) {
    seed_sessions(ctx).await;
    ctx.execute(&format!(
        "INSERT INTO {} (key, watermark, cursor_values, _version) \
         VALUES ('ns.100.AgentSession', '2024-01-20 12:00:00.000000', \
                 '{{\"c\":[\"1/100/1000/\",\"3\"]}}', '2024-01-20 12:00:00.000000')",
        t("checkpoint")
    ))
    .await;

    index_agent_sessions(ctx).await;

    assert_eq!(
        indexed_session_ids(ctx).await,
        expected_ids(),
        "a cursor that no longer fits the sort key must restart the window, not panic"
    );
}

const WIDE_PAGE_SIZE: u64 = 12_000;
const WIDE_PARTS: u64 = 4;
const WIDE_ROWS_PER_PART: u64 = 30_000;
const REPLAY_BLOCK_SIZE: u64 = 1_000;

async fn seed_wide_findings_in_overlapping_parts(ctx: &TestContext) {
    ctx.execute("SYSTEM STOP MERGES siphon_security_findings")
        .await;
    for part in 0..WIDE_PARTS {
        ctx.execute(&format!(
            "INSERT INTO siphon_security_findings \
             (id, scan_id, scanner_id, severity, uuid, finding_data, project_id, traversal_path, \
              _siphon_replicated_at, _siphon_watermark) \
             SELECT number * {WIDE_PARTS} + {part}, 1, 1, 5, generateUUIDv4(), \
                    concat('{{\"name\":\"n\",\"description\":\"', repeat('d', 2000), '\"}}'), \
                    1000, '1/100/1000/', '2024-01-15 11:00:00', '2024-01-15 11:00:00' \
             FROM numbers({WIDE_ROWS_PER_PART})"
        ))
        .await;
    }
}

async fn u64_values(ctx: &TestContext, sql: &str, columns: &[&str]) -> Vec<u64> {
    let result = ctx.query(sql).await;
    columns
        .iter()
        .map(|column| {
            ArrowUtils::get_column_by_name::<UInt64Array>(&result[0], column)
                .unwrap_or_else(|| panic!("{column} column"))
                .value(0)
        })
        .collect()
}

async fn index_wide_findings(ctx: &TestContext) {
    seed_wide_findings_in_overlapping_parts(ctx).await;
    entity_handler_with_batch_size(ctx, "Finding", WIDE_PAGE_SIZE)
        .await
        .handle(handler_context(), namespace_envelope(1, 100))
        .await
        .expect("Finding handler should succeed");
    ctx.execute("SYSTEM FLUSH LOGS").await;
}

pub async fn finding_pages_read_wide_columns_only_for_the_returned_rows(ctx: &TestContext) {
    index_wide_findings(ctx).await;

    let indexed = u64_values(
        ctx,
        &format!("SELECT uniqExact(id) AS ids FROM {}", t("gl_finding")),
        &["ids"],
    )
    .await;
    assert_eq!(indexed, vec![WIDE_PARTS * WIDE_ROWS_PER_PART]);

    let pages = u64_values(
        ctx,
        "SELECT count() AS pages, sum(read_bytes) AS read_bytes, sum(result_bytes) AS result_bytes \
         FROM system.query_log \
         WHERE type = 'QueryFinish' AND current_database = currentDatabase() \
           AND query LIKE '%FROM siphon_security_findings%LIMIT%' \
           AND query NOT LIKE '%system.query_log%' AND result_rows > 0",
        &["pages", "read_bytes", "result_bytes"],
    )
    .await;
    let [page_count, read_bytes, result_bytes] = pages[..] else {
        panic!("three page statistics");
    };
    assert_eq!(
        page_count,
        (WIDE_PARTS * WIDE_ROWS_PER_PART).div_ceil(WIDE_PAGE_SIZE - 1)
    );
    assert!(
        read_bytes < 3 * result_bytes,
        "pages read {read_bytes} bytes to return {result_bytes} bytes"
    );
}

pub async fn finding_pages_honor_max_block_size(ctx: &TestContext) {
    index_wide_findings(ctx).await;

    let logged = ctx
        .query(
            "SELECT query, toJSONString(Settings) AS settings, result_rows FROM system.query_log \
             WHERE type = 'QueryFinish' AND current_database = currentDatabase() \
               AND query LIKE '%FROM siphon_security_findings%LIMIT%' \
               AND query NOT LIKE '%system.query_log%' AND result_rows > 0 \
             ORDER BY result_rows DESC LIMIT 1",
        )
        .await;
    let text = |column| {
        ArrowUtils::get_column_by_name::<StringArray>(&logged[0], column)
            .unwrap_or_else(|| panic!("{column} column"))
            .value(0)
            .to_string()
    };
    let page_rows = ArrowUtils::get_column_by_name::<UInt64Array>(&logged[0], "result_rows")
        .expect("result_rows column")
        .value(0);
    let settings: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&text("settings")).expect("settings JSON");

    let mut stream = ctx
        .create_client()
        .query(&text("query"))
        .with_settings(
            settings
                .into_iter()
                .filter(|(name, _)| {
                    !name.ends_with("block_size") && !name.ends_with("block_size_bytes")
                })
                .map(|(name, value)| (name, value.as_str().unwrap_or_default().to_string())),
        )
        .fetch_arrow_streamed(Some(REPLAY_BLOCK_SIZE))
        .await
        .expect("replayed page");
    let mut rows = 0;
    while let Some(batch) = stream.next().await {
        let batch_rows = batch.expect("replayed batch").num_rows() as u64;
        assert!(
            batch_rows <= REPLAY_BLOCK_SIZE,
            "a {page_rows}-row page returned a {batch_rows}-row block with max_block_size {REPLAY_BLOCK_SIZE}"
        );
        rows += batch_rows;
    }
    assert_eq!(rows, page_rows);
}

const ORDERED_PAGE_SIZE: u64 = 100_000;
const ORDERED_PARTS: u64 = 12;
const ORDERED_ROWS_PER_PART: u64 = 100_000;

pub async fn finding_pages_do_not_read_ahead_in_every_part(ctx: &TestContext) {
    ctx.execute("SYSTEM STOP MERGES siphon_security_findings")
        .await;
    for part in 0..ORDERED_PARTS {
        ctx.execute(&format!(
            "INSERT INTO siphon_security_findings \
             (id, scan_id, scanner_id, severity, uuid, finding_data, project_id, traversal_path, \
              _siphon_replicated_at, _siphon_watermark) \
             SELECT number * {ORDERED_PARTS} + {part}, 1, 1, 5, generateUUIDv4(), \
                    '{{\"name\":\"n\"}}', 1000, '1/100/1000/', '2024-01-15 11:00:00', \
                    '2024-01-15 11:00:00' \
             FROM numbers({ORDERED_ROWS_PER_PART})"
        ))
        .await;
    }

    entity_handler_with_batch_size(ctx, "Finding", ORDERED_PAGE_SIZE)
        .await
        .handle(handler_context(), namespace_envelope(1, 100))
        .await
        .expect("Finding handler should succeed");

    ctx.execute("SYSTEM FLUSH LOGS").await;
    let pages = u64_values(
        ctx,
        "SELECT sum(read_rows) AS rows_read, sum(result_rows) AS rows_returned \
         FROM system.query_log \
         WHERE type = 'QueryFinish' AND current_database = currentDatabase() \
           AND query LIKE '%FROM siphon_security_findings%LIMIT%' \
           AND query NOT LIKE '%system.query_log%' AND result_rows > 0",
        &["rows_read", "rows_returned"],
    )
    .await;
    let [read_rows, result_rows] = pages[..] else {
        panic!("two page statistics");
    };
    assert_eq!(result_rows, ORDERED_PARTS * ORDERED_ROWS_PER_PART);
    assert!(
        read_rows < 8 * result_rows,
        "pages read {read_rows} rows to return {result_rows} rows"
    );
}

async fn seed_tombstone(ctx: &TestContext, id: i64) {
    let (_, traversal_path, started_at) = SESSIONS
        .iter()
        .find(|(session, ..)| *session == id)
        .expect("tombstone targets a seeded session");
    ctx.execute(&format!(
        "INSERT INTO siphon_ai_governance_sessions \
         (id, session_started_at, traversal_path, _siphon_replicated_at, _siphon_watermark, \
          _siphon_deleted) \
         VALUES ({id}, '{started_at}', '{traversal_path}', '2024-01-15 12:00:00', \
                 '2024-01-15 12:00:00', true)"
    ))
    .await;
}

pub async fn full_load_hides_sessions_whose_newest_version_is_an_unmerged_tombstone(
    ctx: &TestContext,
) {
    ctx.execute("SYSTEM STOP MERGES siphon_ai_governance_sessions")
        .await;
    ctx.execute(&format!("SYSTEM STOP MERGES {}", t("gl_agent_session")))
        .await;
    seed_sessions(ctx).await;
    for id in [2, 5, 6] {
        seed_tombstone(ctx, id).await;
    }

    entity_handler_with_batch_size(ctx, "AgentSession", 100)
        .await
        .handle(handler_context(), namespace_envelope(1, 100))
        .await
        .expect("AgentSession handler should succeed");

    let result = ctx
        .query(&format!(
            "SELECT id FROM {} FINAL WHERE _deleted = false ORDER BY id",
            t("gl_agent_session")
        ))
        .await;
    let ids = ArrowUtils::get_column_by_name::<Int64Array>(&result[0], "id").expect("id column");
    assert_eq!(
        (0..ids.len()).map(|i| ids.value(i)).collect::<Vec<_>>(),
        vec![0, 1, 3, 4, 7, 8],
        "a session with a newer tombstone in another part must not be readable as live"
    );
}

pub async fn a_tombstone_behind_a_page_boundary_still_hides_its_session(ctx: &TestContext) {
    ctx.execute("SYSTEM STOP MERGES siphon_ai_governance_sessions")
        .await;
    ctx.execute(&format!("SYSTEM STOP MERGES {}", t("gl_agent_session")))
        .await;
    seed_tombstone(ctx, 5).await;
    seed_sessions(ctx).await;
    for id in [2, 3] {
        seed_tombstone(ctx, id).await;
    }

    index_agent_sessions(ctx).await;

    let result = ctx
        .query(&format!(
            "SELECT id FROM {} FINAL WHERE _deleted = false ORDER BY id",
            t("gl_agent_session")
        ))
        .await;
    let ids = ArrowUtils::get_column_by_name::<Int64Array>(&result[0], "id").expect("id column");
    assert_eq!(
        (0..ids.len()).map(|i| ids.value(i)).collect::<Vec<_>>(),
        vec![0, 1, 4, 6, 7, 8],
        "a tombstone that the page limit cut off must still reach the graph"
    );
}
