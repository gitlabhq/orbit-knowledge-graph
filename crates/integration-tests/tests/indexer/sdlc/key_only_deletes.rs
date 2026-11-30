use std::time::Instant;

use arrow::array::{StringArray, UInt64Array};
use integration_testkit::t;
use orbit_arrow::ArrowUtils;

use crate::indexer::common::{
    TestContext, entity_handler_with_batch_size, handler_context, namespace_envelope,
};

const DEFAULT_JOBS: u64 = 20_000;
const PAGE_SIZE: u64 = 50_000;
const DELETE_EVERY: u64 = 10;
const JOB_EDGE_KINDS: [(&str, &str, &str); 6] = [
    ("IN_PROJECT", "Job", "Project"),
    ("HAS_JOB", "Stage", "Job"),
    ("HAS_JOB", "Pipeline", "Job"),
    ("IN_PIPELINE", "Job", "Pipeline"),
    ("TRIGGERED", "User", "Job"),
    ("RUNS_ON", "Job", "Runner"),
];

fn job_count() -> u64 {
    std::env::var("KEY_ONLY_DELETE_JOBS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_JOBS)
}

fn live_job_columns(replicated_at: &str) -> String {
    format!(
        "number + 1, 1, 1000 + number % 50, 2000 + number % 20, 7, 1 + number % 10, 9, \
         'Ci::Build', 'job', 'success', 'main', false, '1/100/7/', '{replicated_at}', '{replicated_at}'"
    )
}

const LIVE_JOB_COLUMN_NAMES: &str = "id, partition_id, stage_id, commit_id, project_id, user_id, \
     runner_id, type, name, status, ref, allow_failure, traversal_path, \
     _siphon_replicated_at, _siphon_watermark";

async fn index_jobs(ctx: &TestContext) {
    entity_handler_with_batch_size(ctx, "Job", PAGE_SIZE)
        .await
        .handle(handler_context(), namespace_envelope(1, 100))
        .await
        .expect("Job handler should succeed");
}

async fn live_job_edges(ctx: &TestContext) -> Vec<(String, String, String, u64)> {
    let result = ctx
        .query(&format!(
            "SELECT relationship_kind, source_kind, target_kind, count() AS edges \
             FROM {} FINAL \
             WHERE (source_kind = 'Job' OR target_kind = 'Job') AND _deleted = false \
             GROUP BY relationship_kind, source_kind, target_kind \
             ORDER BY relationship_kind, source_kind, target_kind",
            t("gl_ci_edge")
        ))
        .await;
    let mut rows = Vec::new();
    for batch in &result {
        let kinds = ArrowUtils::get_column_by_name::<StringArray>(batch, "relationship_kind")
            .expect("relationship_kind");
        let sources =
            ArrowUtils::get_column_by_name::<StringArray>(batch, "source_kind").expect("source");
        let targets =
            ArrowUtils::get_column_by_name::<StringArray>(batch, "target_kind").expect("target");
        let edges = ArrowUtils::get_column_by_name::<UInt64Array>(batch, "edges").expect("edges");
        for row in 0..batch.num_rows() {
            rows.push((
                kinds.value(row).to_string(),
                sources.value(row).to_string(),
                targets.value(row).to_string(),
                edges.value(row),
            ));
        }
    }
    rows
}

fn expected_job_edges(jobs: u64) -> Vec<(String, String, String, u64)> {
    let mut rows: Vec<_> = JOB_EDGE_KINDS
        .iter()
        .map(|(kind, source, target)| {
            (
                kind.to_string(),
                source.to_string(),
                target.to_string(),
                jobs,
            )
        })
        .collect();
    rows.sort();
    rows
}

pub async fn key_only_job_deletes_remove_the_edges_of_every_deleted_job(ctx: &TestContext) {
    let jobs = job_count();
    let deleted = jobs.div_ceil(DELETE_EVERY);
    ctx.execute(&format!(
        "INSERT INTO siphon_p_ci_builds ({LIVE_JOB_COLUMN_NAMES}) \
         SELECT {} FROM numbers({jobs})",
        live_job_columns("2024-01-15 11:00:00")
    ))
    .await;
    index_jobs(ctx).await;
    assert_eq!(live_job_edges(ctx).await, expected_job_edges(jobs));

    ctx.execute(&format!(
        "INSERT INTO {} (key, watermark, cursor_values, _version) \
         VALUES ('ns.100.Job', '2024-01-20 12:00:00.000000', 'null', now64(6))",
        t("checkpoint")
    ))
    .await;
    ctx.execute(&format!(
        "INSERT INTO siphon_p_ci_builds ({LIVE_JOB_COLUMN_NAMES}) \
         SELECT {} FROM numbers({jobs}) WHERE number % {} = 0",
        live_job_columns("2024-01-20 17:00:00"),
        DELETE_EVERY * 2
    ))
    .await;
    ctx.execute(&format!(
        "INSERT INTO siphon_p_ci_builds \
         (id, partition_id, traversal_path, _siphon_deleted, _siphon_replicated_at, _siphon_watermark) \
         SELECT number + 1, 1, '1/100/7/', true, '2024-01-20 18:00:00', '2024-01-20 18:00:00' \
         FROM numbers({jobs}) WHERE number % {DELETE_EVERY} = 0"
    ))
    .await;

    let started = Instant::now();
    index_jobs(ctx).await;
    eprintln!(
        "key-only deletes: {deleted} of {jobs} jobs in {:.2}s",
        started.elapsed().as_secs_f64()
    );

    assert_eq!(
        live_job_edges(ctx).await,
        expected_job_edges(jobs - deleted),
        "every edge of the {deleted} deleted jobs must be gone, and no other edge"
    );
}
