use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use clickhouse_client::{ArrowClickHouseClient, ClickHouseError};
use orbit_arrow::ColumnValue;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::LookupError;
use super::client_pool::TenantClientPool;
use super::host_map::TenantRoute;

pub const PIPELINE_TRACE_ID: &str = "pipeline_trace_id";
pub const PIPELINE_TRACE_DURATION: &str = "pipeline_trace_duration";
pub const PIPELINE_TRACE_ERROR_COUNT: &str = "pipeline_trace_error_count";
pub const JOB_SPAN_ID: &str = "job_span_id";
pub const JOB_SPAN_DURATION: &str = "job_span_duration";

const PIPELINE_ID_ATTRIBUTE: &str = "cicd.pipeline.run.id";
const JOB_ID_ATTRIBUTE: &str = "cicd.pipeline.task.run.id";
const PIPELINE_ID_COLUMN: &str = "`attribute_string_cicd$$pipeline$$run$$id`";
const JOB_ID_COLUMN: &str = "`attribute_string_cicd$$pipeline$$task$$run$$id`";
const ATTRIBUTE_MAP_ID: &str = "attributes_string[{attribute:String}]";
const EXPORTED_PIPELINE_SPAN: &str = "startsWith(name, 'pipeline: ')";
const EXPORTED_JOB_SPAN: &str = "startsWith(name, 'job: ')";

const WINDOW_LEAD: i64 = 3_600;
const SPAN_WINDOW_TRAIL: i64 = 3_600;
const SHARED_TRACE_WINDOW_TRAIL: i64 = 86_400;
const WINDOW_MERGE_GAP: i64 = 3_600;
const CONCURRENT_QUERIES_PER_TENANT: usize = 4;
const MAX_WINDOWS_PER_LOOKUP: usize = 8;
const BUCKET_SECONDS: i64 = 1_800;
const MAX_TRACE_RETENTION_CEILING_SECONDS: i64 = 366 * 86_400;
const PROMOTED_COLUMN_RECHECK: Duration = Duration::from_secs(3_600);
const UNKNOWN_IDENTIFIER: &str = "UNKNOWN_IDENTIFIER";

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum TraceLookup {
    PipelineTraceId,
    PipelineTraceDuration,
    PipelineTraceErrorCount,
    JobSpanId,
    JobSpanDuration,
}

impl TraceLookup {
    pub fn from_name(lookup: &str) -> Option<Self> {
        match lookup {
            PIPELINE_TRACE_ID => Some(Self::PipelineTraceId),
            PIPELINE_TRACE_DURATION => Some(Self::PipelineTraceDuration),
            PIPELINE_TRACE_ERROR_COUNT => Some(Self::PipelineTraceErrorCount),
            JOB_SPAN_ID => Some(Self::JobSpanId),
            JOB_SPAN_DURATION => Some(Self::JobSpanDuration),
            _ => None,
        }
    }

    fn id_attribute(self) -> &'static str {
        match self {
            Self::PipelineTraceId | Self::PipelineTraceDuration | Self::PipelineTraceErrorCount => {
                PIPELINE_ID_ATTRIBUTE
            }
            Self::JobSpanId | Self::JobSpanDuration => JOB_ID_ATTRIBUTE,
        }
    }

    fn promoted_id_column(self) -> &'static str {
        match self {
            Self::PipelineTraceId | Self::PipelineTraceDuration | Self::PipelineTraceErrorCount => {
                PIPELINE_ID_COLUMN
            }
            Self::JobSpanId | Self::JobSpanDuration => JOB_ID_COLUMN,
        }
    }

    fn exported_span(self) -> &'static str {
        match self {
            Self::PipelineTraceId | Self::PipelineTraceDuration | Self::PipelineTraceErrorCount => {
                EXPORTED_PIPELINE_SPAN
            }
            Self::JobSpanId | Self::JobSpanDuration => EXPORTED_JOB_SPAN,
        }
    }

    fn window_trail(self) -> i64 {
        match self {
            Self::PipelineTraceErrorCount => SHARED_TRACE_WINDOW_TRAIL,
            Self::PipelineTraceId
            | Self::PipelineTraceDuration
            | Self::JobSpanId
            | Self::JobSpanDuration => SPAN_WINDOW_TRAIL,
        }
    }

    pub fn window(self, key: &TraceKey) -> TimeWindow {
        TimeWindow {
            from_unix: key.started_unix - WINDOW_LEAD,
            to_unix: key.finished_unix + self.window_trail(),
        }
    }

    pub fn column_value(self, raw: String) -> Option<ColumnValue> {
        match self {
            Self::PipelineTraceId | Self::JobSpanId => {
                (!raw.is_empty()).then_some(ColumnValue::String(raw))
            }
            Self::PipelineTraceDuration | Self::JobSpanDuration | Self::PipelineTraceErrorCount => {
                raw.parse::<i64>().ok().map(ColumnValue::Int64)
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum IdSource {
    PromotedColumn,
    AttributeMap,
}

impl IdSource {
    fn expression(self, lookup: TraceLookup) -> &'static str {
        match self {
            Self::PromotedColumn => lookup.promoted_id_column(),
            Self::AttributeMap => ATTRIBUTE_MAP_ID,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceKey {
    pub entity_id: String,
    pub started_unix: i64,
    pub finished_unix: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeWindow {
    pub from_unix: i64,
    pub to_unix: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowBatch {
    pub window: TimeWindow,
    pub ids: Vec<String>,
}

pub fn trace_key(props: &HashMap<String, ColumnValue>) -> Option<TraceKey> {
    let entity_id = props
        .get("id")
        .and_then(|value| value.coerce::<i64>())
        .map(|id| id.to_string())?;

    let started = timestamp(props, "created_at").or_else(|| timestamp(props, "started_at"))?;
    let finished = timestamp(props, "finished_at").unwrap_or(started);

    Some(TraceKey {
        entity_id,
        started_unix: started,
        finished_unix: finished,
    })
}

fn timestamp(props: &HashMap<String, ColumnValue>, name: &str) -> Option<i64> {
    let value = props.get(name)?;

    let seconds = match value {
        ColumnValue::Int64(seconds) => Some(*seconds),
        ColumnValue::String(text) => parse_epoch_seconds(text),
        _ => value.coerce::<i64>(),
    }?;

    (seconds > 0).then_some(seconds)
}

const HYDRATED_FORMATS: [&str; 4] = [
    "%Y-%m-%dT%H:%M:%S%.fZ",
    "%Y-%m-%dT%H:%M:%S%.f",
    "%Y-%m-%d %H:%M:%S%.f",
    "%Y-%m-%d %H:%M:%S",
];

fn parse_epoch_seconds(text: &str) -> Option<i64> {
    if let Ok(seconds) = text.parse::<i64>() {
        return Some(seconds);
    }

    HYDRATED_FORMATS.iter().find_map(|format| {
        chrono::NaiveDateTime::parse_from_str(text, format)
            .ok()
            .map(|parsed| parsed.and_utc().timestamp())
    })
}

fn time_bounds(alias: &str) -> String {
    format!(
        "{alias}ts_bucket_start BETWEEN {{from_bucket:UInt64}} AND {{to_bucket:UInt64}} \
         AND {alias}timestamp BETWEEN fromUnixTimestamp({{from_unix:UInt64}}) \
         AND fromUnixTimestamp({{to_unix:UInt64}})"
    )
}

pub fn build_sql(lookup: TraceLookup, source: IdSource) -> String {
    let id = source.expression(lookup);
    let projection = match lookup {
        TraceLookup::PipelineTraceId => "toString(any(trace_id))",
        TraceLookup::JobSpanId => "any(span_id)",
        TraceLookup::PipelineTraceDuration | TraceLookup::JobSpanDuration => {
            "toString(max(duration_nano))"
        }
        TraceLookup::PipelineTraceErrorCount => return build_error_count_sql(id),
    };

    format!(
        "SELECT {id} AS entity_id, {projection} AS value \
         FROM signoz_index_v3 \
         WHERE {bounds} \
         AND {id} IN {{ids:Array(String)}} \
         AND {exported_span} \
         GROUP BY entity_id",
        bounds = time_bounds(""),
        exported_span = lookup.exported_span()
    )
}

fn build_error_count_sql(id: &str) -> String {
    format!(
        "WITH traces AS ( \
           SELECT {id} AS entity_id, trace_id \
           FROM signoz_index_v3 \
           WHERE {bounds} \
           AND {id} IN {{ids:Array(String)}} \
           AND {exported_span} \
           GROUP BY entity_id, trace_id \
         ) \
         SELECT t.entity_id AS entity_id, toString(uniqExactIf(s.span_id, s.has_error)) AS value \
         FROM signoz_index_v3 AS s \
         INNER JOIN traces AS t ON s.trace_id = t.trace_id \
         WHERE {span_bounds} \
         GROUP BY entity_id",
        bounds = time_bounds(""),
        exported_span = TraceLookup::PipelineTraceErrorCount.exported_span(),
        span_bounds = time_bounds("s.")
    )
}

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_secs() as i64)
        .unwrap_or(0)
}

pub fn window_batches(lookup: TraceLookup, keys: &[TraceKey], now: i64) -> Vec<WindowBatch> {
    let oldest = now - MAX_TRACE_RETENTION_CEILING_SECONDS;
    let mut windows: Vec<(TimeWindow, &str)> = keys
        .iter()
        .map(|key| (lookup.window(key), key.entity_id.as_str()))
        .filter(|(window, _)| window.to_unix >= oldest)
        .collect();
    windows.sort_by_key(|(window, _)| window.from_unix);

    let mut batches: Vec<WindowBatch> = Vec::new();
    for (window, id) in windows {
        match batches.last_mut() {
            Some(batch) if window.from_unix <= batch.window.to_unix + WINDOW_MERGE_GAP => {
                batch.window.to_unix = batch.window.to_unix.max(window.to_unix);
                batch.ids.push(id.to_string());
            }
            _ => batches.push(WindowBatch {
                window,
                ids: vec![id.to_string()],
            }),
        }
    }
    merge_closest_until_capped(batches)
}

fn merge_closest_until_capped(mut batches: Vec<WindowBatch>) -> Vec<WindowBatch> {
    while batches.len() > MAX_WINDOWS_PER_LOOKUP {
        let closest = (1..batches.len())
            .min_by_key(|&i| batches[i].window.from_unix - batches[i - 1].window.to_unix)
            .expect("more than one batch");
        let later = batches.remove(closest);
        let earlier = &mut batches[closest - 1];
        earlier.window.to_unix = earlier.window.to_unix.max(later.window.to_unix);
        earlier.ids.extend(later.ids);
    }
    batches
}

pub fn bucket_bounds(from_unix: i64, to_unix: i64) -> (u64, u64) {
    let from = (from_unix - BUCKET_SECONDS).max(0) / BUCKET_SECONDS * BUCKET_SECONDS;
    let to = (to_unix + BUCKET_SECONDS) / BUCKET_SECONDS * BUCKET_SECONDS;
    (from.max(0) as u64, to.max(0) as u64)
}

fn lacks_promoted_column(error: &ClickHouseError) -> bool {
    error.to_string().contains(UNKNOWN_IDENTIFIER)
}

#[derive(Default)]
struct IdSources {
    by_table: RwLock<HashMap<(String, String), (IdSource, Instant)>>,
}

impl IdSources {
    fn key(route: &TenantRoute) -> (String, String) {
        (route.url(), route.traces_db.clone())
    }

    fn preferred(&self, route: &TenantRoute) -> IdSource {
        let known = self
            .by_table
            .read()
            .expect("id source cache poisoned")
            .get(&Self::key(route))
            .copied();

        match known {
            Some((IdSource::AttributeMap, checked))
                if checked.elapsed() < PROMOTED_COLUMN_RECHECK =>
            {
                IdSource::AttributeMap
            }
            _ => IdSource::PromotedColumn,
        }
    }

    fn record(&self, route: &TenantRoute, source: IdSource) {
        self.by_table
            .write()
            .expect("id source cache poisoned")
            .insert(Self::key(route), (source, Instant::now()));
    }

    fn retain(&self, live: &[TenantRoute]) {
        let keys: std::collections::HashSet<(String, String)> =
            live.iter().map(Self::key).collect();
        self.by_table
            .write()
            .expect("id source cache poisoned")
            .retain(|key, _| keys.contains(key));
    }
}

#[derive(Default)]
struct TenantPermits {
    by_table: RwLock<HashMap<(String, String), Arc<Semaphore>>>,
}

impl TenantPermits {
    fn for_route(&self, route: &TenantRoute) -> Arc<Semaphore> {
        let key = IdSources::key(route);
        if let Some(permits) = self
            .by_table
            .read()
            .expect("tenant permits poisoned")
            .get(&key)
        {
            return Arc::clone(permits);
        }
        Arc::clone(
            self.by_table
                .write()
                .expect("tenant permits poisoned")
                .entry(key)
                .or_insert_with(|| Arc::new(Semaphore::new(CONCURRENT_QUERIES_PER_TENANT))),
        )
    }

    fn retain(&self, live: &[TenantRoute]) {
        let keys: std::collections::HashSet<(String, String)> =
            live.iter().map(IdSources::key).collect();
        self.by_table
            .write()
            .expect("tenant permits poisoned")
            .retain(|key, _| keys.contains(key));
    }
}

#[derive(Default)]
pub struct TenantTraces {
    pool: TenantClientPool,
    id_sources: IdSources,
    permits: TenantPermits,
}

impl TenantTraces {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn retain_routes(&self, live: &[TenantRoute]) {
        self.pool.retain_routes(live);
        self.id_sources.retain(live);
        self.permits.retain(live);
    }

    pub async fn fetch(
        &self,
        route: &TenantRoute,
        lookup: TraceLookup,
        keys: &[TraceKey],
        query_timeout: Duration,
    ) -> Result<HashMap<String, String>, LookupError> {
        let batches = window_batches(lookup, keys, now_unix());
        if batches.is_empty() {
            return Ok(HashMap::new());
        }

        let client = self.pool.traces_client(route);
        let permits = self.permits.for_route(route);
        let preferred = self.id_sources.preferred(route);

        let tenant = TenantQueries {
            client: &client,
            permits: &permits,
            deadline: Instant::now() + query_timeout,
        };
        match tenant.fetch_windows(lookup, preferred, &batches).await {
            Err(LookupError::ClickHouse(e))
                if preferred == IdSource::PromotedColumn && lacks_promoted_column(&e) =>
            {
                self.id_sources.record(route, IdSource::AttributeMap);
                tenant
                    .fetch_windows(lookup, IdSource::AttributeMap, &batches)
                    .await
            }
            result => result,
        }
    }
}

struct TenantQueries<'a> {
    client: &'a ArrowClickHouseClient,
    permits: &'a Semaphore,
    deadline: Instant,
}

impl TenantQueries<'_> {
    async fn fetch_windows(
        &self,
        lookup: TraceLookup,
        source: IdSource,
        batches: &[WindowBatch],
    ) -> Result<HashMap<String, String>, LookupError> {
        let sql = build_sql(lookup, source);
        let queries: Vec<_> = batches
            .iter()
            .map(|batch| {
                bounded_once_permitted(
                    self.permits,
                    self.deadline,
                    fetch_window(self.client, &sql, lookup, source, batch),
                )
            })
            .collect();

        let mut resolved = HashMap::new();
        let mut failure = None;
        for outcome in futures::future::join_all(queries).await {
            match outcome {
                Ok(rows) => resolved.extend(rows),
                Err(e) => failure = Some(more_telling(failure, e)),
            }
        }
        failure.map_or(Ok(resolved), Err)
    }
}

fn more_telling(earlier: Option<LookupError>, later: LookupError) -> LookupError {
    match earlier {
        Some(LookupError::Busy) | None => later,
        Some(earlier) => earlier,
    }
}

async fn bounded_once_permitted<T>(
    permits: &Semaphore,
    deadline: Instant,
    query: impl Future<Output = Result<T, ClickHouseError>>,
) -> Result<T, LookupError> {
    let (_permit, waited) = match permits.try_acquire() {
        Ok(permit) => (permit, false),
        Err(_) => {
            let permit = tokio::time::timeout_at(deadline, permits.acquire())
                .await
                .map_err(|_| LookupError::Busy)?
                .expect("tenant permits are never closed");
            (permit, true)
        }
    };
    match tokio::time::timeout_at(deadline, query).await {
        Ok(result) => result.map_err(LookupError::from),
        Err(_) if waited => Err(LookupError::Busy),
        Err(_) => Err(LookupError::TimedOut),
    }
}

async fn fetch_window(
    client: &ArrowClickHouseClient,
    sql: &str,
    lookup: TraceLookup,
    source: IdSource,
    batch: &WindowBatch,
) -> Result<HashMap<String, String>, ClickHouseError> {
    let (from_bucket, to_bucket) = bucket_bounds(batch.window.from_unix, batch.window.to_unix);

    let mut query = client
        .query(sql)
        .param("from_bucket", from_bucket)
        .param("to_bucket", to_bucket)
        .param("from_unix", batch.window.from_unix.max(0) as u64)
        .param("to_unix", batch.window.to_unix.max(0) as u64)
        .param("ids", &batch.ids);
    if source == IdSource::AttributeMap {
        query = query.param("attribute", lookup.id_attribute());
    }

    Ok(super::rows::two_string_columns(&query.fetch_arrow().await?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(id: i64, created_at: i64, finished_at: Option<i64>) -> HashMap<String, ColumnValue> {
        let mut props = HashMap::new();
        props.insert("id".to_string(), ColumnValue::Int64(id));
        props.insert("created_at".to_string(), ColumnValue::Int64(created_at));
        if let Some(finished_at) = finished_at {
            props.insert("finished_at".to_string(), ColumnValue::Int64(finished_at));
        }
        props
    }

    fn key(entity_id: &str, started_unix: i64, finished_unix: i64) -> TraceKey {
        TraceKey {
            entity_id: entity_id.to_string(),
            started_unix,
            finished_unix,
        }
    }

    const NOW: i64 = 1_800_000_000;

    #[test]
    fn pipeline_lookups_join_on_the_pipeline_run_attribute() {
        for lookup in [
            TraceLookup::PipelineTraceId,
            TraceLookup::PipelineTraceDuration,
            TraceLookup::PipelineTraceErrorCount,
        ] {
            assert_eq!(lookup.id_attribute(), "cicd.pipeline.run.id");
            assert_eq!(
                lookup.promoted_id_column(),
                "`attribute_string_cicd$$pipeline$$run$$id`"
            );
        }
    }

    #[test]
    fn job_lookups_join_on_the_task_run_attribute() {
        for lookup in [TraceLookup::JobSpanId, TraceLookup::JobSpanDuration] {
            assert_eq!(lookup.id_attribute(), "cicd.pipeline.task.run.id");
            assert_eq!(
                lookup.promoted_id_column(),
                "`attribute_string_cicd$$pipeline$$task$$run$$id`"
            );
        }
    }

    fn observability_lookups_in_the_ontology() -> Vec<String> {
        let ontology = ontology::Ontology::load_embedded().expect("embedded ontology must load");
        ontology
            .nodes()
            .flat_map(|node| &node.fields)
            .filter_map(|field| match &field.source {
                ontology::FieldSource::Virtual(source)
                    if source.service == super::super::SERVICE_NAME =>
                {
                    Some(source.lookup.clone())
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn every_observability_lookup_in_the_ontology_maps_to_a_variant() {
        let lookups = observability_lookups_in_the_ontology();

        assert!(!lookups.is_empty());
        for name in &lookups {
            assert!(TraceLookup::from_name(name).is_some(), "{name}");
        }
    }

    #[test]
    fn every_variant_is_declared_in_the_ontology() {
        let declared: std::collections::HashSet<TraceLookup> =
            observability_lookups_in_the_ontology()
                .iter()
                .filter_map(|name| TraceLookup::from_name(name))
                .collect();

        for lookup in [
            TraceLookup::PipelineTraceId,
            TraceLookup::PipelineTraceDuration,
            TraceLookup::PipelineTraceErrorCount,
            TraceLookup::JobSpanId,
            TraceLookup::JobSpanDuration,
        ] {
            assert!(declared.contains(&lookup), "{lookup:?}");
        }
    }

    #[test]
    fn an_unknown_lookup_name_maps_to_nothing() {
        assert!(TraceLookup::from_name("not_a_lookup").is_none());
    }

    #[test]
    fn the_attribute_map_query_parameterises_the_identifiers() {
        let sql = build_sql(TraceLookup::PipelineTraceId, IdSource::AttributeMap);

        assert!(sql.contains("{ids:Array(String)}"));
        assert!(sql.contains("attributes_string[{attribute:String}] IN"));
        assert!(!sql.contains("cicd.pipeline.run.id"));
    }

    #[test]
    fn the_promoted_column_query_filters_on_the_indexed_column() {
        for lookup in [
            TraceLookup::PipelineTraceId,
            TraceLookup::PipelineTraceErrorCount,
            TraceLookup::JobSpanDuration,
        ] {
            let sql = build_sql(lookup, IdSource::PromotedColumn);

            assert!(
                sql.contains(&format!(
                    "{} IN {{ids:Array(String)}}",
                    lookup.promoted_id_column()
                )),
                "{sql}"
            );
            assert!(!sql.contains("attributes_string"), "{sql}");
        }
    }

    #[test]
    fn the_error_count_spans_the_whole_trace_and_deduplicates() {
        let sql = build_sql(TraceLookup::PipelineTraceErrorCount, IdSource::AttributeMap);

        assert!(
            sql.contains("s.trace_id = t.trace_id"),
            "only the pipeline span carries the pipeline id, so a job failure \
             is only visible by joining the trace: {sql}"
        );
        assert!(
            sql.contains("uniqExactIf(s.span_id, s.has_error)"),
            "a re-exported span must not count twice: {sql}"
        );
    }

    #[test]
    fn the_error_count_joins_the_small_side_on_the_right() {
        let sql = build_sql(TraceLookup::PipelineTraceErrorCount, IdSource::AttributeMap);
        let span_table = sql.find("FROM signoz_index_v3 AS s").expect("span table");
        let joined = sql.find("INNER JOIN traces AS t").expect("trace cte");

        assert!(span_table < joined, "the span table is being hashed: {sql}");
    }

    #[test]
    fn the_error_count_is_still_bounded_in_time_on_both_sides_of_the_join() {
        let sql = build_sql(TraceLookup::PipelineTraceErrorCount, IdSource::AttributeMap);

        assert_eq!(
            sql.matches("ts_bucket_start BETWEEN").count(),
            2,
            "an unbounded join side scans the whole retention: {sql}"
        );
        assert!(sql.contains("s.ts_bucket_start BETWEEN"), "{sql}");
    }

    #[test]
    fn every_lookup_reads_only_the_spans_the_pipeline_export_writes() {
        for (lookup, exported) in [
            (
                TraceLookup::PipelineTraceId,
                "startsWith(name, 'pipeline: ')",
            ),
            (
                TraceLookup::PipelineTraceDuration,
                "startsWith(name, 'pipeline: ')",
            ),
            (
                TraceLookup::PipelineTraceErrorCount,
                "startsWith(name, 'pipeline: ')",
            ),
            (TraceLookup::JobSpanId, "startsWith(name, 'job: ')"),
            (TraceLookup::JobSpanDuration, "startsWith(name, 'job: ')"),
        ] {
            for source in [IdSource::AttributeMap, IdSource::PromotedColumn] {
                let sql = build_sql(lookup, source);
                assert_eq!(
                    sql.matches(exported).count(),
                    1,
                    "command spans carry the same ids: {sql}"
                );
            }
        }
    }

    #[test]
    fn the_trace_id_projection_is_rendered_as_text() {
        assert!(
            build_sql(TraceLookup::PipelineTraceId, IdSource::AttributeMap)
                .contains("toString(any(trace_id))"),
            "trace_id is FixedString(32); projecting it raw relies on binary decoding"
        );
    }

    #[test]
    fn sql_bounds_the_scan_by_bucket_and_timestamp() {
        let sql = build_sql(TraceLookup::PipelineTraceId, IdSource::AttributeMap);

        assert!(
            sql.contains("ts_bucket_start BETWEEN {from_bucket:UInt64} AND {to_bucket:UInt64}"),
            "the sort key starts with the bucket, so it must be bounded: {sql}"
        );
        assert!(sql.contains("timestamp BETWEEN fromUnixTimestamp({from_unix:UInt64})"));
    }

    #[test]
    fn a_key_records_when_the_row_started_and_finished() {
        let key = trace_key(&props(42, 1_000_000, Some(1_000_600))).expect("key");

        assert_eq!(key.entity_id, "42");
        assert_eq!(key.started_unix, 1_000_000);
        assert_eq!(key.finished_unix, 1_000_600);
    }

    #[test]
    fn an_unfinished_row_is_treated_as_finishing_when_it_started() {
        let key = trace_key(&props(42, 1_000_000, None)).expect("key");

        assert_eq!(key.finished_unix, 1_000_000);
    }

    #[test]
    fn span_lookups_trail_the_finish_by_an_hour() {
        let window = TraceLookup::PipelineTraceId.window(&key("42", 1_000_000, 1_000_600));

        assert_eq!(window.from_unix, 1_000_000 - 3_600);
        assert_eq!(window.to_unix, 1_000_600 + 3_600);
    }

    #[test]
    fn the_error_count_trails_by_a_day_because_child_pipelines_share_the_trace() {
        let window = TraceLookup::PipelineTraceErrorCount.window(&key("42", 1_000_000, 1_000_600));

        assert_eq!(window.to_unix, 1_000_600 + 86_400);
    }

    fn hydrated(seconds: i64) -> ColumnValue {
        ColumnValue::datetime(chrono::DateTime::from_timestamp(seconds, 0).map(|dt| dt.naive_utc()))
    }

    #[test]
    fn a_key_builds_from_the_timestamps_hydration_produces() {
        let mut props = HashMap::new();
        props.insert("id".to_string(), ColumnValue::Int64(42));
        props.insert("created_at".to_string(), hydrated(1_000_000));
        props.insert("finished_at".to_string(), hydrated(1_000_600));

        let key = trace_key(&props).expect("hydrated timestamps must build a key");

        assert_eq!(key.started_unix, 1_000_000);
        assert_eq!(key.finished_unix, 1_000_600);
    }

    #[test]
    fn every_hydrated_timestamp_shape_parses() {
        for text in [
            "2024-01-01T00:00:00Z",
            "2024-01-01T00:00:00.123456Z",
            "2024-01-01T00:00:00",
            "2024-01-01 00:00:00",
            "2024-01-01 00:00:00.123456",
            "1704067200",
        ] {
            assert_eq!(
                parse_epoch_seconds(text),
                Some(1_704_067_200),
                "failed to parse {text}"
            );
        }
    }

    #[test]
    fn an_unparseable_timestamp_has_no_key() {
        let mut props = HashMap::new();
        props.insert("id".to_string(), ColumnValue::Int64(42));
        props.insert(
            "created_at".to_string(),
            ColumnValue::String("not a time".to_string()),
        );

        assert!(trace_key(&props).is_none());
    }

    #[test]
    fn a_row_without_a_timestamp_has_no_key() {
        let mut props = HashMap::new();
        props.insert("id".to_string(), ColumnValue::Int64(42));

        assert!(trace_key(&props).is_none());
    }

    #[test]
    fn a_row_without_an_id_has_no_key() {
        assert!(trace_key(&HashMap::new()).is_none());
    }

    #[test]
    fn a_key_past_the_retention_ceiling_is_dropped() {
        let batches = window_batches(
            TraceLookup::PipelineTraceId,
            &[
                key("recent", NOW - 600, NOW),
                key("expired", NOW - 400 * 86_400, NOW - 399 * 86_400),
            ],
            NOW,
        );

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].ids, vec!["recent"]);
    }

    #[test]
    fn a_key_older_than_the_signoz_default_is_kept_for_tenants_with_longer_retention() {
        let batches = window_batches(
            TraceLookup::PipelineTraceId,
            &[key(
                "three_weeks_old",
                NOW - 21 * 86_400,
                NOW - 21 * 86_400 + 600,
            )],
            NOW,
        );

        assert_eq!(batches.len(), 1);
    }

    #[test]
    fn overlapping_windows_share_one_query() {
        let batches = window_batches(
            TraceLookup::PipelineTraceId,
            &[
                key("1", NOW - 7_200, NOW - 6_000),
                key("2", NOW - 6_500, NOW - 5_000),
            ],
            NOW,
        );

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].ids, vec!["1", "2"]);
        assert_eq!(batches[0].window.from_unix, NOW - 7_200 - 3_600);
        assert_eq!(batches[0].window.to_unix, NOW - 5_000 + 3_600);
    }

    #[test]
    fn one_old_key_does_not_widen_the_scan_for_the_rest_of_the_page() {
        let batches = window_batches(
            TraceLookup::PipelineTraceId,
            &[
                key("recent_a", NOW - 7_200, NOW - 6_000),
                key("old", NOW - 30 * 86_400, NOW - 30 * 86_400 + 600),
                key("recent_b", NOW - 6_500, NOW - 5_000),
            ],
            NOW,
        );

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].ids, vec!["old"]);
        assert_eq!(batches[1].ids, vec!["recent_a", "recent_b"]);
        assert!(
            batches[1].window.from_unix > NOW - 86_400,
            "the recent batch must not reach back to the old key: {:?}",
            batches[1].window
        );
    }

    #[test]
    fn a_page_of_scattered_pipelines_is_capped_at_a_few_queries() {
        let keys: Vec<TraceKey> = (0..100)
            .map(|day| {
                let created = NOW - (day + 1) * 86_400 - (day % 7) * 3_000;
                key(&day.to_string(), created, created + 600)
            })
            .collect();

        let batches = window_batches(TraceLookup::PipelineTraceId, &keys, NOW);

        assert_eq!(batches.len(), MAX_WINDOWS_PER_LOOKUP);
        let mut ids: Vec<&str> = batches
            .iter()
            .flat_map(|batch| batch.ids.iter().map(String::as_str))
            .collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), keys.len(), "every pipeline stays in some batch");
        for key in &keys {
            let window = TraceLookup::PipelineTraceId.window(key);
            assert!(
                batches
                    .iter()
                    .any(|batch| batch.ids.contains(&key.entity_id)
                        && batch.window.from_unix <= window.from_unix
                        && batch.window.to_unix >= window.to_unix),
                "pipeline {} lost its window",
                key.entity_id
            );
        }
    }

    #[test]
    fn capping_merges_the_closest_windows_first() {
        let keys: Vec<TraceKey> = (0..MAX_WINDOWS_PER_LOOKUP as i64)
            .map(|i| {
                let created = NOW - 30 * 86_400 + i * 10 * 86_400 / 9;
                key(&i.to_string(), created, created + 600)
            })
            .chain(std::iter::once(key(
                "near_0",
                NOW - 30 * 86_400 + 12_000,
                NOW - 30 * 86_400 + 12_600,
            )))
            .collect();

        let batches = window_batches(TraceLookup::PipelineTraceId, &keys, NOW);

        assert_eq!(batches.len(), MAX_WINDOWS_PER_LOOKUP);
        assert_eq!(batches[0].ids, vec!["0", "near_0"]);
    }

    #[test]
    fn lookups_on_one_tenant_table_share_its_query_permits() {
        let permits = TenantPermits::default();

        let first = permits.for_route(&route("a"));
        let again = permits.for_route(&route("a"));
        let other = permits.for_route(&route("b"));

        assert!(Arc::ptr_eq(&first, &again));
        assert!(!Arc::ptr_eq(&first, &other));
        assert_eq!(first.available_permits(), CONCURRENT_QUERIES_PER_TENANT);
    }

    #[test]
    fn permits_for_departed_tenants_are_forgotten() {
        let permits = TenantPermits::default();
        permits.for_route(&route("a"));
        permits.for_route(&route("b"));

        permits.retain(&[route("b")]);

        assert_eq!(permits.by_table.read().unwrap().len(), 1);
    }

    fn in_15s() -> Instant {
        Instant::now() + Duration::from_secs(15)
    }

    async fn answers_after(seconds: u64) -> Result<&'static str, ClickHouseError> {
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        Ok("a trace id")
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_that_waits_briefly_for_a_busy_tenant_still_resolves() {
        let permits = Semaphore::new(1);
        let held = permits.acquire().await.unwrap();
        let release_soon = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(held);
        };

        let (resolved, ()) = tokio::join!(
            bounded_once_permitted(&permits, in_15s(), answers_after(1)),
            release_soon
        );

        assert_eq!(resolved.ok(), Some("a trace id"));
    }

    #[tokio::test(start_paused = true)]
    async fn the_permit_wait_is_bounded_by_the_lookup_deadline() {
        let permits = Semaphore::new(1);
        let _held = permits.acquire().await.unwrap();
        let started = Instant::now();

        let resolved = bounded_once_permitted(&permits, in_15s(), answers_after(0)).await;

        assert!(matches!(resolved, Err(LookupError::Busy)));
        assert_eq!(started.elapsed(), Duration::from_secs(15));
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_cut_short_by_its_wait_does_not_count_as_a_tenant_timeout() {
        let permits = Semaphore::new(1);
        let held = permits.acquire().await.unwrap();
        let release_late = async {
            tokio::time::sleep(Duration::from_secs(14)).await;
            drop(held);
        };

        let (resolved, ()) = tokio::join!(
            bounded_once_permitted(&permits, in_15s(), answers_after(5)),
            release_late
        );

        assert!(matches!(resolved, Err(LookupError::Busy)));
        assert!(!LookupError::Busy.trips_the_breaker());
    }

    #[test]
    fn a_tenant_timeout_outranks_a_busy_wait_whichever_finishes_first() {
        assert!(matches!(
            more_telling(Some(LookupError::Busy), LookupError::TimedOut),
            LookupError::TimedOut
        ));
        assert!(matches!(
            more_telling(Some(LookupError::TimedOut), LookupError::Busy),
            LookupError::TimedOut
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_query_that_stalls_with_its_permit_times_out_the_tenant() {
        let permits = Semaphore::new(1);

        let resolved = bounded_once_permitted(&permits, in_15s(), answers_after(600)).await;

        assert!(matches!(resolved, Err(LookupError::TimedOut)));
    }

    #[test]
    fn no_keys_yield_no_batches() {
        assert!(window_batches(TraceLookup::JobSpanId, &[], NOW).is_empty());
    }

    #[test]
    fn bucket_bounds_round_outwards() {
        let (from, to) = bucket_bounds(3_600, 7_200);

        assert!(from <= 3_600, "lower bound must not clip: {from}");
        assert!(to >= 7_200, "upper bound must not clip: {to}");
        assert_eq!(from % BUCKET_SECONDS as u64, 0);
    }

    #[test]
    fn bucket_bounds_never_go_negative() {
        let (from, _) = bucket_bounds(0, 100);

        assert_eq!(from, 0);
    }

    #[test]
    fn an_unknown_identifier_error_means_the_promoted_column_is_missing() {
        let missing = ClickHouseError::BadResponse {
            status: 404,
            body: "Code: 47. DB::Exception: Unknown expression identifier \
                   `attribute_string_cicd$$pipeline$$run$$id`. (UNKNOWN_IDENTIFIER)"
                .to_string(),
        };
        let other = ClickHouseError::BadResponse {
            status: 500,
            body: "Code: 307. DB::Exception: Limit for rows or bytes to read exceeded. \
                   (TOO_MANY_BYTES)"
                .to_string(),
        };

        assert!(lacks_promoted_column(&missing));
        assert!(!lacks_promoted_column(&other));
    }

    fn route(host: &str) -> TenantRoute {
        TenantRoute {
            group_id: "12345".to_string(),
            scheme: "https".to_string(),
            host: host.to_string(),
            port: "8443".to_string(),
            username: "orbit_reader".to_string(),
            password: "secret".to_string(),
            traces_db: "12345_signoz_traces".to_string(),
        }
    }

    #[test]
    fn a_tenant_is_tried_on_the_promoted_column_first() {
        let sources = IdSources::default();

        assert_eq!(sources.preferred(&route("a")), IdSource::PromotedColumn);
    }

    #[test]
    fn a_tenant_without_the_promoted_column_uses_the_attribute_map_until_the_recheck() {
        let sources = IdSources::default();
        sources.record(&route("a"), IdSource::AttributeMap);

        assert_eq!(sources.preferred(&route("a")), IdSource::AttributeMap);
        assert_eq!(
            sources.preferred(&route("b")),
            IdSource::PromotedColumn,
            "another server is checked on its own"
        );
    }

    #[test]
    fn id_sources_for_departed_tenants_are_forgotten() {
        let sources = IdSources::default();
        sources.record(&route("a"), IdSource::AttributeMap);
        sources.record(&route("b"), IdSource::AttributeMap);

        sources.retain(&[route("b")]);

        assert_eq!(sources.by_table.read().unwrap().len(), 1);
    }

    #[test]
    fn id_columns_resolve_to_strings() {
        assert_eq!(
            TraceLookup::PipelineTraceId.column_value("abc123".to_string()),
            Some(ColumnValue::String("abc123".to_string()))
        );
    }

    #[test]
    fn numeric_columns_resolve_to_integers() {
        assert_eq!(
            TraceLookup::PipelineTraceDuration.column_value("4200".to_string()),
            Some(ColumnValue::Int64(4200))
        );
    }

    #[test]
    fn an_empty_trace_id_resolves_to_nothing() {
        assert!(
            TraceLookup::PipelineTraceId
                .column_value(String::new())
                .is_none()
        );
    }

    #[test]
    fn an_unparseable_number_resolves_to_nothing() {
        assert!(
            TraceLookup::JobSpanDuration
                .column_value("not a number".to_string())
                .is_none()
        );
    }
}
