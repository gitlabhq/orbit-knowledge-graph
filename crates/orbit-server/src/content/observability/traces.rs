use std::collections::HashMap;

use clickhouse_client::ArrowClickHouseClient;
use orbit_arrow::ColumnValue;

use super::client_pool::TenantClientPool;
use super::host_map::TenantRoute;

pub const PIPELINE_TRACE_ID: &str = "pipeline_trace_id";
pub const PIPELINE_TRACE_DURATION: &str = "pipeline_trace_duration";
pub const PIPELINE_TRACE_ERROR_COUNT: &str = "pipeline_trace_error_count";
pub const JOB_SPAN_ID: &str = "job_span_id";
pub const JOB_SPAN_DURATION: &str = "job_span_duration";

const PIPELINE_ID_ATTRIBUTE: &str = "cicd.pipeline.run.id";
const JOB_ID_ATTRIBUTE: &str = "cicd.pipeline.task.run.id";

const WINDOW_LEAD: i64 = 3_600;
const WINDOW_TRAIL: i64 = 86_400;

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

    fn projection(self) -> &'static str {
        match self {
            Self::PipelineTraceId => "toString(any(trace_id)) AS value",
            Self::JobSpanId => "any(span_id) AS value",
            Self::PipelineTraceDuration | Self::JobSpanDuration => {
                "toString(max(duration_nano)) AS value"
            }
            Self::PipelineTraceErrorCount => {
                unreachable!("the error count has its own query, see build_error_count_sql")
            }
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceKey {
    pub entity_id: String,
    pub from_unix: i64,
    pub to_unix: i64,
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
        from_unix: started - WINDOW_LEAD,
        to_unix: finished + WINDOW_TRAIL,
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

pub fn build_sql(lookup: TraceLookup) -> String {
    if lookup == TraceLookup::PipelineTraceErrorCount {
        return build_error_count_sql();
    }

    format!(
        "SELECT attributes_string[{{attribute:String}}] AS entity_id, {projection} \
         FROM signoz_index_v3 \
         WHERE ts_bucket_start BETWEEN {{from_bucket:UInt64}} AND {{to_bucket:UInt64}} \
         AND timestamp BETWEEN fromUnixTimestamp({{from_unix:UInt64}}) \
         AND fromUnixTimestamp({{to_unix:UInt64}}) \
         AND attributes_string[{{attribute:String}}] IN {{ids:Array(String)}} \
         GROUP BY entity_id",
        projection = lookup.projection()
    )
}

fn build_error_count_sql() -> String {
    "WITH traces AS ( \
       SELECT attributes_string[{attribute:String}] AS entity_id, trace_id \
       FROM signoz_index_v3 \
       WHERE ts_bucket_start BETWEEN {from_bucket:UInt64} AND {to_bucket:UInt64} \
       AND timestamp BETWEEN fromUnixTimestamp({from_unix:UInt64}) \
       AND fromUnixTimestamp({to_unix:UInt64}) \
       AND attributes_string[{attribute:String}] IN {ids:Array(String)} \
       GROUP BY entity_id, trace_id \
     ) \
     SELECT t.entity_id AS entity_id, toString(uniqExactIf(s.span_id, s.has_error)) AS value \
     FROM signoz_index_v3 AS s \
     INNER JOIN traces AS t ON s.trace_id = t.trace_id \
     WHERE s.ts_bucket_start BETWEEN {from_bucket:UInt64} AND {to_bucket:UInt64} \
     AND s.timestamp BETWEEN fromUnixTimestamp({from_unix:UInt64}) \
     AND fromUnixTimestamp({to_unix:UInt64}) \
     GROUP BY entity_id"
        .to_string()
}

const BUCKET_SECONDS: i64 = 1_800;

const DEFAULT_TRACE_RETENTION_SECONDS: i64 = 366 * 86_400;

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_secs() as i64)
        .unwrap_or(0)
}

pub fn retained(keys: &[TraceKey], now: i64) -> Vec<&TraceKey> {
    let oldest = now - DEFAULT_TRACE_RETENTION_SECONDS;
    keys.iter().filter(|key| key.to_unix >= oldest).collect()
}

pub fn bucket_bounds(from_unix: i64, to_unix: i64) -> (u64, u64) {
    let from = (from_unix - BUCKET_SECONDS).max(0) / BUCKET_SECONDS * BUCKET_SECONDS;
    let to = (to_unix + BUCKET_SECONDS) / BUCKET_SECONDS * BUCKET_SECONDS;
    (from.max(0) as u64, to.max(0) as u64)
}

pub async fn fetch(
    pool: &TenantClientPool,
    route: &TenantRoute,
    lookup: TraceLookup,
    keys: &[TraceKey],
) -> Result<HashMap<String, String>, clickhouse_client::ClickHouseError> {
    let within_retention = retained(keys, now_unix());
    let Some(from_unix) = within_retention.iter().map(|key| key.from_unix).min() else {
        return Ok(HashMap::new());
    };
    let to_unix = within_retention
        .iter()
        .map(|key| key.to_unix)
        .max()
        .unwrap_or(from_unix);
    let ids: Vec<String> = within_retention
        .iter()
        .map(|key| key.entity_id.clone())
        .collect();
    let (from_bucket, to_bucket) = bucket_bounds(from_unix, to_unix);

    let client: ArrowClickHouseClient = pool.traces_client(route);

    let batches = client
        .query(&build_sql(lookup))
        .param("attribute", lookup.id_attribute())
        .param("from_bucket", from_bucket)
        .param("to_bucket", to_bucket)
        .param("from_unix", from_unix.max(0) as u64)
        .param("to_unix", to_unix.max(0) as u64)
        .param("ids", &ids)
        .with_setting("cancel_http_readonly_queries_on_client_close", "1")
        .fetch_arrow()
        .await?;

    Ok(super::rows::two_string_columns(&batches))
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

    #[test]
    fn pipeline_lookups_join_on_the_pipeline_run_attribute() {
        for lookup in [
            TraceLookup::PipelineTraceId,
            TraceLookup::PipelineTraceDuration,
            TraceLookup::PipelineTraceErrorCount,
        ] {
            assert_eq!(lookup.id_attribute(), "cicd.pipeline.run.id");
        }
    }

    #[test]
    fn job_lookups_join_on_the_task_run_attribute() {
        for lookup in [TraceLookup::JobSpanId, TraceLookup::JobSpanDuration] {
            assert_eq!(lookup.id_attribute(), "cicd.pipeline.task.run.id");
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
    fn sql_parameterises_the_identifiers_rather_than_interpolating_them() {
        let sql = build_sql(TraceLookup::PipelineTraceId);

        assert!(sql.contains("{ids:Array(String)}"));
        assert!(sql.contains("{attribute:String}"));
        assert!(!sql.contains("cicd.pipeline.run.id"));
    }

    #[test]
    fn the_error_count_spans_the_whole_trace_and_deduplicates() {
        let sql = build_sql(TraceLookup::PipelineTraceErrorCount);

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
        let sql = build_sql(TraceLookup::PipelineTraceErrorCount);
        let span_table = sql.find("FROM signoz_index_v3 AS s").expect("span table");
        let joined = sql.find("INNER JOIN traces AS t").expect("trace cte");

        assert!(span_table < joined, "the span table is being hashed: {sql}");
    }

    #[test]
    fn the_error_count_is_still_bounded_in_time_on_both_sides_of_the_join() {
        let sql = build_sql(TraceLookup::PipelineTraceErrorCount);

        assert_eq!(
            sql.matches("ts_bucket_start BETWEEN").count(),
            2,
            "an unbounded join side scans the whole retention: {sql}"
        );
    }

    #[test]
    fn the_trace_id_projection_is_rendered_as_text() {
        assert!(
            build_sql(TraceLookup::PipelineTraceId).contains("toString(any(trace_id))"),
            "trace_id is FixedString(32); projecting it raw relies on binary decoding"
        );
    }

    #[test]
    fn sql_bounds_the_scan_by_bucket_and_timestamp() {
        let sql = build_sql(TraceLookup::PipelineTraceId);

        assert!(
            sql.contains("ts_bucket_start BETWEEN {from_bucket:UInt64} AND {to_bucket:UInt64}"),
            "the sort key starts with the bucket, so it must be bounded: {sql}"
        );
        assert!(sql.contains("timestamp BETWEEN fromUnixTimestamp({from_unix:UInt64})"));
    }

    #[test]
    fn a_key_spans_from_before_the_row_started_to_after_it_finished() {
        let key = trace_key(&props(42, 1_000_000, Some(1_000_600))).expect("key");

        assert_eq!(key.entity_id, "42");
        assert_eq!(key.from_unix, 1_000_000 - WINDOW_LEAD);
        assert_eq!(key.to_unix, 1_000_600 + WINDOW_TRAIL);
    }

    #[test]
    fn an_unfinished_row_still_yields_a_window() {
        let key = trace_key(&props(42, 1_000_000, None)).expect("key");

        assert_eq!(key.to_unix, 1_000_000 + WINDOW_TRAIL);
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

        assert_eq!(key.from_unix, 1_000_000 - WINDOW_LEAD);
        assert_eq!(key.to_unix, 1_000_600 + WINDOW_TRAIL);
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
    fn a_key_past_retention_is_dropped_before_it_widens_the_window() {
        let now = 1_800_000_000;
        let recent = TraceKey {
            entity_id: "recent".to_string(),
            from_unix: now - 600,
            to_unix: now,
        };
        let expired = TraceKey {
            entity_id: "expired".to_string(),
            from_unix: now - 400 * 86_400,
            to_unix: now - 399 * 86_400,
        };

        let keys = vec![recent.clone(), expired];
        let kept = retained(&keys, now);

        assert_eq!(kept.len(), 1, "an expired key can only resolve to null");
        assert_eq!(kept[0].entity_id, "recent");
    }

    #[test]
    fn a_key_inside_retention_is_kept() {
        let now = 1_800_000_000;
        let key = TraceKey {
            entity_id: "recent".to_string(),
            from_unix: now - 14 * 86_400,
            to_unix: now - 13 * 86_400,
        };

        assert_eq!(retained(std::slice::from_ref(&key), now).len(), 1);
    }

    #[test]
    fn a_key_older_than_the_signoz_default_is_kept_for_tenants_with_longer_retention() {
        let now = 1_800_000_000;
        let key = TraceKey {
            entity_id: "three_weeks_old".to_string(),
            from_unix: now - 21 * 86_400,
            to_unix: now - 21 * 86_400 + 600,
        };

        assert_eq!(retained(std::slice::from_ref(&key), now).len(), 1);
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
