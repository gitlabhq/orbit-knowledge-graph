use std::sync::LazyLock;
use std::time::{Duration, Instant};

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram};

use orbit_observability::query::{engine, pipeline as spec};
use query_engine::compiler::QueryError;
use query_engine::pipeline::{PipelineError, PipelineObserver};

static METRICS: LazyLock<QueryPipelineMetrics> = LazyLock::new(QueryPipelineMetrics::new);

struct QueryPipelineMetrics {
    queries: Counter<u64>,
    compile_duration: Histogram<f64>,
    pipeline_duration: Histogram<f64>,
    execute_duration: Histogram<f64>,
    authorization_duration: Histogram<f64>,
    hydration_duration: Histogram<f64>,
    result_set_rows: Histogram<u64>,
    batches: Histogram<u64>,
    redactions: Histogram<u64>,
    ch_read_rows: Counter<u64>,
    ch_read_bytes: Counter<u64>,
    ch_memory_usage: Histogram<u64>,
    failed: Counter<u64>,
    compiler_rejected: Counter<u64>,
}

impl QueryPipelineMetrics {
    fn new() -> Self {
        #[cfg(test)]
        testkit::install_provider();
        let meter = orbit_observability::meter();
        Self {
            queries: spec::QUERIES.build_counter_u64(&meter),
            compile_duration: spec::COMPILE_DURATION.build_histogram_f64(&meter),
            pipeline_duration: spec::PIPELINE_DURATION.build_histogram_f64(&meter),
            execute_duration: spec::EXECUTE_DURATION.build_histogram_f64(&meter),
            authorization_duration: spec::AUTHORIZATION_DURATION.build_histogram_f64(&meter),
            hydration_duration: spec::HYDRATION_DURATION.build_histogram_f64(&meter),
            result_set_rows: spec::RESULT_SET_ROWS.build_histogram_u64(&meter),
            batches: spec::BATCHES.build_histogram_u64(&meter),
            redactions: spec::REDACTIONS.build_histogram_u64(&meter),
            ch_read_rows: spec::CH_READ_ROWS.build_counter_u64(&meter),
            ch_read_bytes: spec::CH_READ_BYTES.build_counter_u64(&meter),
            ch_memory_usage: spec::CH_MEMORY_USAGE.build_histogram_u64(&meter),
            failed: spec::FAILED.build_counter_u64(&meter),
            compiler_rejected: engine::COMPILER_REJECTED.build_counter_u64(&meter),
        }
    }
}

pub(crate) fn count_compiler_rejection(error: &QueryError) {
    METRICS.compiler_rejected.add(
        1,
        &[KeyValue::new(
            engine::labels::FAILURE_REASON,
            <&str>::from(error.rejection_reason()),
        )],
    );
}

pub(crate) fn failure_reason(err: &PipelineError) -> Option<&'static str> {
    match err {
        PipelineError::Security(_) | PipelineError::NoEnabledNamespaces => Some("security"),
        PipelineError::Compile { .. } => None,
        PipelineError::Execution(_) => Some("execution"),
        PipelineError::Authorization(_) => Some("authorization"),
        PipelineError::ContentResolution(_) => Some("content_resolution"),
        PipelineError::Streaming(_) => Some("streaming"),
        PipelineError::Timeout => Some("timeout"),
        PipelineError::Custom(_) => Some("custom"),
    }
}

#[derive(Clone)]
pub struct OTelPipelineObserver {
    query_type: &'static str,
    start: Instant,
    compile_secs: f64,
    execute_secs: f64,
    authorization_secs: f64,
    hydration_secs: f64,
    batch_count: usize,
}

impl OTelPipelineObserver {
    pub(super) fn finish_schema(&self) {
        self.record_outcome("ok", "success");
    }

    fn record_outcome(&self, status: &'static str, outcome: &'static str) {
        let attrs = [
            KeyValue::new(spec::labels::QUERY_TYPE, self.query_type),
            KeyValue::new(spec::labels::STATUS, status),
            KeyValue::new(spec::labels::OUTCOME, outcome),
        ];
        METRICS.queries.add(1, &attrs);
        METRICS
            .pipeline_duration
            .record(self.start.elapsed().as_secs_f64(), &attrs);
    }

    pub fn start() -> Self {
        Self {
            query_type: "unknown",
            start: Instant::now(),
            compile_secs: 0.0,
            execute_secs: 0.0,
            authorization_secs: 0.0,
            hydration_secs: 0.0,
            batch_count: 0,
        }
    }
}

impl PipelineObserver for OTelPipelineObserver {
    fn set_query_type(&mut self, query_type: &'static str) {
        self.query_type = query_type;
    }

    fn compiled(&mut self, elapsed: Duration) {
        self.compile_secs = elapsed.as_secs_f64();
    }

    fn executed(&mut self, elapsed: Duration, batch_count: usize) {
        self.execute_secs = elapsed.as_secs_f64();
        self.batch_count = batch_count;
    }

    fn authorized(&mut self, elapsed: Duration) {
        self.authorization_secs = elapsed.as_secs_f64();
    }

    fn hydrated(&mut self, elapsed: Duration) {
        self.hydration_secs = elapsed.as_secs_f64();
    }

    fn query_executed(&mut self, label: &str, read_rows: u64, read_bytes: u64, memory: i64) {
        let static_label: &'static str = match label {
            "base" => "base",
            "hydration:static" => "hydration:static",
            "hydration:dynamic" => "hydration:dynamic",
            _ => "other",
        };
        let attrs = [
            KeyValue::new(spec::labels::QUERY_TYPE, self.query_type),
            KeyValue::new(spec::labels::LABEL, static_label),
        ];
        METRICS.ch_read_rows.add(read_rows, &attrs);
        METRICS.ch_read_bytes.add(read_bytes, &attrs);
        if memory > 0 {
            METRICS.ch_memory_usage.record(memory as u64, &attrs);
        }
    }

    fn record_error(&self, err: &PipelineError) {
        self.record_outcome(err.code(), err.outcome());

        if let Some(reason) = failure_reason(err) {
            METRICS
                .failed
                .add(1, &[KeyValue::new(spec::labels::FAILURE_REASON, reason)]);
        }
    }

    fn compiler_rejected(&self, error: &QueryError) {
        count_compiler_rejection(error);
    }

    fn finish(&self, row_count: usize, redacted_count: usize) {
        let qt = [KeyValue::new(spec::labels::QUERY_TYPE, self.query_type)];
        self.record_outcome("ok", "success");
        METRICS.compile_duration.record(self.compile_secs, &qt);
        METRICS.execute_duration.record(self.execute_secs, &qt);
        METRICS
            .authorization_duration
            .record(self.authorization_secs, &qt);
        METRICS.hydration_duration.record(self.hydration_secs, &qt);
        METRICS.batches.record(self.batch_count as u64, &qt);
        METRICS.result_set_rows.record(row_count as u64, &qt);
        METRICS.redactions.record(redacted_count as u64, &qt);
    }
}

#[cfg(test)]
pub(crate) mod testkit {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex, MutexGuard};

    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};

    static PROVIDER: LazyLock<(SdkMeterProvider, InMemoryMetricExporter)> = LazyLock::new(|| {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();
        opentelemetry::global::set_meter_provider(provider.clone());
        (provider, exporter)
    });
    static LOCK: Mutex<()> = Mutex::new(());

    pub(crate) fn install_provider() {
        LazyLock::force(&PROVIDER);
    }

    pub(crate) struct Recorder {
        _guard: MutexGuard<'static, ()>,
        before: HashMap<String, u64>,
    }

    impl Recorder {
        pub(crate) fn install() -> Self {
            let guard = LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            install_provider();
            LazyLock::force(&super::METRICS);
            Self {
                _guard: guard,
                before: rejection_counts(),
            }
        }

        pub(crate) fn compiler_rejections(&self) -> Vec<String> {
            let mut rejections: Vec<String> = rejection_counts()
                .into_iter()
                .flat_map(|(reason, count)| {
                    let new = count - self.before.get(&reason).copied().unwrap_or(0);
                    std::iter::repeat_n(reason, new as usize)
                })
                .collect();
            rejections.sort();
            rejections
        }
    }

    fn rejection_counts() -> HashMap<String, u64> {
        let (provider, exporter) = &*PROVIDER;
        provider.force_flush().unwrap();
        let metrics = exporter.get_finished_metrics().unwrap();
        let latest = metrics
            .iter()
            .rev()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == "gkg.query.engine.compiler.rejected");
        let Some(AggregatedMetrics::U64(MetricData::Sum(sum))) = latest.map(|m| m.data()) else {
            return HashMap::new();
        };
        sum.data_points()
            .map(|point| {
                let reason = point
                    .attributes()
                    .find(|kv| kv.key.as_str() == "failure_reason")
                    .map(|kv| kv.value.to_string())
                    .unwrap_or_default();
                (reason, point.value())
            })
            .collect()
    }
}
