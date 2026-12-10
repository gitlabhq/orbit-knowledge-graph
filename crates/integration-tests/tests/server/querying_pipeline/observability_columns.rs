use std::sync::Arc;

use integration_testkit::seeded_resolver::SeededColumnResolver;
use orbit_arrow::ColumnValue;
use orbit_server::content::observability::SERVICE_NAME as SERVICE;
use query_engine::compiler::VirtualColumnRequest;
use query_engine::shared::content::{
    ColumnResolverRegistry, PropertyMap, PropertyRow, ResolverContext, resolve_virtual_columns,
};

fn registry() -> ColumnResolverRegistry {
    let mut registry = ColumnResolverRegistry::new();
    registry.register(SERVICE, Arc::new(SeededColumnResolver::from_seed_file()));
    registry
}

fn request(column_name: &str, lookup: &str) -> VirtualColumnRequest {
    VirtualColumnRequest {
        column_name: column_name.into(),
        service: SERVICE.into(),
        lookup: lookup.into(),
    }
}

fn property_map(entity: &str, ids: &[i64]) -> PropertyMap {
    let mut map = PropertyMap::new();
    for &id in ids {
        let mut props = PropertyRow::new();
        props.insert("id".into(), ColumnValue::Int64(id));
        props.insert(
            "traversal_path".into(),
            ColumnValue::String("9970/12345/".into()),
        );
        map.insert((entity.into(), id), props);
    }
    map
}

async fn resolve(entity: &str, ids: &[i64], requests: &[VirtualColumnRequest]) -> PropertyMap {
    let mut map = property_map(entity, ids);
    let specs: Vec<(&str, &[VirtualColumnRequest])> = vec![(entity, requests)];

    resolve_virtual_columns(
        &registry(),
        &ResolverContext::default(),
        &specs,
        &mut map,
        100,
    )
    .await
    .expect("resolution should succeed");

    map
}

fn column<'a>(map: &'a PropertyMap, entity: &str, id: i64, name: &str) -> Option<&'a ColumnValue> {
    map.get(&(entity.to_string(), id))?.get(name)
}

#[tokio::test]
async fn resolves_a_pipeline_trace_id() {
    let map = resolve(
        "Pipeline",
        &[3000],
        &[request(
            "gitlab_observability_trace_id",
            "pipeline_trace_id",
        )],
    )
    .await;

    assert_eq!(
        column(&map, "Pipeline", 3000, "gitlab_observability_trace_id"),
        Some(&ColumnValue::String(
            "4bf92f3577b34da6a3ce929d0e0e4736".into()
        ))
    );
}

#[tokio::test]
async fn resolves_several_pipeline_columns_in_one_pass() {
    let map = resolve(
        "Pipeline",
        &[3000],
        &[
            request("gitlab_observability_trace_id", "pipeline_trace_id"),
            request(
                "gitlab_observability_trace_duration_nano",
                "pipeline_trace_duration",
            ),
            request(
                "gitlab_observability_trace_error_count",
                "pipeline_trace_error_count",
            ),
        ],
    )
    .await;

    assert_eq!(
        column(&map, "Pipeline", 3000, "gitlab_observability_trace_id"),
        Some(&ColumnValue::String(
            "4bf92f3577b34da6a3ce929d0e0e4736".into()
        ))
    );
    assert_eq!(
        column(
            &map,
            "Pipeline",
            3000,
            "gitlab_observability_trace_duration_nano"
        ),
        Some(&ColumnValue::Int64(412_000_000))
    );
    assert_eq!(
        column(
            &map,
            "Pipeline",
            3000,
            "gitlab_observability_trace_error_count"
        ),
        Some(&ColumnValue::Int64(2))
    );
}

#[tokio::test]
async fn a_pipeline_without_a_trace_resolves_to_null() {
    let seeded_null = resolve(
        "Pipeline",
        &[3001],
        &[request(
            "gitlab_observability_trace_id",
            "pipeline_trace_id",
        )],
    )
    .await;
    let unseeded = resolve(
        "Pipeline",
        &[9999],
        &[request(
            "gitlab_observability_trace_id",
            "pipeline_trace_id",
        )],
    )
    .await;

    assert_eq!(
        column(
            &seeded_null,
            "Pipeline",
            3001,
            "gitlab_observability_trace_id"
        ),
        None
    );
    assert_eq!(
        column(&unseeded, "Pipeline", 9999, "gitlab_observability_trace_id"),
        None
    );
    assert!(
        seed_file().contains("- match: {id: 3001}"),
        "the null case stops being exercised if the seed is dropped"
    );
}

fn seed_file() -> String {
    std::fs::read_to_string(concat!(env!("SEEDS_DIR"), "/virtual_content.yaml"))
        .expect("virtual content seed")
}

#[tokio::test]
async fn an_unseeded_pipeline_resolves_to_null() {
    let map = resolve(
        "Pipeline",
        &[9999],
        &[request(
            "gitlab_observability_trace_id",
            "pipeline_trace_id",
        )],
    )
    .await;

    assert!(column(&map, "Pipeline", 9999, "gitlab_observability_trace_id").is_none());
}

#[tokio::test]
async fn rows_in_one_batch_do_not_share_values() {
    let map = resolve(
        "Pipeline",
        &[3000, 3001, 9999],
        &[request(
            "gitlab_observability_trace_id",
            "pipeline_trace_id",
        )],
    )
    .await;

    assert_eq!(
        column(&map, "Pipeline", 3000, "gitlab_observability_trace_id"),
        Some(&ColumnValue::String(
            "4bf92f3577b34da6a3ce929d0e0e4736".into()
        ))
    );
    assert_eq!(
        column(&map, "Pipeline", 3001, "gitlab_observability_trace_id"),
        None
    );
    assert_eq!(
        column(&map, "Pipeline", 9999, "gitlab_observability_trace_id"),
        None
    );
}

#[tokio::test]
async fn resolves_a_job_span() {
    let map = resolve(
        "Job",
        &[4000],
        &[request("gitlab_observability_span_id", "job_span_id")],
    )
    .await;

    assert_eq!(
        column(&map, "Job", 4000, "gitlab_observability_span_id"),
        Some(&ColumnValue::String("00f067aa0ba902b7".into()))
    );
}

#[tokio::test]
async fn resolves_a_job_span_duration() {
    let map = resolve(
        "Job",
        &[4000],
        &[request(
            "gitlab_observability_span_duration_nano",
            "job_span_duration",
        )],
    )
    .await;

    assert_eq!(
        column(&map, "Job", 4000, "gitlab_observability_span_duration_nano"),
        Some(&ColumnValue::Int64(118_000_000))
    );
}

#[tokio::test]
async fn an_unknown_lookup_resolves_to_null() {
    let map = resolve(
        "Pipeline",
        &[3000],
        &[request("gitlab_observability_trace_id", "not_a_lookup")],
    )
    .await;

    assert!(column(&map, "Pipeline", 3000, "gitlab_observability_trace_id").is_none());
}

#[tokio::test]
async fn an_unavailable_observability_service_resolves_columns_to_null_not_an_error() {
    let mut registry = ColumnResolverRegistry::new();
    registry.register(
        SERVICE,
        orbit_server::content::observability::resolver_or_nulls(None),
    );
    let requests = [
        request("gitlab_observability_trace_id", "pipeline_trace_id"),
        request(
            "gitlab_observability_trace_error_count",
            "pipeline_trace_error_count",
        ),
    ];
    let mut map = property_map("Pipeline", &[3000]);
    let specs: Vec<(&str, &[VirtualColumnRequest])> = vec![("Pipeline", &requests)];

    resolve_virtual_columns(
        &registry,
        &ResolverContext::default(),
        &specs,
        &mut map,
        100,
    )
    .await
    .expect("a missing observability backend must not fail the query");

    let row = map.get(&("Pipeline".to_string(), 3000)).expect("row");
    for name in [
        "gitlab_observability_trace_id",
        "gitlab_observability_trace_error_count",
    ] {
        assert!(
            matches!(row.get(name), None | Some(ColumnValue::Null)),
            "{name}: {:?}",
            row.get(name)
        );
    }
}
