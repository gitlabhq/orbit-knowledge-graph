use orbit_store::{ENGINE_MINIMUM_CLICKHOUSE, StepVersion, StorePolicy, engine_clickhouse_bundle};

#[test]
fn embedded_engine_clickhouse_bundle_loads_and_lists_all_engine_tables() {
    let bundle = engine_clickhouse_bundle().unwrap();

    assert_eq!(bundle.store.as_str(), "engine");
    assert_eq!(bundle.policy, StorePolicy::Rebuildable);
    assert_eq!(bundle.minimum_server_version, ENGINE_MINIMUM_CLICKHOUSE);
    assert_eq!(bundle.steps.len(), 1);
    assert_eq!(bundle.steps[0].version, StepVersion::BASELINE);
    assert_eq!(
        bundle.owned_tables(),
        vec![
            "engine_campaign",
            "engine_check",
            "engine_generation",
            "engine_job",
            "engine_task",
        ]
    );
}
