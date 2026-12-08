mod support;

use std::time::Duration;

use indexing_engine_next::nats::NatsSettings;
use indexing_engine_next::{
    ClusterPoolConfig, EngineConfig, Lane, LaneConfig, LaneId, PoolConfig, read_duration,
};
use support::nonzero;

fn read_lane_timeout(timeout: &str) -> Result<Duration, String> {
    let json =
        format!(r#"{{ "lanes": {{ "a/default": {{ "slots": 1, "timeout": "{timeout}" }} }} }}"#);
    serde_json::from_str::<EngineConfig>(&json)
        .map(|config| config.lanes[&LaneId::new("a", Lane::DEFAULT)].timeout)
        .map_err(|error| error.to_string())
}

#[test]
fn the_config_reads_lanes_and_pools_as_helm_writes_them() {
    let config: EngineConfig = serde_json::from_str(
        r#"{
            "lanes": {
                "code.index/default": { "slots": 16, "timeout": "15m", "max_age": "24h", "on_timeout": "big" }
            },
            "pools": {
                "parse": 10,
                "gitaly_archives": { "cluster": true, "per_key": 8, "unknown_key": 4, "max_wait": "60s" }
            }
        }"#,
    )
    .unwrap();

    let lane = LaneConfig {
        slots: nonzero(16),
        timeout: Duration::from_secs(15 * 60),
        max_age: Duration::from_secs(24 * 60 * 60),
        on_timeout: Some(Lane::new("big")),
    };
    let archives = PoolConfig::Cluster(ClusterPoolConfig {
        cluster: true,
        per_key: nonzero(8),
        unknown_key: nonzero(4),
        max_wait: Duration::from_secs(60),
    });
    let expected = EngineConfig::default()
        .with_lane(LaneId::new("code.index", Lane::DEFAULT), lane)
        .with_pool("parse", PoolConfig::Local(nonzero(10)))
        .with_pool("gitaly_archives", archives);
    assert_eq!(config, expected);
}

#[test]
fn a_config_lane_must_look_like_worker_slash_lane() {
    for id in [
        "default",
        "/default",
        "code.index/",
        "code.index/big/extra",
        "code/index.big",
    ] {
        let json = format!(r#"{{ "lanes": {{ "{id}": {{ "slots": 1, "timeout": "1m" }} }} }}"#);

        let error = serde_json::from_str::<EngineConfig>(&json)
            .unwrap_err()
            .to_string();

        assert!(error.contains("must look like <worker>/<lane>"), "{error}");
    }
}

#[test]
fn an_on_timeout_lane_must_be_a_bare_lane_name() {
    let json = r#"{ "lanes": { "code.index/default": { "slots": 1, "timeout": "1m", "on_timeout": "code.index/big" } } }"#;

    let error = serde_json::from_str::<EngineConfig>(json)
        .unwrap_err()
        .to_string();

    assert!(
        error.contains("must be lowercase letters, digits or _"),
        "{error}"
    );
}

#[test]
fn a_duration_is_a_number_with_the_unit_ms_s_m_h_or_d() {
    assert_eq!(read_lane_timeout("250ms"), Ok(Duration::from_millis(250)));
    assert_eq!(read_lane_timeout("30s"), Ok(Duration::from_secs(30)));
    assert_eq!(read_lane_timeout("15m"), Ok(Duration::from_secs(15 * 60)));
    assert_eq!(
        read_lane_timeout("2h"),
        Ok(Duration::from_secs(2 * 60 * 60))
    );
    assert_eq!(
        read_lane_timeout("1d"),
        Ok(Duration::from_secs(24 * 60 * 60))
    );
}

#[test]
fn a_duration_without_a_unit_is_rejected() {
    let error = read_lane_timeout("15").unwrap_err();

    assert!(error.contains("duration \"15\" has no unit"), "{error}");
}

#[test]
fn a_duration_with_an_unknown_unit_is_rejected() {
    let error = read_lane_timeout("15w").unwrap_err();

    assert!(error.contains("must end in ms, s, m, h or d"), "{error}");
}

#[test]
fn a_duration_too_long_to_count_is_rejected() {
    let error = read_duration("300000000000000000d").unwrap_err();

    assert_eq!(
        error.to_string(),
        "duration \"300000000000000000d\" is too long"
    );
}

#[test]
fn a_slot_count_or_a_pool_size_of_zero_is_rejected() {
    let read_error = |json: &str| {
        serde_json::from_str::<EngineConfig>(json)
            .unwrap_err()
            .to_string()
    };

    let zero_slots = read_error(r#"{ "lanes": { "a/default": { "slots": 0, "timeout": "1m" } } }"#);
    let zero_pod_pool = read_error(r#"{ "pools": { "parse": 0 } }"#);
    let zero_per_key = read_error(
        r#"{ "pools": { "store": { "cluster": true, "per_key": 0, "unknown_key": 1, "max_wait": "1s" } } }"#,
    );
    let zero_unknown_key = read_error(
        r#"{ "pools": { "store": { "cluster": true, "per_key": 1, "unknown_key": 0, "max_wait": "1s" } } }"#,
    );

    assert!(
        zero_slots.contains("expected a nonzero u32"),
        "{zero_slots}"
    );
    for error in [zero_pod_pool, zero_per_key, zero_unknown_key] {
        assert!(
            error.contains("did not match any variant of untagged enum PoolConfig"),
            "{error}"
        );
    }
}

#[test]
fn the_nats_settings_read_their_waits_and_reject_a_zero_wait() {
    let json = r#"{ "replicas": 3, "ack_wait": "60s", "idle_poll": "1s", "fetch_expires": "1s", "stream_check": "5s" }"#;
    let zero_poll = json.replace(r#""idle_poll": "1s""#, r#""idle_poll": "0s""#);

    let settings: NatsSettings = serde_json::from_str(json).expect("the settings parse");
    let error = serde_json::from_str::<NatsSettings>(&zero_poll)
        .unwrap_err()
        .to_string();

    assert_eq!(
        settings,
        NatsSettings {
            replicas: 3,
            ..NatsSettings::default()
        }
    );
    assert!(error.contains("above zero"), "{error}");
}

#[test]
fn a_lane_rejects_invalid_names_when_deserialized() {
    for invalid in ["", "BIG", "code.index/big", "big-lane", "big.lane"] {
        let json = format!("{invalid:?}");
        assert!(
            serde_json::from_str::<Lane>(&json).is_err(),
            "{invalid:?} must not deserialize as a Lane"
        );
    }
}

#[test]
fn a_cluster_pool_with_cluster_false_is_rejected() {
    let json = r#"{ "pools": { "store": { "cluster": false, "per_key": 1, "unknown_key": 1, "max_wait": "1s" } } }"#;

    assert!(
        serde_json::from_str::<EngineConfig>(json).is_err(),
        "cluster: false must not deserialize as a cluster pool"
    );
}
