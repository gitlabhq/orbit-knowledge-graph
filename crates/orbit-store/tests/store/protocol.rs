use std::str::FromStr;

use orbit_store::protocol::parse::{
    ParsedStepName, assemble_bundle, hash_sql, parse_step_filename,
};
use orbit_store::protocol::version::{check_minimum_version, parse_server_version};
use orbit_store::{
    BinaryVersion, Checksum, Dialect, ServerVersion, StepKind, StepSource, StepVersion, StoreError,
    StoreName, StorePolicy,
};

#[test]
fn store_name_accepts_lowercase_snake_case_and_rejects_bad_input() {
    assert_eq!(StoreName::from_str("engine").unwrap().as_str(), "engine");
    assert_eq!(
        StoreName::from_str("ledger_v2").unwrap().as_str(),
        "ledger_v2"
    );
    assert!(StoreName::from_str("").is_err());
    assert!(StoreName::from_str("Engine").is_err());
    assert!(StoreName::from_str("1store").is_err());
    assert!(StoreName::from_str("engine-store").is_err());
}

#[test]
fn binary_version_and_checksum_reject_bad_input() {
    assert_eq!(
        BinaryVersion::from_str("2026.12.1").unwrap().as_str(),
        "2026.12.1"
    );
    assert!(BinaryVersion::from_str("").is_err());
    assert!(BinaryVersion::from_str(" 2026.12.1 ").is_err());

    let valid = "a".repeat(64);
    assert_eq!(Checksum::from_str(&valid).unwrap().as_str(), valid);
    assert!(Checksum::from_str(&"A".repeat(64)).is_err());
    assert!(Checksum::from_str("abc").is_err());
}

#[test]
fn parses_baseline_expand_and_contract_step_filenames() {
    assert_eq!(
        parse_step_filename("000_baseline.sql").unwrap(),
        ParsedStepName {
            version: StepVersion(0),
            kind: StepKind::Baseline,
            name: "baseline".to_owned(),
        }
    );
    assert_eq!(
        parse_step_filename("001_expand_task_attempts.sql").unwrap(),
        ParsedStepName {
            version: StepVersion(1),
            kind: StepKind::Expand,
            name: "expand_task_attempts".to_owned(),
        }
    );
    assert_eq!(
        parse_step_filename("022_contract_legacy_col.sql").unwrap(),
        ParsedStepName {
            version: StepVersion(22),
            kind: StepKind::Contract,
            name: "contract_legacy_col".to_owned(),
        }
    );
}

#[test]
fn rejects_malformed_step_filenames() {
    for bad in [
        "000_baseline.txt",
        "000_expand_wrong_version.sql",
        "001_baseline.sql",
        "001_expand_.sql",
        "001_contract.sql",
        "001_rewrite_data.sql",
        "1_expand_short_digits.sql",
        "001_expand_Upper.sql",
        "4294967295_expand_reserved.sql",
    ] {
        assert!(
            parse_step_filename(bad).is_err(),
            "expected filename {bad:?} to fail"
        );
    }
}

#[test]
fn hashes_sql_to_sixty_four_hex_sha256() {
    let first = hash_sql("CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;");
    let second = hash_sql("CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;");
    let other = hash_sql("CREATE TABLE u (id UInt64) ENGINE = MergeTree ORDER BY id;");

    assert_eq!(first, second);
    assert_ne!(first, other);
    assert_eq!(first.as_str().len(), 64);
    assert_ne!(first, Checksum::zero());
}

#[test]
fn parses_clickhouse_server_versions_and_enforces_minimum() {
    assert_eq!(
        parse_server_version("26.6.8.7-stable").unwrap(),
        ServerVersion::new(26, 6, 8, 7)
    );
    assert_eq!(
        parse_server_version("25.8.1.42 (official build)").unwrap(),
        ServerVersion::new(25, 8, 1, 42)
    );
    assert_eq!(
        parse_server_version("26.6").unwrap(),
        ServerVersion::new(26, 6, 0, 0)
    );
    assert!(parse_server_version("").is_err());
    assert!(parse_server_version("not-a-version").is_err());

    let minimum = ServerVersion::new(26, 6, 0, 0);
    assert!(check_minimum_version(ServerVersion::new(26, 6, 8, 7), minimum).is_ok());
    assert!(check_minimum_version(ServerVersion::new(26, 6, 0, 0), minimum).is_ok());
    assert!(matches!(
        check_minimum_version(ServerVersion::new(25, 8, 9, 1), minimum),
        Err(StoreError::ServerTooOld { .. })
    ));
}

#[test]
fn assembles_sorted_bundle_and_rejects_missing_baseline_or_duplicates() {
    let baseline =
        "CREATE TABLE IF NOT EXISTS engine_task (id UUID) ENGINE = MergeTree ORDER BY id;";
    let expand = "ALTER TABLE engine_task ADD COLUMN extra UInt16 DEFAULT 0;";

    let bundle = assemble_bundle(
        StoreName::from_str("engine").unwrap(),
        Dialect::ClickHouse,
        ServerVersion::new(26, 6, 0, 0),
        StorePolicy::Rebuildable,
        vec![
            StepSource::new("001_expand_extra.sql", expand),
            StepSource::new("000_baseline.sql", baseline),
        ],
    )
    .unwrap();

    assert_eq!(bundle.steps.len(), 2);
    assert_eq!(bundle.steps[0].version, StepVersion::BASELINE);
    assert_eq!(bundle.steps[1].version, StepVersion(1));
    assert_eq!(bundle.data_tables(), vec!["engine_task".to_owned()]);

    let missing_baseline = assemble_bundle(
        StoreName::from_str("engine").unwrap(),
        Dialect::ClickHouse,
        ServerVersion::new(26, 6, 0, 0),
        StorePolicy::Rebuildable,
        vec![StepSource::new("001_expand_extra.sql", expand)],
    );
    assert!(matches!(
        missing_baseline,
        Err(StoreError::BundleInvariant(_))
    ));

    let duplicate_version = assemble_bundle(
        StoreName::from_str("engine").unwrap(),
        Dialect::ClickHouse,
        ServerVersion::new(26, 6, 0, 0),
        StorePolicy::Rebuildable,
        vec![
            StepSource::new("000_baseline.sql", baseline),
            StepSource::new("001_expand_first.sql", expand),
            StepSource::new("001_expand_second.sql", expand),
        ],
    );
    assert!(matches!(
        duplicate_version,
        Err(StoreError::BundleInvariant(_))
    ));
}
