use std::str::FromStr;

use orbit_store::protocol::parse::assemble_bundle;
use orbit_store::protocol::plan::{
    FailureDecision, PlanAction, build_plan, decide_after_failure, next_applied_at_micros,
};
use orbit_store::{
    BinaryVersion, Checksum, Dialect, MIGRATIONS_TABLE, MigrationRecord, MigrationStatus,
    ServerVersion, StepVersion, StoreBundle, StoreError, StoreName, StorePolicy,
};

fn sample_bundle(policy: StorePolicy) -> StoreBundle {
    assemble_bundle(
        StoreName::from_str("engine").unwrap(),
        Dialect::ClickHouse,
        ServerVersion::new(26, 6, 0, 0),
        policy,
        vec![
            (
                "000_baseline.sql".to_owned(),
                "CREATE TABLE IF NOT EXISTS engine_task (id UUID) ENGINE = MergeTree ORDER BY id;
                 CREATE TABLE IF NOT EXISTS engine_schema_migrations (store String) ENGINE = MergeTree ORDER BY store;"
                    .to_owned(),
            ),
            (
                "001_expand_extra.sql".to_owned(),
                "ALTER TABLE engine_task ADD COLUMN extra UInt16 DEFAULT 0;".to_owned(),
            ),
            (
                "002_contract_extra.sql".to_owned(),
                "ALTER TABLE engine_task DROP COLUMN extra;".to_owned(),
            ),
        ],
    )
    .unwrap()
}

fn record_for(
    bundle: &StoreBundle,
    version: StepVersion,
    status: MigrationStatus,
    binary: &str,
) -> MigrationRecord {
    let step = bundle
        .steps
        .iter()
        .find(|step| step.version == version)
        .unwrap();
    MigrationRecord {
        store: bundle.store.clone(),
        version,
        name: step.name.clone(),
        checksum: step.checksum.clone(),
        status,
        error: String::new(),
        binary: BinaryVersion::from_str(binary).unwrap(),
        applied_at_micros: 1_000,
    }
}

#[test]
fn fresh_store_plans_baseline_and_marks_existing_steps_applied() {
    let bundle = sample_bundle(StorePolicy::Rebuildable);
    let binary = BinaryVersion::from_str("1.0.0").unwrap();

    let actions = build_plan(&bundle, &binary, &[]).unwrap();

    assert_eq!(actions.len(), 1);
    match &actions[0] {
        PlanAction::RunBaseline {
            step,
            also_mark_applied,
        } => {
            assert_eq!(step.version, StepVersion::BASELINE);
            assert_eq!(also_mark_applied.len(), 2);
            assert_eq!(also_mark_applied[0].version, StepVersion(1));
            assert_eq!(also_mark_applied[1].version, StepVersion(2));
        }
        other => panic!("expected RunBaseline, got {other:?}"),
    }
}

#[test]
fn existing_store_applies_expand_and_defers_new_contract_for_one_release() {
    let bundle = sample_bundle(StorePolicy::Rebuildable);
    let release_one = BinaryVersion::from_str("1.1.0").unwrap();
    let history = vec![record_for(
        &bundle,
        StepVersion::BASELINE,
        MigrationStatus::Applied,
        "1.0.0",
    )];

    let actions = build_plan(&bundle, &release_one, &history).unwrap();
    assert_eq!(actions.len(), 2);
    assert!(matches!(&actions[0], PlanAction::ApplyStep(s) if s.version == StepVersion(1)));
    assert!(
        matches!(&actions[1], PlanAction::RecordContractSeen(s) if s.version == StepVersion(2))
    );

    let after_release_one = vec![
        record_for(
            &bundle,
            StepVersion::BASELINE,
            MigrationStatus::Applied,
            "1.0.0",
        ),
        record_for(&bundle, StepVersion(1), MigrationStatus::Applied, "1.1.0"),
        record_for(&bundle, StepVersion(2), MigrationStatus::Seen, "1.1.0"),
    ];

    let same_release_again = build_plan(&bundle, &release_one, &after_release_one).unwrap();
    assert!(same_release_again.is_empty());

    let release_two = BinaryVersion::from_str("1.2.0").unwrap();
    let next_release = build_plan(&bundle, &release_two, &after_release_one).unwrap();
    assert_eq!(next_release.len(), 1);
    assert!(matches!(&next_release[0], PlanAction::ApplyStep(s) if s.version == StepVersion(2)));
}

#[test]
fn checksum_mismatch_on_applied_or_seen_step_fails_planning() {
    let bundle = sample_bundle(StorePolicy::Rebuildable);
    let binary = BinaryVersion::from_str("1.1.0").unwrap();
    let mut bad = record_for(
        &bundle,
        StepVersion::BASELINE,
        MigrationStatus::Applied,
        "1.0.0",
    );
    bad.checksum = Checksum::from_str(&"f".repeat(64)).unwrap();

    let err = build_plan(&bundle, &binary, &[bad]).unwrap_err();
    assert!(matches!(err, StoreError::ChecksumMismatch { .. }));
}

#[test]
fn failure_decision_respects_protected_policy_and_once_per_release_rebuild_limit() {
    let existing = vec![
        "engine_task".to_owned(),
        MIGRATIONS_TABLE.to_owned(),
        "unrelated_table".to_owned(),
    ];
    let binary = BinaryVersion::from_str("2.0.0").unwrap();

    let protected = sample_bundle(StorePolicy::Protected);
    assert_eq!(
        decide_after_failure(&protected, &binary, &[], &existing),
        FailureDecision::HaltProtected
    );

    let rebuildable = sample_bundle(StorePolicy::Rebuildable);
    assert_eq!(
        decide_after_failure(&rebuildable, &binary, &[], &existing),
        FailureDecision::RebuildFromBaseline {
            backup_tables: vec!["engine_task".to_owned()],
        }
    );

    let rebuild_marker = MigrationRecord {
        store: rebuildable.store.clone(),
        version: StepVersion::REBUILD_MARKER,
        name: "rebuild".to_owned(),
        checksum: Checksum::zero(),
        status: MigrationStatus::Failed,
        error: "first failure".to_owned(),
        binary: binary.clone(),
        applied_at_micros: 2_000,
    };
    assert_eq!(
        decide_after_failure(
            &rebuildable,
            &binary,
            std::slice::from_ref(&rebuild_marker),
            &existing
        ),
        FailureDecision::HaltRebuildAlreadyUsed
    );

    let next_binary = BinaryVersion::from_str("2.1.0").unwrap();
    assert_eq!(
        decide_after_failure(&rebuildable, &next_binary, &[rebuild_marker], &existing),
        FailureDecision::RebuildFromBaseline {
            backup_tables: vec!["engine_task".to_owned()],
        }
    );
}

#[test]
fn next_applied_at_micros_is_strictly_monotonic() {
    assert_eq!(next_applied_at_micros(100, None), 100);
    assert_eq!(next_applied_at_micros(200, Some(100)), 200);
    assert_eq!(next_applied_at_micros(100, Some(100)), 101);
    assert_eq!(next_applied_at_micros(50, Some(100)), 101);
}
