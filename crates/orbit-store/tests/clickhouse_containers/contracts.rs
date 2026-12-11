use std::str::FromStr;
use std::sync::Arc;

use orbit_store::clickhouse::ClickHouseDatabase;
use orbit_store::ports::clock::{Clock, SystemClock};
use orbit_store::ports::database::SqlDatabase;
use orbit_store::protocol::parse::assemble_bundle;
use orbit_store::{
    BinaryVersion, Dialect, MIGRATIONS_TABLE, MigrationOutcome, ServerVersion, StepVersion,
    StoreBundle, StoreError, StoreMigrator, StoreName, StorePolicy, engine_clickhouse_bundle,
};

use crate::server::connect_to_fresh_database;

fn make_migrator(db: &Arc<ClickHouseDatabase>, binary: &str) -> StoreMigrator {
    StoreMigrator::new(
        Arc::clone(db) as Arc<dyn SqlDatabase>,
        Arc::new(SystemClock) as Arc<dyn Clock>,
        BinaryVersion::from_str(binary).unwrap(),
    )
}

fn custom_bundle(policy: StorePolicy, extra: &[(&str, &str)]) -> StoreBundle {
    let baseline = include_str!("../../../../stores/engine/clickhouse/000_baseline.sql");
    let mut files = vec![("000_baseline.sql".to_owned(), baseline.to_owned())];
    for (name, sql) in extra {
        files.push(((*name).to_owned(), (*sql).to_owned()));
    }
    assemble_bundle(
        StoreName::from_str("engine").unwrap(),
        Dialect::ClickHouse,
        ServerVersion::new(26, 6, 0, 0),
        policy,
        files,
    )
    .unwrap()
}

#[tokio::test]
async fn embedded_engine_baseline_applies_and_restarts_up_to_date() {
    let harness = connect_to_fresh_database().await;
    let db = Arc::new(ClickHouseDatabase::new(harness.client.clone()));
    let bundle = engine_clickhouse_bundle().unwrap();

    let first = make_migrator(&db, "1.0.0").migrate(&bundle).await.unwrap();
    assert_eq!(
        first,
        MigrationOutcome::AppliedBaseline { recorded_steps: 1 }
    );

    let tables = db.list_tables().await.unwrap();
    for expected in [
        "engine_campaign",
        "engine_check",
        "engine_generation",
        "engine_job",
        "engine_schema_migrations",
        "engine_task",
    ] {
        assert!(
            tables.iter().any(|table| table == expected),
            "missing table {expected} in {tables:?}"
        );
    }

    let second = make_migrator(&db, "1.0.0").migrate(&bundle).await.unwrap();
    assert_eq!(second, MigrationOutcome::UpToDate);
}

#[tokio::test]
async fn expand_runs_immediately_and_contract_waits_for_next_release() {
    let harness = connect_to_fresh_database().await;
    let db = Arc::new(ClickHouseDatabase::new(harness.client.clone()));

    let v1 = custom_bundle(StorePolicy::Rebuildable, &[]);
    make_migrator(&db, "1.0.0").migrate(&v1).await.unwrap();

    let v2 = custom_bundle(
        StorePolicy::Rebuildable,
        &[
            (
                "001_expand_extra_note.sql",
                "ALTER TABLE engine_task ADD COLUMN IF NOT EXISTS extra_note String DEFAULT '';",
            ),
            (
                "002_contract_extra_note.sql",
                "ALTER TABLE engine_task DROP COLUMN IF EXISTS extra_note;",
            ),
        ],
    );

    let migrated_v2 = make_migrator(&db, "1.1.0").migrate(&v2).await.unwrap();
    assert_eq!(
        migrated_v2,
        MigrationOutcome::AppliedSteps {
            applied: 1,
            deferred_contracts: 1,
        }
    );

    let cols_after_expand: Vec<String> = harness
        .client
        .query("SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'engine_task'")
        .fetch_all()
        .await
        .unwrap();
    assert!(cols_after_expand.iter().any(|col| col == "extra_note"));

    let repeat_same_release = make_migrator(&db, "1.1.0").migrate(&v2).await.unwrap();
    assert_eq!(repeat_same_release, MigrationOutcome::UpToDate);

    let next_release = make_migrator(&db, "1.2.0").migrate(&v2).await.unwrap();
    assert_eq!(
        next_release,
        MigrationOutcome::AppliedSteps {
            applied: 1,
            deferred_contracts: 0,
        }
    );

    let cols_after_contract: Vec<String> = harness
        .client
        .query("SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'engine_task'")
        .fetch_all()
        .await
        .unwrap();
    assert!(!cols_after_contract.iter().any(|col| col == "extra_note"));
}

#[tokio::test]
async fn failed_step_rebuilds_from_baseline_once_per_release_and_preserves_backups() {
    let harness = connect_to_fresh_database().await;
    let db = Arc::new(ClickHouseDatabase::new(harness.client.clone()));

    let v1 = custom_bundle(StorePolicy::Rebuildable, &[]);
    make_migrator(&db, "1.0.0").migrate(&v1).await.unwrap();

    let broken = custom_bundle(
        StorePolicy::Rebuildable,
        &[(
            "001_expand_missing_table.sql",
            "ALTER TABLE engine_missing ADD COLUMN extra UInt16 DEFAULT 0;",
        )],
    );
    let outcome = make_migrator(&db, "2.0.0").migrate(&broken).await.unwrap();
    assert!(matches!(
        outcome,
        MigrationOutcome::RebuiltFromBaseline {
            failed_version: StepVersion(1),
            ..
        }
    ));

    let tables = db.list_tables().await.unwrap();
    assert!(tables.iter().any(|t| t == "engine_task"));
    assert!(tables.iter().any(|t| t == MIGRATIONS_TABLE));
    assert!(tables.iter().any(|t| t.starts_with("engine_task__backup_")));
    assert!(
        !tables
            .iter()
            .any(|t| t.starts_with("engine_schema_migrations__backup_"))
    );

    let broken_again = custom_bundle(
        StorePolicy::Rebuildable,
        &[
            (
                "001_expand_missing_table.sql",
                "ALTER TABLE engine_missing ADD COLUMN extra UInt16 DEFAULT 0;",
            ),
            (
                "002_expand_missing_again.sql",
                "ALTER TABLE engine_missing ADD COLUMN extra_two UInt16 DEFAULT 0;",
            ),
        ],
    );
    let second_failure = make_migrator(&db, "2.0.0")
        .migrate(&broken_again)
        .await
        .unwrap_err();
    assert!(matches!(
        second_failure,
        StoreError::RebuildAlreadyUsed { .. }
    ));
}

#[tokio::test]
async fn server_version_check_halts_before_creating_tables() {
    let harness = connect_to_fresh_database().await;
    let db = Arc::new(ClickHouseDatabase::new(harness.client.clone()));

    let mut bundle = engine_clickhouse_bundle().unwrap();
    bundle.minimum_server_version = ServerVersion::new(99, 0, 0, 0);

    let err = make_migrator(&db, "1.0.0")
        .migrate(&bundle)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ServerTooOld { .. }));
    assert!(db.list_tables().await.unwrap().is_empty());
}

#[tokio::test]
async fn protected_store_halts_on_real_clickhouse_failure_without_renaming_tables() {
    let harness = connect_to_fresh_database().await;
    let db = Arc::new(ClickHouseDatabase::new(harness.client.clone()));

    let v1 = custom_bundle(StorePolicy::Protected, &[]);
    make_migrator(&db, "1.0.0").migrate(&v1).await.unwrap();

    let broken = custom_bundle(
        StorePolicy::Protected,
        &[(
            "001_expand_missing_table.sql",
            "ALTER TABLE engine_missing ADD COLUMN extra UInt16 DEFAULT 0;",
        )],
    );
    let err = make_migrator(&db, "2.0.0")
        .migrate(&broken)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StepFailedProtected { .. }));

    let tables = db.list_tables().await.unwrap();
    assert!(!tables.iter().any(|t| t.contains("__backup_")));
}

#[tokio::test]
async fn checksum_mismatch_halts_before_applying_new_steps_on_real_clickhouse() {
    let harness = connect_to_fresh_database().await;
    let db = Arc::new(ClickHouseDatabase::new(harness.client.clone()));

    let v1 = custom_bundle(StorePolicy::Rebuildable, &[]);
    make_migrator(&db, "1.0.0").migrate(&v1).await.unwrap();

    let tampered = assemble_bundle(
        StoreName::from_str("engine").unwrap(),
        Dialect::ClickHouse,
        ServerVersion::new(26, 6, 0, 0),
        StorePolicy::Rebuildable,
        vec![(
            "000_baseline.sql".to_owned(),
            "CREATE TABLE IF NOT EXISTS engine_task (id UUID) ENGINE = MergeTree ORDER BY id;"
                .to_owned(),
        )],
    )
    .unwrap();
    let err = make_migrator(&db, "1.1.0")
        .migrate(&tampered)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ChecksumMismatch { .. }));
}
