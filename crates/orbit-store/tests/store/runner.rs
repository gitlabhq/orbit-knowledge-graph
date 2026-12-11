use std::str::FromStr;
use std::sync::Arc;

use orbit_store::protocol::parse::assemble_bundle;
use orbit_store::runner::StoreMigrator;
use orbit_store::testkit::{FakeClock, MemoryDatabase};
use orbit_store::{
    BinaryVersion, Dialect, MIGRATIONS_TABLE, MigrationOutcome, MigrationStatus, ServerVersion,
    StepVersion, StoreBundle, StoreError, StoreName, StorePolicy,
};

fn build_bundle(policy: StorePolicy, extra_steps: &[(&str, &str)]) -> StoreBundle {
    let mut files = vec![(
        "000_baseline.sql".to_owned(),
        "CREATE TABLE IF NOT EXISTS engine_task (id UUID) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE IF NOT EXISTS engine_job (id UUID) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE IF NOT EXISTS engine_schema_migrations (store String) ENGINE = MergeTree ORDER BY store;"
            .to_owned(),
    )];
    for (name, sql) in extra_steps {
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

fn migrator(db: &Arc<MemoryDatabase>, clock: &Arc<FakeClock>, binary: &str) -> StoreMigrator {
    StoreMigrator::new(
        Arc::clone(db) as Arc<dyn orbit_store::ports::database::SqlDatabase>,
        Arc::clone(clock) as Arc<dyn orbit_store::ports::clock::Clock>,
        BinaryVersion::from_str(binary).unwrap(),
    )
}

#[tokio::test]
async fn rejects_clickhouse_below_minimum_version_before_running_ddl() {
    let db = Arc::new(MemoryDatabase::new("25.8.1.0-stable"));
    let clock = Arc::new(FakeClock::new(1_000));
    let bundle = build_bundle(StorePolicy::Rebuildable, &[]);

    let err = migrator(&db, &clock, "1.0.0")
        .migrate(&bundle)
        .await
        .unwrap_err();

    assert!(matches!(err, StoreError::ServerTooOld { .. }));
    assert!(db.recorded_ddl().is_empty());
}

#[tokio::test]
async fn applies_baseline_on_fresh_store_and_is_idempotent_on_restart() {
    let db = Arc::new(MemoryDatabase::new("26.6.8.7-stable"));
    let clock = Arc::new(FakeClock::new(1_000));
    let bundle = build_bundle(
        StorePolicy::Rebuildable,
        &[(
            "001_expand_extra.sql",
            "ALTER TABLE engine_task ADD COLUMN extra UInt16 DEFAULT 0;",
        )],
    );

    let first = migrator(&db, &clock, "1.0.0")
        .migrate(&bundle)
        .await
        .unwrap();
    assert_eq!(
        first,
        MigrationOutcome::AppliedBaseline { recorded_steps: 2 }
    );
    assert!(db.tables().contains(&"engine_task".to_owned()));
    assert!(db.tables().contains(&"engine_job".to_owned()));
    assert!(db.tables().contains(&MIGRATIONS_TABLE.to_owned()));

    let ddl_count_after_baseline = db.recorded_ddl().len();
    let second = migrator(&db, &clock, "1.0.0")
        .migrate(&bundle)
        .await
        .unwrap();
    assert_eq!(second, MigrationOutcome::UpToDate);
    assert_eq!(db.recorded_ddl().len(), ddl_count_after_baseline);
}

#[tokio::test]
async fn applies_expand_immediately_and_gates_contract_behind_next_release() {
    let db = Arc::new(MemoryDatabase::new("26.6.8.7-stable"));
    let clock = Arc::new(FakeClock::new(1_000));

    let v1 = build_bundle(StorePolicy::Rebuildable, &[]);
    migrator(&db, &clock, "1.0.0").migrate(&v1).await.unwrap();

    let v2 = build_bundle(
        StorePolicy::Rebuildable,
        &[
            (
                "001_expand_extra.sql",
                "ALTER TABLE engine_task ADD COLUMN extra UInt16 DEFAULT 0;",
            ),
            (
                "002_contract_extra.sql",
                "ALTER TABLE engine_task DROP COLUMN extra;",
            ),
        ],
    );
    let outcome_v2 = migrator(&db, &clock, "1.1.0").migrate(&v2).await.unwrap();
    assert_eq!(
        outcome_v2,
        MigrationOutcome::AppliedSteps {
            applied: 1,
            deferred_contracts: 1,
        }
    );
    assert!(
        !db.recorded_ddl()
            .iter()
            .any(|sql| sql.contains("DROP COLUMN"))
    );

    let same_release = migrator(&db, &clock, "1.1.0").migrate(&v2).await.unwrap();
    assert_eq!(same_release, MigrationOutcome::UpToDate);

    let outcome_v3 = migrator(&db, &clock, "1.2.0").migrate(&v2).await.unwrap();
    assert_eq!(
        outcome_v3,
        MigrationOutcome::AppliedSteps {
            applied: 1,
            deferred_contracts: 0,
        }
    );
    assert!(
        db.recorded_ddl()
            .iter()
            .any(|sql| sql.contains("DROP COLUMN extra"))
    );
}

#[tokio::test]
async fn rebuilds_rebuildable_store_once_per_release_and_keeps_backups_and_migrations_table() {
    let db = Arc::new(MemoryDatabase::new("26.6.8.7-stable"));
    let clock = Arc::new(FakeClock::new(5_000));

    let v1 = build_bundle(StorePolicy::Rebuildable, &[]);
    migrator(&db, &clock, "1.0.0").migrate(&v1).await.unwrap();

    db.fail_ddl_containing("ADD COLUMN broken");
    let v2 = build_bundle(
        StorePolicy::Rebuildable,
        &[(
            "001_expand_broken.sql",
            "ALTER TABLE engine_task ADD COLUMN broken UInt16 DEFAULT 0;",
        )],
    );

    clock.advance_micros(1_000);
    let rebuilt = migrator(&db, &clock, "2.0.0").migrate(&v2).await.unwrap();
    assert_eq!(
        rebuilt,
        MigrationOutcome::RebuiltFromBaseline {
            failed_version: StepVersion(1),
            failed_step: "expand_broken".to_owned(),
            reason: "injected DDL failure matching ADD COLUMN broken".to_owned(),
            backed_up_tables: vec!["engine_job".to_owned(), "engine_task".to_owned()],
        }
    );

    let tables = db.tables();
    assert!(tables.contains(&"engine_task".to_owned()));
    assert!(tables.contains(&"engine_job".to_owned()));
    assert!(tables.contains(&MIGRATIONS_TABLE.to_owned()));
    assert!(tables.iter().any(|t| t.starts_with("engine_task__backup_")));
    assert!(tables.iter().any(|t| t.starts_with("engine_job__backup_")));
    assert!(
        !tables
            .iter()
            .any(|t| t.starts_with("engine_schema_migrations__backup_"))
    );

    let v2_next_step = build_bundle(
        StorePolicy::Rebuildable,
        &[
            (
                "001_expand_broken.sql",
                "ALTER TABLE engine_task ADD COLUMN broken UInt16 DEFAULT 0;",
            ),
            (
                "002_expand_broken_again.sql",
                "ALTER TABLE engine_task ADD COLUMN broken UInt16 DEFAULT 1;",
            ),
        ],
    );
    let halted = migrator(&db, &clock, "2.0.0")
        .migrate(&v2_next_step)
        .await
        .unwrap_err();
    assert!(matches!(halted, StoreError::RebuildAlreadyUsed { .. }));

    clock.advance_micros(1_000);
    let next_release = migrator(&db, &clock, "2.1.0")
        .migrate(&v2_next_step)
        .await
        .unwrap();
    assert!(matches!(
        next_release,
        MigrationOutcome::RebuiltFromBaseline { .. }
    ));
}

#[tokio::test]
async fn protected_store_halts_on_failed_step_without_rebuilding() {
    let db = Arc::new(MemoryDatabase::new("26.6.8.7-stable"));
    let clock = Arc::new(FakeClock::new(1_000));

    let v1 = build_bundle(StorePolicy::Protected, &[]);
    migrator(&db, &clock, "1.0.0").migrate(&v1).await.unwrap();

    db.fail_ddl_containing("ADD COLUMN broken");
    let v2 = build_bundle(
        StorePolicy::Protected,
        &[(
            "001_expand_broken.sql",
            "ALTER TABLE engine_task ADD COLUMN broken UInt16 DEFAULT 0;",
        )],
    );

    let err = migrator(&db, &clock, "2.0.0")
        .migrate(&v2)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StepFailedProtected { .. }));
    assert!(!db.tables().iter().any(|t| t.contains("__backup_")));

    let records = db.records(&v2.store);
    assert!(
        records
            .iter()
            .any(|r| { r.version == StepVersion(1) && r.status == MigrationStatus::Failed })
    );
}

#[tokio::test]
async fn drop_table_contract_removes_table_in_memory_database() {
    let db = Arc::new(MemoryDatabase::new("26.6.8.7-stable"));
    let clock = Arc::new(FakeClock::new(1_000));

    let v1 = build_bundle(StorePolicy::Rebuildable, &[]);
    migrator(&db, &clock, "1.0.0").migrate(&v1).await.unwrap();
    assert!(db.tables().contains(&"engine_job".to_owned()));

    let v2 = build_bundle(
        StorePolicy::Rebuildable,
        &[(
            "001_contract_drop_job.sql",
            "DROP TABLE IF EXISTS engine_job;",
        )],
    );
    migrator(&db, &clock, "1.1.0").migrate(&v2).await.unwrap();
    assert!(db.tables().contains(&"engine_job".to_owned()));

    migrator(&db, &clock, "1.2.0").migrate(&v2).await.unwrap();
    assert!(!db.tables().contains(&"engine_job".to_owned()));
}
