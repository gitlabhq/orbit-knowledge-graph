use std::collections::BTreeMap;
use std::sync::Arc;

use crate::api::{
    BinaryVersion, Checksum, MigrationOutcome, MigrationRecord, MigrationStatus, MigrationStep,
    StepVersion, StoreBundle, StoreError,
};
use crate::ports::clock::Clock;
use crate::ports::database::SqlDatabase;
use crate::protocol::plan::{
    FailureDecision, PlanAction, build_plan, decide_after_failure, next_applied_at_micros,
};
use crate::protocol::version::{check_minimum_version, parse_server_version};

pub struct StoreMigrator {
    database: Arc<dyn SqlDatabase>,
    clock: Arc<dyn Clock>,
    binary: BinaryVersion,
}

impl StoreMigrator {
    pub fn new(
        database: Arc<dyn SqlDatabase>,
        clock: Arc<dyn Clock>,
        binary: BinaryVersion,
    ) -> Self {
        Self {
            database,
            clock,
            binary,
        }
    }

    pub async fn migrate(&self, bundle: &StoreBundle) -> Result<MigrationOutcome, StoreError> {
        self.check_server_version(bundle).await?;
        self.database
            .create_migrations_table()
            .await
            .map_err(StoreError::Database)?;

        let history = self
            .database
            .list_migrations(&bundle.store)
            .await
            .map_err(StoreError::Database)?;
        let actions = build_plan(bundle, &self.binary, &history)?;
        if actions.is_empty() {
            return Ok(MigrationOutcome::UpToDate);
        }

        let mut timestamps = applied_timestamps_by_version(&history);
        self.apply_plan(bundle, &history, actions, &mut timestamps)
            .await
    }

    async fn check_server_version(&self, bundle: &StoreBundle) -> Result<(), StoreError> {
        let raw_version = self
            .database
            .server_version()
            .await
            .map_err(StoreError::Database)?;
        let current = parse_server_version(&raw_version)?;
        check_minimum_version(current, bundle.minimum_server_version)?;

        let version_text = current.to_string();
        orbit_log_fields::info!(
            safe(CLICKHOUSE_VERSION) = version_text.as_str(),
            safe(RELEASE) = self.binary.as_str(),
            "store database version satisfies minimum requirement"
        );

        Ok(())
    }

    async fn apply_plan(
        &self,
        bundle: &StoreBundle,
        history: &[MigrationRecord],
        actions: Vec<PlanAction>,
        timestamps: &mut BTreeMap<StepVersion, i64>,
    ) -> Result<MigrationOutcome, StoreError> {
        let mut applied = 0usize;
        let mut deferred_contracts = 0usize;

        for action in actions {
            match action {
                PlanAction::RunBaseline {
                    step,
                    also_mark_applied,
                } => {
                    return self
                        .apply_baseline(bundle, &step, &also_mark_applied, timestamps)
                        .await;
                }
                PlanAction::RecordContractSeen(step) => {
                    self.record_step(bundle, &step, MigrationStatus::Seen, "", timestamps)
                        .await?;
                    deferred_contracts += 1;
                }
                PlanAction::ApplyStep(step) => {
                    if let Err(error) = self.run_step_statements(&step).await {
                        let reason = error.to_string();
                        self.record_step(
                            bundle,
                            &step,
                            MigrationStatus::Failed,
                            &reason,
                            timestamps,
                        )
                        .await?;
                        return self
                            .apply_failure_policy(bundle, history, &step, reason, timestamps)
                            .await;
                    }
                    self.record_step(bundle, &step, MigrationStatus::Applied, "", timestamps)
                        .await?;
                    applied += 1;
                }
            }
        }

        Ok(MigrationOutcome::AppliedSteps {
            applied,
            deferred_contracts,
        })
    }

    async fn apply_baseline(
        &self,
        bundle: &StoreBundle,
        baseline: &MigrationStep,
        also_mark_applied: &[MigrationStep],
        timestamps: &mut BTreeMap<StepVersion, i64>,
    ) -> Result<MigrationOutcome, StoreError> {
        if let Err(error) = self.run_step_statements(baseline).await {
            let reason = error.to_string();
            let _ = self
                .record_step(
                    bundle,
                    baseline,
                    MigrationStatus::Failed,
                    &reason,
                    timestamps,
                )
                .await;
            return Err(StoreError::Database(error));
        }

        self.record_step(bundle, baseline, MigrationStatus::Applied, "", timestamps)
            .await?;
        for step in also_mark_applied {
            self.record_step(bundle, step, MigrationStatus::Applied, "", timestamps)
                .await?;
        }

        Ok(MigrationOutcome::AppliedBaseline {
            recorded_steps: 1 + also_mark_applied.len(),
        })
    }

    async fn apply_failure_policy(
        &self,
        bundle: &StoreBundle,
        history: &[MigrationRecord],
        failed_step: &MigrationStep,
        reason: String,
        timestamps: &mut BTreeMap<StepVersion, i64>,
    ) -> Result<MigrationOutcome, StoreError> {
        let existing_tables = self
            .database
            .list_tables()
            .await
            .map_err(StoreError::Database)?;

        match decide_after_failure(bundle, &self.binary, history, &existing_tables) {
            FailureDecision::HaltProtected => Err(StoreError::StepFailedProtected {
                store: bundle.store.to_string(),
                version: failed_step.version,
                step: failed_step.name.clone(),
                reason,
            }),
            FailureDecision::HaltRebuildAlreadyUsed => Err(StoreError::RebuildAlreadyUsed {
                store: bundle.store.to_string(),
                binary: self.binary.to_string(),
                version: failed_step.version,
                step: failed_step.name.clone(),
                reason,
            }),
            FailureDecision::RebuildFromBaseline { backup_tables } => {
                self.rebuild_store(bundle, failed_step, reason, backup_tables, timestamps)
                    .await
            }
        }
    }

    async fn rebuild_store(
        &self,
        bundle: &StoreBundle,
        failed_step: &MigrationStep,
        reason: String,
        backup_tables: Vec<String>,
        timestamps: &mut BTreeMap<StepVersion, i64>,
    ) -> Result<MigrationOutcome, StoreError> {
        let now = self.clock.now_micros().await;
        let suffix = format!("__backup_{now}");
        for table in &backup_tables {
            let backup_name = format!("{table}{suffix}");
            self.database
                .rename_table(table, &backup_name)
                .await
                .map_err(StoreError::Database)?;
        }

        let Some(baseline) = bundle.steps.first() else {
            return Err(StoreError::BundleInvariant(
                "store bundle has no baseline step".to_owned(),
            ));
        };

        self.run_step_statements(baseline)
            .await
            .map_err(StoreError::Database)?;
        for step in &bundle.steps {
            self.record_step(bundle, step, MigrationStatus::Applied, "", timestamps)
                .await?;
        }
        self.record_rebuild_marker(bundle, &reason, timestamps)
            .await?;

        orbit_log_fields::warn!(
            safe(REBUILT_TABLE_COUNT) = backup_tables.len(),
            safe(MIGRATION_VERSION) = failed_step.version.get(),
            safe(RELEASE) = self.binary.as_str(),
            safe(ERROR_TYPE) = "store_rebuilt",
            expanded(ERROR_MESSAGE) = reason.as_str(),
            "rebuilt store tables from baseline after migration failure"
        );

        Ok(MigrationOutcome::RebuiltFromBaseline {
            failed_version: failed_step.version,
            failed_step: failed_step.name.clone(),
            reason,
            backed_up_tables: backup_tables,
        })
    }

    async fn run_step_statements(&self, step: &MigrationStep) -> anyhow::Result<()> {
        for statement in &step.statements {
            self.database.run_ddl(statement).await?;
        }
        Ok(())
    }

    async fn record_step(
        &self,
        bundle: &StoreBundle,
        step: &MigrationStep,
        status: MigrationStatus,
        error: &str,
        timestamps: &mut BTreeMap<StepVersion, i64>,
    ) -> Result<(), StoreError> {
        let now = self.clock.now_micros().await;
        let applied_at_micros = next_applied_at_micros(now, timestamps.get(&step.version).copied());

        let record = MigrationRecord {
            store: bundle.store.clone(),
            version: step.version,
            name: step.name.clone(),
            checksum: step.checksum.clone(),
            status,
            error: error.to_owned(),
            binary: self.binary.clone(),
            applied_at_micros,
        };

        self.database
            .record_migration(&record)
            .await
            .map_err(StoreError::Database)?;
        timestamps.insert(step.version, applied_at_micros);

        Ok(())
    }

    async fn record_rebuild_marker(
        &self,
        bundle: &StoreBundle,
        reason: &str,
        timestamps: &mut BTreeMap<StepVersion, i64>,
    ) -> Result<(), StoreError> {
        let now = self.clock.now_micros().await;
        let version = StepVersion::REBUILD_MARKER;
        let applied_at_micros = next_applied_at_micros(now, timestamps.get(&version).copied());

        let record = MigrationRecord {
            store: bundle.store.clone(),
            version,
            name: "rebuild".to_owned(),
            checksum: Checksum::zero(),
            status: MigrationStatus::Failed,
            error: reason.to_owned(),
            binary: self.binary.clone(),
            applied_at_micros,
        };

        self.database
            .record_migration(&record)
            .await
            .map_err(StoreError::Database)?;
        timestamps.insert(version, applied_at_micros);

        Ok(())
    }
}

fn applied_timestamps_by_version(history: &[MigrationRecord]) -> BTreeMap<StepVersion, i64> {
    history
        .iter()
        .map(|record| (record.version, record.applied_at_micros))
        .collect()
}
