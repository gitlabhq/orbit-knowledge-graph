use std::collections::BTreeMap;

use crate::api::{
    BinaryVersion, MIGRATIONS_TABLE, MigrationRecord, MigrationStatus, MigrationStep, StepKind,
    StepVersion, StoreBundle, StoreError, StorePolicy,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanAction {
    RunBaseline {
        step: MigrationStep,
        also_mark_applied: Vec<MigrationStep>,
    },
    ApplyStep(MigrationStep),
    RecordContractSeen(MigrationStep),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FailureDecision {
    HaltProtected,
    HaltRebuildAlreadyUsed,
    RebuildFromBaseline { backup_tables: Vec<String> },
}

pub fn build_plan(
    bundle: &StoreBundle,
    binary: &BinaryVersion,
    history: &[MigrationRecord],
) -> Result<Vec<PlanAction>, StoreError> {
    let by_version = index_step_history(history);
    check_recorded_checksums(bundle, &by_version)?;

    let baseline_applied = by_version
        .get(&StepVersion::BASELINE)
        .is_some_and(|record| record.status == MigrationStatus::Applied);
    if !baseline_applied {
        let Some((baseline, rest)) = bundle.steps.split_first() else {
            return Err(StoreError::BundleInvariant(
                "store bundle has no baseline step".to_owned(),
            ));
        };
        return Ok(vec![PlanAction::RunBaseline {
            step: baseline.clone(),
            also_mark_applied: rest.to_vec(),
        }]);
    }

    let mut actions = Vec::new();
    for step in bundle
        .steps
        .iter()
        .filter(|step| step.version != StepVersion::BASELINE)
    {
        if let Some(action) = plan_single_step(step, binary, by_version.get(&step.version).copied())
        {
            actions.push(action);
        }
    }
    Ok(actions)
}

fn index_step_history(history: &[MigrationRecord]) -> BTreeMap<StepVersion, &MigrationRecord> {
    history
        .iter()
        .filter(|record| record.version != StepVersion::REBUILD_MARKER)
        .map(|record| (record.version, record))
        .collect()
}

fn check_recorded_checksums(
    bundle: &StoreBundle,
    by_version: &BTreeMap<StepVersion, &MigrationRecord>,
) -> Result<(), StoreError> {
    for step in &bundle.steps {
        let Some(record) = by_version.get(&step.version) else {
            continue;
        };
        let immutable = matches!(
            record.status,
            MigrationStatus::Applied | MigrationStatus::Seen
        );
        if immutable && record.checksum != step.checksum {
            return Err(StoreError::ChecksumMismatch {
                store: bundle.store.to_string(),
                version: step.version,
                expected: record.checksum.to_string(),
                actual: step.checksum.to_string(),
            });
        }
    }
    Ok(())
}

fn plan_single_step(
    step: &MigrationStep,
    binary: &BinaryVersion,
    existing: Option<&MigrationRecord>,
) -> Option<PlanAction> {
    match existing.map(|record| record.status) {
        Some(MigrationStatus::Applied) => None,
        Some(MigrationStatus::Seen) => {
            let record = existing?;
            if step.kind == StepKind::Contract && record.binary == *binary {
                None
            } else {
                Some(PlanAction::ApplyStep(step.clone()))
            }
        }
        Some(MigrationStatus::Failed) => Some(PlanAction::ApplyStep(step.clone())),
        None => match step.kind {
            StepKind::Contract => Some(PlanAction::RecordContractSeen(step.clone())),
            StepKind::Baseline | StepKind::Expand => Some(PlanAction::ApplyStep(step.clone())),
        },
    }
}

pub fn decide_after_failure(
    bundle: &StoreBundle,
    binary: &BinaryVersion,
    history: &[MigrationRecord],
    existing_tables: &[String],
) -> FailureDecision {
    if bundle.policy == StorePolicy::Protected {
        return FailureDecision::HaltProtected;
    }
    let already_rebuilt = history
        .iter()
        .any(|record| record.version == StepVersion::REBUILD_MARKER && record.binary == *binary);
    if already_rebuilt {
        return FailureDecision::HaltRebuildAlreadyUsed;
    }
    let owned = bundle.owned_tables();
    let mut backup_tables: Vec<String> = existing_tables
        .iter()
        .filter(|table| table.as_str() != MIGRATIONS_TABLE && owned.contains(table))
        .cloned()
        .collect();
    backup_tables.sort();
    backup_tables.dedup();
    FailureDecision::RebuildFromBaseline { backup_tables }
}

pub fn next_applied_at_micros(now_micros: i64, previous_micros: Option<i64>) -> i64 {
    previous_micros.map_or(now_micros, |prev| now_micros.max(prev.saturating_add(1)))
}
