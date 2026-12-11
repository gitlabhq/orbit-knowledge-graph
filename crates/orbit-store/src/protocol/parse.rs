use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::str::FromStr;

use sha2::{Digest, Sha256};

use crate::api::{
    Checksum, Dialect, MigrationStep, ServerVersion, StepKind, StepVersion, StoreBundle,
    StoreError, StoreName, StorePolicy,
};
use crate::protocol::sql_guard::check_step_sql;

pub fn parse_step_filename(filename: &str) -> Result<(StepVersion, StepKind, String), StoreError> {
    let Some(stem) = filename.strip_suffix(".sql") else {
        return Err(StoreError::InvalidStepName(filename.to_owned()));
    };
    let Some((digits, rest)) = stem.split_once('_') else {
        return Err(StoreError::InvalidStepName(filename.to_owned()));
    };

    if digits.len() < 3 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(StoreError::InvalidStepName(filename.to_owned()));
    }
    let raw_version: u32 = digits
        .parse()
        .map_err(|_| StoreError::InvalidStepName(filename.to_owned()))?;

    let version = StepVersion(raw_version);
    if version == StepVersion::REBUILD_MARKER {
        return Err(StoreError::InvalidStepName(filename.to_owned()));
    }

    let kind = parse_step_kind(version, rest)
        .ok_or_else(|| StoreError::InvalidStepName(filename.to_owned()))?;
    Ok((version, kind, rest.to_owned()))
}

fn parse_step_kind(version: StepVersion, rest: &str) -> Option<StepKind> {
    if rest == "baseline" {
        return (version == StepVersion::BASELINE).then_some(StepKind::Baseline);
    }
    if version == StepVersion::BASELINE {
        return None;
    }

    let (kind, suffix) = if let Some(suffix) = rest.strip_prefix("expand_") {
        (StepKind::Expand, suffix)
    } else {
        let suffix = rest.strip_prefix("contract_")?;
        (StepKind::Contract, suffix)
    };

    is_valid_snake_suffix(suffix).then_some(kind)
}

fn is_valid_snake_suffix(suffix: &str) -> bool {
    let mut chars = suffix.chars();
    let starts_lowercase = chars.next().is_some_and(|ch| ch.is_ascii_lowercase());
    starts_lowercase
        && chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')
        && !suffix.ends_with('_')
}

pub fn hash_sql(sql: &str) -> Checksum {
    let digest = Sha256::digest(sql.as_bytes());
    let mut hex = String::with_capacity(Checksum::LENGTH);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Checksum::from_str(&hex).unwrap_or_else(|_| Checksum::zero())
}

pub fn assemble_bundle(
    store: StoreName,
    dialect: Dialect,
    minimum_server_version: ServerVersion,
    policy: StorePolicy,
    raw_files: Vec<(String, String)>,
) -> Result<StoreBundle, StoreError> {
    let mut steps = Vec::with_capacity(raw_files.len());
    let mut seen_versions = BTreeSet::new();

    for (filename, sql) in raw_files {
        let (version, kind, name) = parse_step_filename(&filename)?;
        if !seen_versions.insert(version) {
            return Err(StoreError::BundleInvariant(format!(
                "duplicate step version {version}"
            )));
        }
        let checked = check_step_sql(dialect, kind, &sql)?;
        let checksum = hash_sql(&sql);
        steps.push(MigrationStep {
            version,
            kind,
            name,
            sql,
            statements: checked.statements,
            created_tables: checked.created_tables,
            checksum,
        });
    }

    steps.sort_by_key(|step| step.version);
    let has_baseline = steps
        .first()
        .is_some_and(|step| step.version == StepVersion::BASELINE);
    if !has_baseline {
        return Err(StoreError::BundleInvariant(
            "store bundle requires 000_baseline.sql".to_owned(),
        ));
    }

    Ok(StoreBundle {
        store,
        dialect,
        minimum_server_version,
        policy,
        steps,
    })
}
