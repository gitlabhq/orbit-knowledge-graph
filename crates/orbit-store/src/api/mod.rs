use std::fmt;
use std::str::FromStr;

use thiserror::Error;

pub const MIGRATIONS_TABLE: &str = "engine_schema_migrations";

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StoreName(String);

impl StoreName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for StoreName {
    type Err = StoreError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let mut chars = raw.chars();
        let valid_first = chars.next().is_some_and(|ch| ch.is_ascii_lowercase());
        let valid_rest =
            chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_');
        if valid_first && valid_rest {
            Ok(Self(raw.to_owned()))
        } else {
            Err(StoreError::InvalidStoreName(raw.to_owned()))
        }
    }
}

impl fmt::Display for StoreName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BinaryVersion(String);

impl BinaryVersion {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for BinaryVersion {
    type Err = StoreError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed != raw {
            return Err(StoreError::InvalidBinaryVersion(raw.to_owned()));
        }
        Ok(Self(trimmed.to_owned()))
    }
}

impl fmt::Display for BinaryVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Dialect {
    ClickHouse,
}

impl Dialect {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ClickHouse => "clickhouse",
        }
    }
}

impl fmt::Display for Dialect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StepVersion(pub u32);

impl StepVersion {
    pub const BASELINE: Self = Self(0);
    pub const REBUILD_MARKER: Self = Self(u32::MAX);

    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for StepVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:03}", self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StepKind {
    Baseline,
    Expand,
    Contract,
}

impl StepKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Expand => "expand",
            Self::Contract => "contract",
        }
    }
}

impl fmt::Display for StepKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Checksum(String);

impl Checksum {
    pub const LENGTH: usize = 64;

    pub fn zero() -> Self {
        Self("0".repeat(Self::LENGTH))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for Checksum {
    type Err = StoreError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let valid = raw.len() == Self::LENGTH
            && raw
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
        if valid {
            Ok(Self(raw.to_owned()))
        } else {
            Err(StoreError::InvalidChecksum(raw.to_owned()))
        }
    }
}

impl fmt::Display for Checksum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ServerVersion {
    pub major: u32,
    pub minor: u32,
    pub patch: u32,
    pub build: u32,
}

impl ServerVersion {
    pub const fn new(major: u32, minor: u32, patch: u32, build: u32) -> Self {
        Self {
            major,
            minor,
            patch,
            build,
        }
    }
}

impl fmt::Display for ServerVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.{}.{}.{}",
            self.major, self.minor, self.patch, self.build
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StorePolicy {
    Rebuildable,
    Protected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MigrationStatus {
    Seen,
    Applied,
    Failed,
}

impl MigrationStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Seen => "seen",
            Self::Applied => "applied",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepSource {
    pub filename: String,
    pub sql: String,
}

impl StepSource {
    pub fn new(filename: impl Into<String>, sql: impl Into<String>) -> Self {
        Self {
            filename: filename.into(),
            sql: sql.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationStep {
    pub version: StepVersion,
    pub kind: StepKind,
    pub name: String,
    pub sql: String,
    pub statements: Vec<String>,
    pub created_tables: Vec<String>,
    pub checksum: Checksum,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreBundle {
    pub store: StoreName,
    pub dialect: Dialect,
    pub minimum_server_version: ServerVersion,
    pub policy: StorePolicy,
    pub steps: Vec<MigrationStep>,
}

impl StoreBundle {
    pub fn data_tables(&self) -> Vec<String> {
        let mut tables = Vec::new();
        for step in &self.steps {
            for table in &step.created_tables {
                if table != MIGRATIONS_TABLE && !tables.contains(table) {
                    tables.push(table.clone());
                }
            }
        }
        tables.sort();
        tables
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationRecord {
    pub store: StoreName,
    pub version: StepVersion,
    pub name: String,
    pub checksum: Checksum,
    pub status: MigrationStatus,
    pub error: String,
    pub binary: BinaryVersion,
    pub applied_at_micros: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MigrationOutcome {
    UpToDate,
    AppliedBaseline {
        recorded_steps: usize,
    },
    AppliedSteps {
        applied: usize,
        deferred_contracts: usize,
    },
    RebuiltFromBaseline {
        failed_version: StepVersion,
        failed_step: String,
        reason: String,
        backed_up_tables: Vec<String>,
    },
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SqlPolicyError {
    #[error("migration SQL contains no statements")]
    EmptySql,
    #[error("migration SQL failed to parse: {0}")]
    ParseFailed(String),
    #[error("{kind} step forbids statement: {statement}")]
    ForbiddenStatement { kind: StepKind, statement: String },
    #[error("{kind} step forbids alter action: {action}")]
    ForbiddenAlterAction { kind: StepKind, action: String },
    #[error("expand ADD COLUMN {column} requires a DEFAULT or Nullable type")]
    MissingColumnDefault { column: String },
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("store bundle dialect {bundle} does not match database dialect {database}")]
    DialectMismatch { bundle: Dialect, database: Dialect },
    #[error("database server version {current} is below minimum {minimum}")]
    ServerTooOld {
        current: ServerVersion,
        minimum: ServerVersion,
    },
    #[error("invalid database server version: {0}")]
    InvalidServerVersion(String),
    #[error("invalid store name: {0}")]
    InvalidStoreName(String),
    #[error("invalid binary version: {0}")]
    InvalidBinaryVersion(String),
    #[error("invalid migration checksum: {0}")]
    InvalidChecksum(String),
    #[error("invalid migration step filename: {0}")]
    InvalidStepName(String),
    #[error("invalid store bundle: {0}")]
    BundleInvariant(String),
    #[error(transparent)]
    SqlPolicy(#[from] SqlPolicyError),
    #[error(
        "checksum mismatch for store {store} step {version}: expected {expected}, found {actual}"
    )]
    ChecksumMismatch {
        store: String,
        version: StepVersion,
        expected: String,
        actual: String,
    },
    #[error("protected store {store} failed on step {version} ({step}): {reason}")]
    StepFailedProtected {
        store: String,
        version: StepVersion,
        step: String,
        reason: String,
    },
    #[error(
        "store {store} already rebuilt once in binary {binary}; halting on step {version} ({step}): {reason}"
    )]
    RebuildAlreadyUsed {
        store: String,
        binary: String,
        version: StepVersion,
        step: String,
        reason: String,
    },
    #[error("database call failed: {0}")]
    Database(#[source] anyhow::Error),
}
