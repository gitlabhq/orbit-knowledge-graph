use std::collections::{BTreeMap, BTreeSet};

use anyhow::{anyhow, bail};
use async_trait::async_trait;
use parking_lot::Mutex;

use crate::api::{Dialect, MIGRATIONS_TABLE, MigrationRecord, StepVersion, StoreName};
use crate::ports::clock::Clock;
use crate::ports::database::SqlDatabase;
use crate::protocol::sql_rules::{DdlStatement, parse_clickhouse_ddl};

pub struct FakeClock {
    now_micros: Mutex<i64>,
}

impl FakeClock {
    pub fn new(start_micros: i64) -> Self {
        Self {
            now_micros: Mutex::new(start_micros),
        }
    }

    pub fn advance_micros(&self, delta: i64) {
        *self.now_micros.lock() += delta;
    }
}

#[async_trait]
impl Clock for FakeClock {
    async fn now_micros(&self) -> i64 {
        *self.now_micros.lock()
    }
}

struct MemoryState {
    server_version: String,
    migrations_table_ready: bool,
    tables: BTreeSet<String>,
    records: BTreeMap<(StoreName, StepVersion), MigrationRecord>,
    executed_ddl: Vec<String>,
    fail_on_substring: Vec<String>,
}

pub struct MemoryDatabase {
    state: Mutex<MemoryState>,
}

impl MemoryDatabase {
    pub fn new(server_version: impl Into<String>) -> Self {
        Self {
            state: Mutex::new(MemoryState {
                server_version: server_version.into(),
                migrations_table_ready: false,
                tables: BTreeSet::new(),
                records: BTreeMap::new(),
                executed_ddl: Vec::new(),
                fail_on_substring: Vec::new(),
            }),
        }
    }

    pub fn fail_ddl_containing(&self, needle: impl Into<String>) {
        self.state.lock().fail_on_substring.push(needle.into());
    }

    pub fn tables(&self) -> Vec<String> {
        self.state.lock().tables.iter().cloned().collect()
    }

    pub fn records(&self, store: &StoreName) -> Vec<MigrationRecord> {
        self.state
            .lock()
            .records
            .iter()
            .filter(|((record_store, _), _)| record_store == store)
            .map(|(_, record)| record.clone())
            .collect()
    }

    pub fn recorded_ddl(&self) -> Vec<String> {
        self.state.lock().executed_ddl.clone()
    }
}

#[async_trait]
impl SqlDatabase for MemoryDatabase {
    fn dialect(&self) -> Dialect {
        Dialect::ClickHouse
    }

    async fn server_version(&self) -> anyhow::Result<String> {
        Ok(self.state.lock().server_version.clone())
    }

    async fn create_migrations_table(&self) -> anyhow::Result<()> {
        let mut state = self.state.lock();
        state.migrations_table_ready = true;
        state.tables.insert(MIGRATIONS_TABLE.to_owned());
        Ok(())
    }

    async fn list_migrations(&self, store: &StoreName) -> anyhow::Result<Vec<MigrationRecord>> {
        let state = self.state.lock();
        if !state.migrations_table_ready {
            bail!("migrations table not created");
        }
        Ok(state
            .records
            .iter()
            .filter(|((record_store, _), _)| record_store == store)
            .map(|(_, record)| record.clone())
            .collect())
    }

    async fn record_migration(&self, record: &MigrationRecord) -> anyhow::Result<()> {
        let mut state = self.state.lock();
        if !state.migrations_table_ready {
            bail!("migrations table not created");
        }
        let key = (record.store.clone(), record.version);
        let should_replace = state
            .records
            .get(&key)
            .is_none_or(|existing| record.applied_at_micros >= existing.applied_at_micros);
        if should_replace {
            state.records.insert(key, record.clone());
        }
        Ok(())
    }

    async fn run_ddl(&self, statement: &str) -> anyhow::Result<()> {
        let mut state = self.state.lock();
        if let Some(needle) = state
            .fail_on_substring
            .iter()
            .find(|needle| statement.contains(needle.as_str()))
            .cloned()
        {
            return Err(anyhow!("injected DDL failure matching {needle}"));
        }
        state.executed_ddl.push(statement.to_owned());
        if let Ok(parsed) = parse_clickhouse_ddl(statement) {
            for entry in parsed {
                match entry.statement {
                    DdlStatement::CreateTable { table, .. } => {
                        state.tables.insert(table);
                    }
                    DdlStatement::DropTable { table } => {
                        state.tables.remove(&table);
                    }
                    DdlStatement::AlterTable { .. } | DdlStatement::Other(_) => {}
                }
            }
        }
        Ok(())
    }

    async fn list_tables(&self) -> anyhow::Result<Vec<String>> {
        Ok(self.state.lock().tables.iter().cloned().collect())
    }

    async fn rename_table(&self, from: &str, to: &str) -> anyhow::Result<()> {
        let mut state = self.state.lock();
        if !state.tables.remove(from) {
            bail!("table {from} does not exist");
        }
        state.tables.insert(to.to_owned());
        Ok(())
    }
}
