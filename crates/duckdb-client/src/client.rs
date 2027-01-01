use std::path::Path;
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use duckdb::params;
use duckdb::vtab::arrow::{ArrowBatchRegistration, ArrowVTab};
use orbit_utils::strings::quote_ident;

use crate::error::{DuckDbError, Result};
use crate::helpers::sql_lit;

const MAX_OPEN_RETRIES: u32 = 10;
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const READ_ONLY_RETRIES: u32 = 5;
const READ_ONLY_BACKOFF: Duration = Duration::from_millis(50);

#[derive(Debug)]
pub struct DuckDbClient {
    conn: duckdb::Connection,
}

fn is_lock_error(e: &impl std::fmt::Display) -> bool {
    let msg = e.to_string().to_ascii_lowercase();
    msg.contains("could not set lock") || msg.contains("lock on file")
}

#[derive(Debug, Clone, Copy)]
pub enum OpenMode<'a> {
    ReadWrite(&'a Path),
    ReadOnly(&'a Path),
    InMemory,
    InMemoryAttaching(&'a Path),
    InMemoryArrow,
    Connection(&'a DuckDbClient),
}

impl<'a, P: AsRef<Path> + ?Sized> From<&'a P> for OpenMode<'a> {
    fn from(path: &'a P) -> Self {
        Self::ReadWrite(path.as_ref())
    }
}

impl DuckDbClient {
    pub fn open<'a>(mode: impl Into<OpenMode<'a>>) -> Result<Self> {
        Self::open_with_memory_limit(mode, None)
    }

    pub fn open_with_memory_limit<'a>(
        mode: impl Into<OpenMode<'a>>,
        memory_limit_mb: Option<usize>,
    ) -> Result<Self> {
        let in_memory = Path::new(":memory:");
        match mode.into() {
            OpenMode::ReadWrite(path) => Self::open_file(path, false, memory_limit_mb),
            OpenMode::ReadOnly(path) => Self::open_file(path, true, memory_limit_mb),
            OpenMode::InMemory => Self::connect(in_memory, false, None, memory_limit_mb),
            OpenMode::InMemoryAttaching(dir) => {
                Self::connect(in_memory, false, Some(dir), memory_limit_mb)
            }
            OpenMode::InMemoryArrow => {
                let client = Self::connect(in_memory, false, None, memory_limit_mb)?;
                client.conn.register_table_function::<ArrowVTab>("arrow")?;
                Ok(client)
            }
            OpenMode::Connection(database) => Ok(Self {
                conn: database.conn.try_clone()?,
            }),
        }
    }

    fn open_file(path: &Path, read_only: bool, memory_limit_mb: Option<usize>) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| DuckDbError::Schema(e.to_string()))?;
        }
        let (retries, mut backoff) = if read_only {
            (READ_ONLY_RETRIES, READ_ONLY_BACKOFF)
        } else {
            (MAX_OPEN_RETRIES, INITIAL_BACKOFF)
        };
        for attempt in 0..=retries {
            match Self::connect(path, read_only, None, memory_limit_mb) {
                Err(e) if attempt < retries && is_lock_error(&e) => {
                    std::thread::sleep(backoff);
                    if !read_only {
                        backoff = (backoff * 2).min(Duration::from_secs(5));
                    }
                }
                result => return result,
            }
        }
        unreachable!()
    }

    fn connect(
        path: &Path,
        read_only: bool,
        attachable_dir: Option<&Path>,
        memory_limit_mb: Option<usize>,
    ) -> Result<Self> {
        let access_mode = if read_only {
            duckdb::AccessMode::ReadOnly
        } else {
            duckdb::AccessMode::ReadWrite
        };
        let mut config = duckdb::Config::default()
            .access_mode(access_mode)
            .and_then(|config| config.enable_autoload_extension(false))
            .and_then(|config| config.with("autoinstall_known_extensions", "false"))
            .and_then(|config| config.with("allow_community_extensions", "false"))
            .and_then(|config| config.with("allow_persistent_secrets", "false"))
            .map_err(|e| DuckDbError::Schema(e.to_string()))?;
        if let Some(mb) = memory_limit_mb {
            config = config
                .with("memory_limit", format!("{mb}MB"))
                .map_err(|e| DuckDbError::Schema(e.to_string()))?;
        }
        let conn = duckdb::Connection::open_with_flags(path, config)?;
        let allowed = attachable_dir
            .map(|dir| {
                format!(
                    "SET allowed_directories = [{}];",
                    sql_lit(&format!("{}/", dir.display()))
                )
            })
            .unwrap_or_default();
        let time_zone = utc_time_zone_statement(&conn)?;
        conn.execute_batch(&format!(
            "{allowed} {time_zone} SET enable_external_access = false; SET lock_configuration = true;"
        ))
        .map_err(|e| DuckDbError::Schema(e.to_string()))?;
        Ok(Self { conn })
    }

    pub fn create_temp_table(&self, table: &str, batch: RecordBatch) -> Result<()> {
        let batch = ArrowBatchRegistration::new(batch);
        self.conn.execute(
            &format!(
                "CREATE TEMP TABLE {} AS SELECT * FROM arrow(?)",
                quote_ident(table)
            ),
            [&batch],
        )?;
        Ok(())
    }

    pub fn initialize_schema(&self, ddl: &str) -> Result<()> {
        self.conn
            .execute_batch(ddl)
            .map_err(|e| DuckDbError::Schema(e.to_string()))?;
        Ok(())
    }

    pub fn insert_arrow(
        &self,
        table: &str,
        batch: RecordBatch,
        allowed_tables: &[&str],
    ) -> Result<()> {
        if !allowed_tables.contains(&table) {
            return Err(DuckDbError::Schema(format!("unknown table: {table}")));
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut appender = self.conn.appender(table)?;
        appender.append_record_batch(batch)?;
        appender.flush()?;
        Ok(())
    }

    pub fn query_arrow(&self, sql: &str) -> Result<Vec<RecordBatch>> {
        self.query_arrow_params(sql, &[])
    }

    pub fn query_arrow_params(
        &self,
        sql: &str,
        params: &[Box<dyn duckdb::ToSql>],
    ) -> Result<Vec<RecordBatch>> {
        let mut stmt = self.conn.prepare(sql)?;
        stmt.execute(duckdb::params_from_iter(params.iter()))?;
        let mut batches = Vec::new();
        while let Some(chunk) = stmt.step()? {
            batches.push(RecordBatch::from(&chunk));
        }
        Ok(batches)
    }

    pub fn delete_all_data(&self, tables: &[&str]) -> Result<()> {
        for table in tables {
            self.conn
                .execute(&format!("DELETE FROM {table}"), params![])?;
        }
        Ok(())
    }

    pub fn insert_batch(
        &self,
        table: &str,
        batch: &arrow::record_batch::RecordBatch,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut appender = self.conn.appender(table)?;
        appender.append_record_batch(batch.clone())?;
        appender.flush()?;
        Ok(())
    }

    pub fn execute(&self, sql: &str, params: &[serde_json::Value]) -> Result<usize> {
        let boxed = json_params_to_sql(params);
        Ok(self
            .conn
            .execute(sql, duckdb::params_from_iter(boxed.iter()))?)
    }

    pub fn query_arrow_json(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<Vec<RecordBatch>> {
        let boxed = json_params_to_sql(params);
        self.query_arrow_params(sql, &boxed)
    }
}

fn utc_time_zone_statement(conn: &duckdb::Connection) -> Result<&'static str> {
    let has_setting: bool = conn
        .query_row(
            "SELECT count(*) > 0 FROM duckdb_settings() WHERE name = 'TimeZone'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| DuckDbError::Schema(e.to_string()))?;
    if !has_setting {
        return Ok("");
    }
    Ok("SET GLOBAL TimeZone = 'UTC';")
}

fn json_params_to_sql(params: &[serde_json::Value]) -> Vec<Box<dyn duckdb::ToSql>> {
    params
        .iter()
        .map(|v| -> Box<dyn duckdb::ToSql> {
            match v {
                serde_json::Value::String(s) => Box::new(s.clone()),
                serde_json::Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        Box::new(i)
                    } else if let Some(f) = n.as_f64() {
                        Box::new(f)
                    } else {
                        Box::new(n.to_string())
                    }
                }
                serde_json::Value::Bool(b) => Box::new(*b),
                serde_json::Value::Null => Box::new(Option::<String>::None),
                other => Box::new(other.to_string()),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    const TEST_DDL: &str = "\
CREATE TABLE IF NOT EXISTS gl_directory (
    id BIGINT NOT NULL,
    project_id BIGINT NOT NULL,
    branch VARCHAR NOT NULL,
    commit_sha VARCHAR NOT NULL,
    path VARCHAR NOT NULL,
    name VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS gl_file (
    id BIGINT NOT NULL,
    project_id BIGINT NOT NULL,
    branch VARCHAR NOT NULL,
    commit_sha VARCHAR NOT NULL,
    path VARCHAR NOT NULL,
    name VARCHAR NOT NULL,
    extension VARCHAR,
    language VARCHAR
);

CREATE TABLE IF NOT EXISTS gl_edge (
    source_id BIGINT NOT NULL,
    source_kind VARCHAR NOT NULL,
    relationship_kind VARCHAR NOT NULL,
    target_id BIGINT NOT NULL,
    target_kind VARCHAR NOT NULL
);";

    const TEST_TABLES: &[&str] = &["gl_directory", "gl_file", "gl_edge"];

    fn file_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("project_id", DataType::Int64, false),
            Field::new("branch", DataType::Utf8, false),
            Field::new("commit_sha", DataType::Utf8, false),
            Field::new("path", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("extension", DataType::Utf8, true),
            Field::new("language", DataType::Utf8, true),
        ]))
    }

    fn make_file_batch(ids: &[i64], names: &[&str]) -> RecordBatch {
        let n = ids.len();
        RecordBatch::try_new(
            file_schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(vec![42; n])),
                Arc::new(StringArray::from(vec!["main"; n])),
                Arc::new(StringArray::from(vec!["abc123"; n])),
                Arc::new(StringArray::from(names.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
                Arc::new(StringArray::from(vec![Some("rs"); n])),
                Arc::new(StringArray::from(vec![Some("Rust"); n])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn schema_creation_and_sql_roundtrip() {
        let client = DuckDbClient::open(OpenMode::InMemory).unwrap();
        client.initialize_schema(TEST_DDL).unwrap();

        client
            .conn
            .execute(
                "INSERT INTO gl_file (id, project_id, branch, commit_sha, path, name, extension, language) \
                 VALUES (1, 42, 'main', 'abc123', 'src/lib.rs', 'lib.rs', 'rs', 'Rust')",
                [],
            )
            .unwrap();

        let batches = client
            .query_arrow("SELECT id, project_id, name, language FROM gl_file")
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);

        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 1);

        let names = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "lib.rs");
    }

    #[test]
    fn appender_insert_and_query() {
        let client = DuckDbClient::open(OpenMode::InMemory).unwrap();
        client.initialize_schema(TEST_DDL).unwrap();

        let batch = make_file_batch(&[10, 11], &["a.rs", "b.rs"]);
        client.insert_arrow("gl_file", batch, TEST_TABLES).unwrap();

        let result = client
            .query_arrow("SELECT id, name FROM gl_file ORDER BY id")
            .unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].num_rows(), 2);

        let ids = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 10);
        assert_eq!(ids.value(1), 11);
    }

    #[test]
    fn large_batch_appender() {
        let client = DuckDbClient::open(OpenMode::InMemory).unwrap();
        client.initialize_schema(TEST_DDL).unwrap();

        let n = 5000;
        let ids: Vec<i64> = (0..n).collect();
        let names: Vec<String> = (0..n).map(|i| format!("file_{i}.rs")).collect();
        let name_refs: Vec<&str> = names.iter().map(|s| s.as_str()).collect();

        let batch = make_file_batch(&ids, &name_refs);
        client.insert_arrow("gl_file", batch, TEST_TABLES).unwrap();

        let result = client
            .query_arrow("SELECT count(*) as cnt FROM gl_file")
            .unwrap();
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), n);
    }

    #[test]
    fn delete_all_data_truncates() {
        let client = DuckDbClient::open(OpenMode::InMemory).unwrap();
        client.initialize_schema(TEST_DDL).unwrap();

        client
            .conn
            .execute(
                "INSERT INTO gl_file (id, project_id, branch, commit_sha, path, name) VALUES (1, 42, 'main', 'abc', 'a.rs', 'a.rs')",
                [],
            )
            .unwrap();
        client
            .conn
            .execute(
                "INSERT INTO gl_file (id, project_id, branch, commit_sha, path, name) VALUES (2, 99, 'main', 'abc', 'b.rs', 'b.rs')",
                [],
            )
            .unwrap();

        client.delete_all_data(TEST_TABLES).unwrap();

        let batches = client
            .query_arrow("SELECT count(*) as cnt FROM gl_file")
            .unwrap();
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 0);
    }

    #[test]
    fn file_backed_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.duckdb");

        let client = DuckDbClient::open(&db_path).unwrap();
        client.initialize_schema(TEST_DDL).unwrap();
        client
            .conn
            .execute(
                "INSERT INTO gl_directory (id, project_id, branch, commit_sha, path, name) VALUES (1, 1, 'main', 'abc', 'src', 'src')",
                [],
            )
            .unwrap();
        drop(client);

        let client2 = DuckDbClient::open(&db_path).unwrap();
        let batches = client2
            .query_arrow("SELECT name FROM gl_directory")
            .unwrap();
        assert_eq!(batches[0].num_rows(), 1);

        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "src");
    }

    #[test]
    fn insert_arrow_rejects_unknown_table() {
        let client = DuckDbClient::open(OpenMode::InMemory).unwrap();
        client.initialize_schema(TEST_DDL).unwrap();

        let batch = make_file_batch(&[1], &["a.rs"]);
        let err = client
            .insert_arrow("evil_table", batch, TEST_TABLES)
            .unwrap_err();
        assert!(err.to_string().contains("unknown table"));
    }

    #[test]
    fn insert_empty_batch_is_noop() {
        let client = DuckDbClient::open(OpenMode::InMemory).unwrap();
        client.initialize_schema(TEST_DDL).unwrap();

        let batch = make_file_batch(&[], &[]);
        client.insert_arrow("gl_file", batch, TEST_TABLES).unwrap();

        let result = client
            .query_arrow("SELECT count(*) as cnt FROM gl_file")
            .unwrap();
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 0);
    }

    #[test]
    fn create_temp_table_quotes_the_table_name() {
        let client = DuckDbClient::open(OpenMode::InMemoryArrow).unwrap();
        let batch = make_file_batch(&[1, 2], &["a.rs", "b.rs"]);
        client
            .create_temp_table("source data; DROP TABLE x", batch)
            .unwrap();

        let result = client
            .query_arrow(r#"SELECT count(*) AS cnt FROM "source data; DROP TABLE x""#)
            .unwrap();
        assert_eq!(crate::helpers::scalar_i64(&result), 2);
    }

    #[test]
    fn sessions_render_timestamps_in_utc() {
        let render = "SELECT CAST(TIMESTAMPTZ '2026-10-04 00:00:00+00' AS VARCHAR) AS t, current_setting('TimeZone') AS zone";
        let shifted = duckdb::Connection::open_in_memory().unwrap();
        shifted
            .execute_batch("SET TimeZone = 'America/Los_Angeles'")
            .unwrap();
        let local: String = shifted.query_row(render, [], |row| row.get(0)).unwrap();
        assert_eq!(local, "2026-10-03 17:00:00-07");

        let client = DuckDbClient::open(OpenMode::InMemory).unwrap();
        let batches = client.query_arrow(render).unwrap();
        assert_eq!(
            crate::string_column(&batches, "t"),
            ["2026-10-04 00:00:00+00"]
        );
        assert_eq!(crate::string_column(&batches, "zone"), ["UTC"]);
    }

    const NON_UTC_CHILD_ENV: &str = "DUCKDB_CLIENT_NON_UTC_CHILD";

    #[test]
    fn connection_clones_render_timestamps_in_utc_on_a_non_utc_host() {
        if std::env::var_os(NON_UTC_CHILD_ENV).is_some() {
            let host = duckdb::Connection::open_in_memory().unwrap();
            let host_zone: String = host
                .query_row("SELECT current_setting('TimeZone')", [], |row| row.get(0))
                .unwrap();
            assert_eq!(host_zone, "America/Los_Angeles");

            let database = DuckDbClient::open(OpenMode::InMemory).unwrap();
            let root = database
                .query_arrow("SELECT current_setting('TimeZone') AS zone")
                .unwrap();
            assert_eq!(crate::string_column(&root, "zone"), ["UTC"]);

            let clone = DuckDbClient::open(OpenMode::Connection(&database)).unwrap();
            let batches = clone
                .query_arrow(
                    "SELECT CAST(CAST(TIMESTAMPTZ '2026-10-04 03:00:00+00' AS DATE) AS VARCHAR) AS day, \
                     current_setting('TimeZone') AS zone",
                )
                .unwrap();
            assert_eq!(crate::string_column(&batches, "zone"), ["UTC"]);
            assert_eq!(crate::string_column(&batches, "day"), ["2026-10-04"]);
            return;
        }

        let filter = format!(
            "{}::connection_clones_render_timestamps_in_utc_on_a_non_utc_host",
            module_path!()
                .split_once("::")
                .map_or(module_path!(), |(_, rest)| rest)
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &filter, "--nocapture"])
            .env(NON_UTC_CHILD_ENV, "1")
            .env("TZ", "America/Los_Angeles")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "child test {filter:?} failed or matched nothing: stdout={stdout:?} stderr={stderr:?}"
        );
    }
}
