use orbit_store::protocol::sql_guard::check_step_sql;
use orbit_store::protocol::sql_rules::{AlterAction, DdlStatement, parse_clickhouse_ddl};
use orbit_store::{Dialect, SqlPolicyError, StepKind};

#[test]
fn baseline_accepts_the_real_engine_baseline_sql() {
    let sql = include_str!("../../../../stores/engine/clickhouse/000_baseline.sql");
    let checked = check_step_sql(Dialect::ClickHouse, StepKind::Baseline, sql).unwrap();

    assert_eq!(checked.statements.len(), 5);
    assert_eq!(
        checked.created_tables,
        vec![
            "engine_task",
            "engine_job",
            "engine_check",
            "engine_campaign",
            "engine_generation",
        ]
    );
}

#[test]
fn baseline_rejects_non_create_table_statements() {
    let err = check_step_sql(
        Dialect::ClickHouse,
        StepKind::Baseline,
        "ALTER TABLE engine_task ADD COLUMN x UInt8 DEFAULT 0;",
    )
    .unwrap_err();
    assert!(matches!(err, SqlPolicyError::ForbiddenStatement { .. }));
}

#[test]
fn expand_accepts_metadata_only_ddl() {
    let valid_expands = [
        "CREATE TABLE IF NOT EXISTS engine_extra (id UUID) ENGINE = MergeTree ORDER BY id;",
        "ALTER TABLE engine_task ADD COLUMN IF NOT EXISTS retries UInt16 DEFAULT 0;",
        "ALTER TABLE engine_task ADD COLUMN note Nullable(String);",
        "ALTER TABLE engine_task MODIFY TTL toDateTime(created_at) + INTERVAL 60 DAY;",
        "ALTER TABLE engine_task MODIFY COMMENT 'engine tasks';",
        "ALTER TABLE engine_task COMMENT COLUMN attempts 'number of tries';",
        "ALTER TABLE engine_task ADD INDEX IF NOT EXISTS idx_lane lane TYPE set(16) GRANULARITY 4;",
    ];
    for sql in valid_expands {
        assert!(
            check_step_sql(Dialect::ClickHouse, StepKind::Expand, sql).is_ok(),
            "expected expand SQL to pass: {sql}"
        );
    }
}

#[test]
fn expand_rejects_data_rewrites_and_drops_and_missing_defaults() {
    let forbidden_statements = [
        "INSERT INTO engine_task (attempts) VALUES (1);",
        "TRUNCATE TABLE engine_task;",
        "DROP TABLE IF EXISTS engine_task;",
        "OPTIMIZE TABLE engine_task FINAL;",
        "CREATE TABLE engine_copy ENGINE = MergeTree ORDER BY id AS SELECT * FROM engine_task;",
        "SELECT 1;",
    ];
    for sql in forbidden_statements {
        let err = check_step_sql(Dialect::ClickHouse, StepKind::Expand, sql).unwrap_err();
        assert!(
            matches!(err, SqlPolicyError::ForbiddenStatement { .. }),
            "expected ForbiddenStatement for {sql}, got {err:?}"
        );
    }

    let forbidden_alters = [
        "ALTER TABLE engine_task DROP COLUMN attempts;",
        "ALTER TABLE engine_task MODIFY COLUMN attempts UInt32;",
        "ALTER TABLE engine_task UPDATE attempts = 0 WHERE attempts > 1;",
        "ALTER TABLE engine_task DELETE WHERE attempts > 1;",
        "ALTER TABLE engine_task MATERIALIZE INDEX idx_task;",
        "ALTER TABLE engine_task RENAME COLUMN attempts TO tries;",
        "ALTER TABLE engine_task CLEAR COLUMN attempts;",
        "ALTER TABLE engine_task ADD COLUMN ok UInt8 DEFAULT 0, DROP COLUMN attempts;",
    ];
    for sql in forbidden_alters {
        let err = check_step_sql(Dialect::ClickHouse, StepKind::Expand, sql).unwrap_err();
        assert!(
            matches!(err, SqlPolicyError::ForbiddenAlterAction { .. }),
            "expected ForbiddenAlterAction for {sql}, got {err:?}"
        );
    }

    let missing_default = check_step_sql(
        Dialect::ClickHouse,
        StepKind::Expand,
        "ALTER TABLE engine_task ADD COLUMN tag_v2 String;",
    )
    .unwrap_err();
    assert!(matches!(
        missing_default,
        SqlPolicyError::MissingColumnDefault { .. }
    ));
}

#[test]
fn contract_accepts_only_drop_table_drop_column_and_drop_index() {
    for sql in [
        "DROP TABLE IF EXISTS engine_old;",
        "ALTER TABLE engine_task DROP COLUMN IF EXISTS old_col;",
        "ALTER TABLE engine_task DROP INDEX IF EXISTS idx_old;",
    ] {
        assert!(
            check_step_sql(Dialect::ClickHouse, StepKind::Contract, sql).is_ok(),
            "expected contract SQL to pass: {sql}"
        );
    }

    let err = check_step_sql(
        Dialect::ClickHouse,
        StepKind::Contract,
        "ALTER TABLE engine_task ADD COLUMN extra UInt16 DEFAULT 0;",
    )
    .unwrap_err();
    assert!(matches!(err, SqlPolicyError::ForbiddenAlterAction { .. }));

    let create_err = check_step_sql(
        Dialect::ClickHouse,
        StepKind::Contract,
        "CREATE TABLE engine_x (id UInt64) ENGINE = MergeTree ORDER BY id;",
    )
    .unwrap_err();
    assert!(matches!(
        create_err,
        SqlPolicyError::ForbiddenStatement { .. }
    ));
}

#[test]
fn rejects_empty_sql() {
    assert_eq!(
        check_step_sql(Dialect::ClickHouse, StepKind::Expand, "   ").unwrap_err(),
        SqlPolicyError::EmptySql
    );
}

#[test]
fn parses_clickhouse_ddl_into_typed_ast_statements() {
    let sql = "\
        CREATE TABLE IF NOT EXISTS engine_extra (id UUID) ENGINE = MergeTree ORDER BY id;
        ALTER TABLE engine_extra
            ADD COLUMN IF NOT EXISTS retries UInt16 DEFAULT 0,
            ADD COLUMN note Nullable(String),
            MODIFY TTL toDateTime(created_at) + INTERVAL 30 DAY,
            DROP COLUMN IF EXISTS legacy;
        DROP TABLE IF EXISTS engine_old;";

    let parsed = parse_clickhouse_ddl(sql).unwrap();
    let statements: Vec<DdlStatement> = parsed.into_iter().map(|entry| entry.statement).collect();

    assert_eq!(
        statements,
        vec![
            DdlStatement::CreateTable {
                table: "engine_extra".to_owned(),
                has_select: false,
            },
            DdlStatement::AlterTable {
                actions: vec![
                    AlterAction::AddColumn {
                        name: "retries".to_owned(),
                        has_default_or_nullable: true,
                    },
                    AlterAction::AddColumn {
                        name: "note".to_owned(),
                        has_default_or_nullable: true,
                    },
                    AlterAction::ModifyTtl,
                    AlterAction::DropColumn,
                ],
            },
            DdlStatement::DropTable {
                table: "engine_old".to_owned(),
            },
        ]
    );
}

#[test]
fn tokenizer_splits_statements_ignoring_semicolons_in_strings_and_comments() {
    let sql = "\
        CREATE TABLE IF NOT EXISTS engine_extra (note String DEFAULT 'a;b') ENGINE = MergeTree ORDER BY note;\n\
        -- a comment with ; and an unmatched ' quote\n\
        DROP TABLE IF EXISTS engine_old;";

    let parsed = parse_clickhouse_ddl(sql).unwrap();

    assert_eq!(parsed.len(), 2);
    assert_eq!(
        parsed[0].statement,
        DdlStatement::CreateTable {
            table: "engine_extra".to_owned(),
            has_select: false,
        }
    );
    assert_eq!(
        parsed[1].statement,
        DdlStatement::DropTable {
            table: "engine_old".to_owned(),
        }
    );
}
