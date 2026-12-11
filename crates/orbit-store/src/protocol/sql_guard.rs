use crate::api::{SqlPolicyError, StepKind};
use crate::protocol::sql_rules::{CheckedSql, RuleKind, RuleViolation, check_clickhouse_sql};

pub fn check_step_sql(kind: StepKind, sql: &str) -> Result<CheckedSql, SqlPolicyError> {
    let rule_kind = match kind {
        StepKind::Baseline => RuleKind::Baseline,
        StepKind::Expand => RuleKind::Expand,
        StepKind::Contract => RuleKind::Contract,
    };

    check_clickhouse_sql(rule_kind, sql).map_err(|violation| match violation {
        RuleViolation::EmptySql => SqlPolicyError::EmptySql,
        RuleViolation::ParseFailed(reason) => SqlPolicyError::ParseFailed(reason),
        RuleViolation::ForbiddenStatement(statement) => {
            SqlPolicyError::ForbiddenStatement { kind, statement }
        }
        RuleViolation::ForbiddenAlterAction(action) => {
            SqlPolicyError::ForbiddenAlterAction { kind, action }
        }
        RuleViolation::MissingColumnDefault { 0: column } => {
            SqlPolicyError::MissingColumnDefault { column }
        }
    })
}
