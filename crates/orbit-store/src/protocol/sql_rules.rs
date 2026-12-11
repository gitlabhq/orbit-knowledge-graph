use sqlparser::dialect::ClickHouseDialect;
use sqlparser::tokenizer::{Token, Tokenizer};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuleKind {
    Baseline,
    Expand,
    Contract,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RuleViolation {
    EmptySql,
    ParseFailed(String),
    ForbiddenStatement(String),
    ForbiddenAlterAction(String),
    MissingColumnDefault(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckedSql {
    pub statements: Vec<String>,
    pub created_tables: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DdlStatement {
    CreateTable { table: String, has_select: bool },
    DropTable,
    AlterTable { actions: Vec<AlterAction> },
    Other(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AlterAction {
    AddColumn {
        name: String,
        has_default_or_nullable: bool,
    },
    AddIndex,
    ModifyTtl,
    ModifyComment,
    CommentColumn,
    DropColumn,
    DropIndex,
    Other(String),
}

pub fn parse_clickhouse_ddl(sql: &str) -> Result<Vec<(String, DdlStatement)>, RuleViolation> {
    let raw_statements = split_sql_statements(sql);
    if raw_statements.is_empty() {
        return Err(RuleViolation::EmptySql);
    }

    let mut parsed = Vec::with_capacity(raw_statements.len());

    for raw in raw_statements {
        let tokens = tokenize_statement(raw)?;
        if tokens.is_empty() {
            continue;
        }
        let statement = parse_statement(raw, &tokens)?;
        parsed.push((raw.to_owned(), statement));
    }

    if parsed.is_empty() {
        return Err(RuleViolation::EmptySql);
    }

    Ok(parsed)
}

pub fn check_clickhouse_sql(kind: RuleKind, sql: &str) -> Result<CheckedSql, RuleViolation> {
    let parsed = parse_clickhouse_ddl(sql)?;
    let mut statements = Vec::with_capacity(parsed.len());
    let mut created_tables = Vec::new();

    for (raw, statement) in parsed {
        if let Some(table) = check_statement_policy(kind, &raw, &statement)? {
            created_tables.push(table);
        }
        statements.push(raw);
    }

    Ok(CheckedSql {
        statements,
        created_tables,
    })
}

fn check_statement_policy(
    kind: RuleKind,
    raw: &str,
    statement: &DdlStatement,
) -> Result<Option<String>, RuleViolation> {
    match (kind, statement) {
        (
            RuleKind::Baseline | RuleKind::Expand,
            DdlStatement::CreateTable {
                table,
                has_select: false,
            },
        ) => Ok(Some(table.clone())),
        (RuleKind::Contract, DdlStatement::DropTable) => Ok(None),
        (RuleKind::Expand, DdlStatement::AlterTable { actions }) => {
            for action in actions {
                check_expand_action(action)?;
            }
            Ok(None)
        }
        (RuleKind::Contract, DdlStatement::AlterTable { actions }) => {
            for action in actions {
                check_contract_action(action)?;
            }
            Ok(None)
        }
        (_, DdlStatement::Other(other)) => Err(RuleViolation::ForbiddenStatement(other.clone())),
        _ => Err(RuleViolation::ForbiddenStatement(raw.to_owned())),
    }
}

fn check_expand_action(action: &AlterAction) -> Result<(), RuleViolation> {
    match action {
        AlterAction::AddColumn {
            has_default_or_nullable: true,
            ..
        }
        | AlterAction::AddIndex
        | AlterAction::ModifyTtl
        | AlterAction::ModifyComment
        | AlterAction::CommentColumn => Ok(()),
        AlterAction::AddColumn {
            name,
            has_default_or_nullable: false,
        } => Err(RuleViolation::MissingColumnDefault(name.clone())),
        AlterAction::DropColumn => Err(RuleViolation::ForbiddenAlterAction(
            "DROP COLUMN".to_owned(),
        )),
        AlterAction::DropIndex => Err(RuleViolation::ForbiddenAlterAction("DROP INDEX".to_owned())),
        AlterAction::Other(raw) => Err(RuleViolation::ForbiddenAlterAction(raw.clone())),
    }
}

fn check_contract_action(action: &AlterAction) -> Result<(), RuleViolation> {
    match action {
        AlterAction::DropColumn | AlterAction::DropIndex => Ok(()),
        AlterAction::AddColumn { name, .. } => Err(RuleViolation::ForbiddenAlterAction(format!(
            "ADD COLUMN {name}"
        ))),
        AlterAction::AddIndex => Err(RuleViolation::ForbiddenAlterAction("ADD INDEX".to_owned())),
        AlterAction::ModifyTtl => Err(RuleViolation::ForbiddenAlterAction("MODIFY TTL".to_owned())),
        AlterAction::ModifyComment => Err(RuleViolation::ForbiddenAlterAction(
            "MODIFY COMMENT".to_owned(),
        )),
        AlterAction::CommentColumn => Err(RuleViolation::ForbiddenAlterAction(
            "COMMENT COLUMN".to_owned(),
        )),
        AlterAction::Other(raw) => Err(RuleViolation::ForbiddenAlterAction(raw.clone())),
    }
}

fn parse_statement(raw: &str, tokens: &[Token]) -> Result<DdlStatement, RuleViolation> {
    if is_keyword(tokens.first(), "CREATE") && is_keyword(tokens.get(1), "TABLE") {
        return parse_create_table(tokens);
    }

    if is_keyword(tokens.first(), "DROP") && is_keyword(tokens.get(1), "TABLE") {
        return Ok(DdlStatement::DropTable);
    }

    if is_keyword(tokens.first(), "ALTER") && is_keyword(tokens.get(1), "TABLE") {
        return parse_alter_table(tokens);
    }

    Ok(DdlStatement::Other(raw.to_owned()))
}

fn parse_create_table(tokens: &[Token]) -> Result<DdlStatement, RuleViolation> {
    let table = extract_table_name(tokens, 2, true)
        .ok_or_else(|| RuleViolation::ParseFailed("CREATE TABLE missing table name".to_owned()))?;
    let has_select = has_top_level_select(tokens);

    Ok(DdlStatement::CreateTable { table, has_select })
}

fn parse_alter_table(tokens: &[Token]) -> Result<DdlStatement, RuleViolation> {
    let actions_start = skip_table_name(tokens, 2)
        .ok_or_else(|| RuleViolation::ParseFailed("ALTER TABLE missing table name".to_owned()))?;
    let raw_actions = split_top_level_commas(&tokens[actions_start..]);
    if raw_actions.is_empty() {
        return Err(RuleViolation::ParseFailed(
            "ALTER TABLE missing action".to_owned(),
        ));
    }

    let actions = raw_actions
        .into_iter()
        .map(parse_alter_action)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(DdlStatement::AlterTable { actions })
}

fn parse_alter_action(action: &[Token]) -> Result<AlterAction, RuleViolation> {
    if is_keyword(action.first(), "ADD") && is_keyword(action.get(1), "COLUMN") {
        return parse_add_column(action);
    }
    if is_keyword(action.first(), "ADD") && is_keyword(action.get(1), "INDEX") {
        return Ok(AlterAction::AddIndex);
    }

    if is_keyword(action.first(), "MODIFY") && is_keyword(action.get(1), "TTL") {
        return Ok(AlterAction::ModifyTtl);
    }
    if is_keyword(action.first(), "MODIFY") && is_keyword(action.get(1), "COMMENT") {
        return Ok(AlterAction::ModifyComment);
    }
    if is_keyword(action.first(), "COMMENT") && is_keyword(action.get(1), "COLUMN") {
        return Ok(AlterAction::CommentColumn);
    }

    if is_keyword(action.first(), "DROP") && is_keyword(action.get(1), "COLUMN") {
        return Ok(AlterAction::DropColumn);
    }
    if is_keyword(action.first(), "DROP") && is_keyword(action.get(1), "INDEX") {
        return Ok(AlterAction::DropIndex);
    }

    Ok(AlterAction::Other(format_tokens(action)))
}

fn parse_add_column(action: &[Token]) -> Result<AlterAction, RuleViolation> {
    let mut cursor = 2;
    if is_keyword(action.get(cursor), "IF")
        && is_keyword(action.get(cursor + 1), "NOT")
        && is_keyword(action.get(cursor + 2), "EXISTS")
    {
        cursor += 3;
    }

    let name = word_value(action.get(cursor))
        .ok_or_else(|| RuleViolation::ParseFailed("ADD COLUMN missing column name".to_owned()))?
        .to_owned();
    let type_and_options = action.get(cursor + 1..).unwrap_or(&[]);

    let is_nullable = word_value(type_and_options.first())
        .is_some_and(|word| word.eq_ignore_ascii_case("nullable"));
    let has_default_or_nullable = is_nullable || has_top_level_default_keyword(type_and_options);

    Ok(AlterAction::AddColumn {
        name,
        has_default_or_nullable,
    })
}

fn tokenize_statement(raw: &str) -> Result<Vec<Token>, RuleViolation> {
    let tokens = Tokenizer::new(&ClickHouseDialect {}, raw)
        .tokenize()
        .map_err(|error| RuleViolation::ParseFailed(error.to_string()))?;

    Ok(tokens
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .collect())
}

fn has_top_level_select(tokens: &[Token]) -> bool {
    let mut depth: usize = 0;

    for token in tokens {
        step_paren_depth(token, &mut depth);
        if depth == 0 && is_keyword(Some(token), "SELECT") {
            return true;
        }
    }

    false
}

fn has_top_level_default_keyword(tokens: &[Token]) -> bool {
    let mut depth: usize = 0;

    for token in tokens {
        step_paren_depth(token, &mut depth);
        if depth == 0
            && (is_keyword(Some(token), "DEFAULT")
                || is_keyword(Some(token), "MATERIALIZED")
                || is_keyword(Some(token), "ALIAS"))
        {
            return true;
        }
    }

    false
}

fn split_top_level_commas(tokens: &[Token]) -> Vec<&[Token]> {
    let mut parts = Vec::new();
    let mut depth: usize = 0;
    let mut start = 0;

    for (index, token) in tokens.iter().enumerate() {
        step_paren_depth(token, &mut depth);
        if depth == 0 && matches!(token, Token::Comma) {
            if start < index {
                parts.push(&tokens[start..index]);
            }
            start = index + 1;
        }
    }

    if start < tokens.len() {
        parts.push(&tokens[start..]);
    }
    parts
}

fn step_paren_depth(token: &Token, depth: &mut usize) {
    match token {
        Token::LParen => *depth += 1,
        Token::RParen => *depth = depth.saturating_sub(1),
        _ => {}
    }
}

fn extract_table_name(tokens: &[Token], start: usize, allow_if_not_exists: bool) -> Option<String> {
    let mut cursor = start;
    if allow_if_not_exists
        && is_keyword(tokens.get(cursor), "IF")
        && is_keyword(tokens.get(cursor + 1), "NOT")
        && is_keyword(tokens.get(cursor + 2), "EXISTS")
    {
        cursor += 3;
    }

    let mut name = word_value(tokens.get(cursor))?.to_owned();
    cursor += 1;
    if matches!(tokens.get(cursor), Some(Token::Period)) {
        name = word_value(tokens.get(cursor + 1))?.to_owned();
    }

    Some(name)
}

fn skip_table_name(tokens: &[Token], start: usize) -> Option<usize> {
    let mut cursor = start;
    word_value(tokens.get(cursor))?;
    cursor += 1;
    if matches!(tokens.get(cursor), Some(Token::Period)) {
        word_value(tokens.get(cursor + 1))?;
        cursor += 2;
    }

    Some(cursor)
}

fn is_keyword(token: Option<&Token>, expected: &str) -> bool {
    word_value(token).is_some_and(|word| word.eq_ignore_ascii_case(expected))
}

fn word_value(token: Option<&Token>) -> Option<&str> {
    match token {
        Some(Token::Word(word)) => Some(word.value.as_str()),
        _ => None,
    }
}

fn format_tokens(tokens: &[Token]) -> String {
    tokens
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" ")
}

fn split_sql_statements(sql: &str) -> Vec<&str> {
    let mut statements = Vec::new();
    let mut start = 0;
    let mut in_single = false;
    let bytes = sql.as_bytes();
    let mut index = 0;

    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'\'' {
            if in_single && bytes.get(index + 1) == Some(&b'\'') {
                index += 2;
                continue;
            }
            in_single = !in_single;
        } else if byte == b';' && !in_single {
            push_non_empty_statement(&mut statements, &sql[start..index]);
            start = index + 1;
        }
        index += 1;
    }

    push_non_empty_statement(&mut statements, &sql[start..]);
    statements
}

fn push_non_empty_statement<'a>(statements: &mut Vec<&'a str>, chunk: &'a str) {
    let trimmed = chunk.trim();
    if !trimmed.is_empty() {
        statements.push(trimmed);
    }
}
