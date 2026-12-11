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

pub fn check_clickhouse_sql(kind: RuleKind, sql: &str) -> Result<CheckedSql, RuleViolation> {
    let raw_statements = split_sql_statements(sql);
    if raw_statements.is_empty() {
        return Err(RuleViolation::EmptySql);
    }

    let mut statements = Vec::with_capacity(raw_statements.len());
    let mut created_tables = Vec::new();
    for raw in raw_statements {
        let tokens = tokenize_statement(raw)?;
        if tokens.is_empty() {
            continue;
        }
        check_statement_tokens(kind, raw, &tokens, &mut created_tables)?;
        statements.push(raw.to_owned());
    }

    if statements.is_empty() {
        return Err(RuleViolation::EmptySql);
    }

    Ok(CheckedSql {
        statements,
        created_tables,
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

fn check_statement_tokens(
    kind: RuleKind,
    raw: &str,
    tokens: &[Token],
    created_tables: &mut Vec<String>,
) -> Result<(), RuleViolation> {
    if is_keyword(tokens.first(), "CREATE") && is_keyword(tokens.get(1), "TABLE") {
        return check_create_table(kind, raw, tokens, created_tables);
    }
    if is_keyword(tokens.first(), "DROP") && is_keyword(tokens.get(1), "TABLE") {
        return check_drop_table(kind, raw);
    }
    if is_keyword(tokens.first(), "ALTER") && is_keyword(tokens.get(1), "TABLE") {
        return check_alter_table(kind, raw, tokens);
    }
    Err(RuleViolation::ForbiddenStatement(raw.to_owned()))
}

fn check_create_table(
    kind: RuleKind,
    raw: &str,
    tokens: &[Token],
    created_tables: &mut Vec<String>,
) -> Result<(), RuleViolation> {
    if kind == RuleKind::Contract {
        return Err(RuleViolation::ForbiddenStatement(raw.to_owned()));
    }
    if has_top_level_select(tokens) {
        return Err(RuleViolation::ForbiddenStatement(raw.to_owned()));
    }
    let table = extract_target_name(tokens, 2, true)
        .ok_or_else(|| RuleViolation::ParseFailed("CREATE TABLE missing table name".to_owned()))?;
    created_tables.push(table);
    Ok(())
}

fn check_drop_table(kind: RuleKind, raw: &str) -> Result<(), RuleViolation> {
    if kind != RuleKind::Contract {
        return Err(RuleViolation::ForbiddenStatement(raw.to_owned()));
    }
    Ok(())
}

fn check_alter_table(kind: RuleKind, raw: &str, tokens: &[Token]) -> Result<(), RuleViolation> {
    if kind == RuleKind::Baseline {
        return Err(RuleViolation::ForbiddenStatement(raw.to_owned()));
    }

    let actions_start = skip_target_name(tokens, 2, false)
        .ok_or_else(|| RuleViolation::ParseFailed("ALTER TABLE missing table name".to_owned()))?;
    let actions = split_top_level_commas(&tokens[actions_start..]);
    if actions.is_empty() {
        return Err(RuleViolation::ParseFailed(
            "ALTER TABLE missing action".to_owned(),
        ));
    }

    for action in actions {
        match kind {
            RuleKind::Expand => check_expand_action(action)?,
            RuleKind::Contract => check_contract_action(action)?,
            RuleKind::Baseline => return Err(RuleViolation::ForbiddenStatement(raw.to_owned())),
        }
    }

    Ok(())
}

fn check_expand_action(action: &[Token]) -> Result<(), RuleViolation> {
    if is_keyword(action.first(), "ADD") && is_keyword(action.get(1), "COLUMN") {
        return check_add_column(action);
    }
    if is_keyword(action.first(), "ADD") && is_keyword(action.get(1), "INDEX") {
        return Ok(());
    }

    if is_keyword(action.first(), "MODIFY") && is_keyword(action.get(1), "TTL") {
        return Ok(());
    }
    if is_keyword(action.first(), "MODIFY") && is_keyword(action.get(1), "COMMENT") {
        return Ok(());
    }
    if is_keyword(action.first(), "COMMENT") && is_keyword(action.get(1), "COLUMN") {
        return Ok(());
    }

    Err(RuleViolation::ForbiddenAlterAction(render_tokens(action)))
}

fn check_add_column(action: &[Token]) -> Result<(), RuleViolation> {
    let mut cursor = 2;
    if is_keyword(action.get(cursor), "IF")
        && is_keyword(action.get(cursor + 1), "NOT")
        && is_keyword(action.get(cursor + 2), "EXISTS")
    {
        cursor += 3;
    }

    let column_name = word_value(action.get(cursor))
        .ok_or_else(|| RuleViolation::ParseFailed("ADD COLUMN missing column name".to_owned()))?
        .to_owned();
    let type_and_options = action.get(cursor + 1..).unwrap_or(&[]);

    let is_nullable = word_value(type_and_options.first())
        .is_some_and(|word| word.eq_ignore_ascii_case("nullable"));
    if is_nullable || has_top_level_default_keyword(type_and_options) {
        return Ok(());
    }

    Err(RuleViolation::MissingColumnDefault(column_name))
}

fn check_contract_action(action: &[Token]) -> Result<(), RuleViolation> {
    if is_keyword(action.first(), "DROP")
        && (is_keyword(action.get(1), "COLUMN") || is_keyword(action.get(1), "INDEX"))
    {
        return Ok(());
    }
    Err(RuleViolation::ForbiddenAlterAction(render_tokens(action)))
}

fn has_top_level_select(tokens: &[Token]) -> bool {
    let mut depth: usize = 0;
    for token in tokens {
        update_paren_depth(token, &mut depth);
        if depth == 0 && is_keyword(Some(token), "SELECT") {
            return true;
        }
    }
    false
}

fn has_top_level_default_keyword(tokens: &[Token]) -> bool {
    let mut depth: usize = 0;

    for token in tokens {
        update_paren_depth(token, &mut depth);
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
        update_paren_depth(token, &mut depth);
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

fn update_paren_depth(token: &Token, depth: &mut usize) {
    match token {
        Token::LParen => *depth += 1,
        Token::RParen => *depth = depth.saturating_sub(1),
        _ => {}
    }
}

fn extract_target_name(
    tokens: &[Token],
    start: usize,
    allow_if_not_exists: bool,
) -> Option<String> {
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

fn skip_target_name(tokens: &[Token], start: usize, allow_if_exists: bool) -> Option<usize> {
    let mut cursor = start;
    if allow_if_exists
        && is_keyword(tokens.get(cursor), "IF")
        && is_keyword(tokens.get(cursor + 1), "EXISTS")
    {
        cursor += 2;
    }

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

fn render_tokens(tokens: &[Token]) -> String {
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
            push_trimmed(&mut statements, &sql[start..index]);
            start = index + 1;
        }
        index += 1;
    }

    push_trimmed(&mut statements, &sql[start..]);
    statements
}

fn push_trimmed<'a>(statements: &mut Vec<&'a str>, chunk: &'a str) {
    let trimmed = chunk.trim();
    if !trimmed.is_empty() {
        statements.push(trimmed);
    }
}
