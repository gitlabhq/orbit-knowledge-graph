use std::ops::{ControlFlow, Range};

use sqlparser::ast::{Expr, LimitClause, Query, SetExpr, Spanned, TableFactor, Visit, Visitor};
use sqlparser::dialect::ClickHouseDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Location;

use super::{BATCH_SIZE_MARKER, BATCH_SIZE_PARAM, FILTERS_MARKER};

pub(super) fn locate(sql: &str) -> Option<Range<usize>> {
    let probe = sql.replace(FILTERS_MARKER, &" ".repeat(FILTERS_MARKER.len()));
    let statements = Parser::parse_sql(&ClickHouseDialect {}, &probe).ok()?;
    let mut finder = PageQuery::default();
    let _ = statements.visit(&mut finder);
    let start = offset(sql, finder.one_table_start?)?;
    let end = start + sql[start..].find(BATCH_SIZE_MARKER)? + BATCH_SIZE_MARKER.len();
    Some(start..end)
}

#[derive(Default)]
struct PageQuery {
    one_table_start: Option<Location>,
}

impl Visitor for PageQuery {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let Some(LimitClause::LimitOffset {
            limit: Some(Expr::Dictionary(limit)),
            ..
        }) = &query.limit_clause
        else {
            return ControlFlow::Continue(());
        };
        if !matches!(limit.as_slice(), [field] if field.key.value == BATCH_SIZE_PARAM) {
            return ControlFlow::Continue(());
        }
        if let SetExpr::Select(select) = query.body.as_ref()
            && let [from] = select.from.as_slice()
            && from.joins.is_empty()
            && matches!(from.relation, TableFactor::Table { .. })
        {
            self.one_table_start = Some(query.span().start);
        }
        ControlFlow::Break(())
    }
}

fn offset(sql: &str, location: Location) -> Option<usize> {
    let line_start: usize = sql
        .split_inclusive('\n')
        .take(usize::try_from(location.line).ok()?.checked_sub(1)?)
        .map(str::len)
        .sum();
    Some(line_start + usize::try_from(location.column).ok()?.checked_sub(1)?)
}
