use std::ops::{ControlFlow, Range};

use sqlparser::ast::{
    Expr, LimitClause, Query, SetExpr, Spanned, TableFactor, Value, Visit, Visitor,
};
use sqlparser::dialect::ClickHouseDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Location;

use super::{BATCH_SIZE_MARKER, FILTERS_MARKER};

const PAGE_LIMIT_PROBE: &str = "98765432109876";
const _: () = assert!(PAGE_LIMIT_PROBE.len() == BATCH_SIZE_MARKER.len());

pub(super) fn locate(sql: &str) -> Option<Range<usize>> {
    let probe = sql
        .replace(FILTERS_MARKER, &" ".repeat(FILTERS_MARKER.len()))
        .replace(BATCH_SIZE_MARKER, PAGE_LIMIT_PROBE);
    let statements = Parser::parse_sql(&ClickHouseDialect {}, &probe).ok()?;
    let mut finder = PageQuery::default();
    let _ = statements.visit(&mut finder);
    let span = finder.one_table_span?;
    Some(offset(sql, span.start)?..offset(sql, span.end)?)
}

#[derive(Default)]
struct PageQuery {
    one_table_span: Option<sqlparser::tokenizer::Span>,
}

impl Visitor for PageQuery {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let Some(LimitClause::LimitOffset {
            limit: Some(Expr::Value(limit)),
            ..
        }) = &query.limit_clause
        else {
            return ControlFlow::Continue(());
        };
        if !matches!(&limit.value, Value::Number(n, _) if n == PAGE_LIMIT_PROBE) {
            return ControlFlow::Continue(());
        }
        if let SetExpr::Select(select) = query.body.as_ref()
            && let [from] = select.from.as_slice()
            && from.joins.is_empty()
            && matches!(from.relation, TableFactor::Table { .. })
        {
            self.one_table_span = Some(query.span());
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
