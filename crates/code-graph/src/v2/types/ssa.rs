use crate::v2::types::ExpressionStep;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ParseValue {
    LocalDef(u32),
    ImportRef(u32),
    Type(smol_str::SmolStr),
    CallResult(Box<CallResult>),
    Opaque,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CallResult {
    pub chain: Vec<ExpressionStep>,
    pub base: Vec<ParseValue>,
}
