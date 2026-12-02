use crate::program::Pipeline;
use crate::sentinel::config::Config;
use crate::tree::symbols::Symbols;

pub struct Image {
    pub symbols: Symbols,
    pub config: Config,
    pub(crate) pipeline: Pipeline,
    pub(crate) whole_rules: usize,
    pub program_hash: u64,
}
