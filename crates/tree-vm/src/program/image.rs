use crate::plan::Plan;
use crate::program::Pipeline;
use crate::sentinel::config::Config;
use crate::tree::symbols::{Declared, Symbols};

pub struct Image {
    pub(crate) symbols: Symbols,
    pub(crate) declared: Declared,
    pub config: Config,
    pub(crate) pipeline: Pipeline,
    pub(crate) plan: Plan,
    pub(crate) whole_rules: usize,
}
