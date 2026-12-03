use crate::plan::Plan;
use crate::sentinel::config::Config;
use crate::tree::symbols::Symbols;

pub struct Image {
    pub(crate) symbols: Symbols,
    pub config: Config,
    pub(crate) plan: Plan,
}
