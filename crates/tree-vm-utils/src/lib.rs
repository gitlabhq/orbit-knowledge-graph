#![deny(unsafe_code)]

pub mod analyze;
pub mod compile;
pub mod frontends;
pub mod ir;
pub mod modules;

pub use compile::CompiledVariants;
pub use frontends::yaml::{LoadedPlan, load_plan};
pub use modules::std::Std;
