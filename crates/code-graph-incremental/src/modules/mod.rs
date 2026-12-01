pub mod code;
pub mod ssa;

use rule_engine::EngineBuilder;
use rule_engine::modules::{core::Core, text::Text};

/// Mounts every module the code pipeline calls.
pub fn mount(builder: EngineBuilder) -> EngineBuilder {
    builder
        .module::<Core>()
        .module::<ssa::Ssa>()
        .module::<Text>()
        .module::<code::Code>()
        .module::<crate::backend::tables::Rows>()
}
