pub mod code;
pub mod ssa;

use tree_vm::EngineBuilder;
use tree_vm::stock::{Core, Text};

pub fn mount(builder: EngineBuilder) -> EngineBuilder {
    builder
        .module::<Core>()
        .module::<ssa::Ssa>()
        .module::<Text>()
        .module::<code::Code>()
        .module::<crate::backend::tables::Rows>()
}
