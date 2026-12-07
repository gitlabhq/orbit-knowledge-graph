pub mod code;
pub mod ssa;

use tree_vm::EngineBuilder;
use tree_vm::stock::{Core, Std};

pub fn mount(builder: EngineBuilder) -> EngineBuilder {
    builder
        .module::<Core>()
        .module::<ssa::Ssa>()
        .module::<Std>()
        .module::<code::Code>()
}
