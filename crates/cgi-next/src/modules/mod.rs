pub mod code;
pub mod ssa;

use tree_vm_next::modules::{Module, bind};
use tree_vm_next::program::Program;
use tree_vm_next::vm::BoundPlan;
use tree_vm_utils::Std;

pub fn bind_all(program: Program) -> BoundPlan {
    let mods: [&dyn Module; 3] = [&Std, &code::Code, &ssa::Ssa];
    bind(program, &mods)
}
