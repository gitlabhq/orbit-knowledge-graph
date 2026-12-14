pub mod code;
pub mod ssa;

use tree_vm_next::ir::PlanIr;
use tree_vm_next::modules::core::Core;
use tree_vm_next::modules::{Module, bind};
use tree_vm_next::vm::BoundPlan;
use tree_vm_utils::Std;

pub fn bind_all(plan: PlanIr) -> BoundPlan {
    let mods: [&dyn Module; 4] = [&Core, &Std, &code::Code, &ssa::Ssa];
    bind(plan, &mods)
}
