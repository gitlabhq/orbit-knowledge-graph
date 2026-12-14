pub mod core;

use crate::ir::PlanIr;
use crate::vm::{BoundPlan, Native};

pub trait Module {
    fn name(&self) -> &'static str;
    fn functions(&self) -> Vec<(&'static str, Native)>;
}

pub fn bind(plan: PlanIr, modules: &[&dyn Module]) -> BoundPlan {
    let mut natives = Vec::new();
    for module in modules {
        natives.extend(module.functions());
    }
    crate::vm::bind(plan, &natives)
}
