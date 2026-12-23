use crate::program::Program;
use crate::vm::{BoundPlan, Native};

pub trait Module {
    fn name(&self) -> &'static str;
    fn functions(&self) -> Vec<(&'static str, Native)>;
}

pub fn bind(program: Program, modules: &[&dyn Module]) -> BoundPlan {
    let mut natives = Vec::new();
    for module in modules {
        let mod_name = module.name();
        for (fn_name, func) in module.functions() {
            natives.push((mod_name, fn_name, func));
        }
    }
    crate::vm::bind(program, &natives)
}
