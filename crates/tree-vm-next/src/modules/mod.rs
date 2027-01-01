use rustc_hash::FxHashMap;

use crate::base::symbols::Sym;
use crate::program::Program;
use crate::vm::{BoundPlan, Native};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NativeEffects {
    pub non_local: bool,
    pub mutates_tree: bool,
    pub effect_stop: bool,
}

#[derive(Clone, Copy)]
pub struct NativeSpec {
    pub name: &'static str,
    pub func: Native,
    pub effects: NativeEffects,
}

impl NativeSpec {
    pub const fn pure(name: &'static str, func: Native) -> Self {
        Self {
            name,
            func,
            effects: NativeEffects {
                non_local: false,
                mutates_tree: false,
                effect_stop: false,
            },
        }
    }

    pub const fn non_local(name: &'static str, func: Native) -> Self {
        Self {
            name,
            func,
            effects: NativeEffects {
                non_local: true,
                mutates_tree: false,
                effect_stop: false,
            },
        }
    }

    pub const fn mutates_tree(name: &'static str, func: Native) -> Self {
        Self {
            name,
            func,
            effects: NativeEffects {
                non_local: false,
                mutates_tree: true,
                effect_stop: true,
            },
        }
    }
}

pub trait Module {
    fn name(&self) -> &'static str;
    fn functions(&self) -> Vec<NativeSpec>;
}

pub fn native_effects(modules: &[&dyn Module]) -> FxHashMap<Sym, NativeEffects> {
    let mut out = FxHashMap::default();
    for module in modules {
        for spec in module.functions() {
            out.entry(Sym::from_str(spec.name)).or_insert(spec.effects);
        }
    }
    out
}

pub fn bind(program: Program, modules: &[&dyn Module]) -> Result<BoundPlan, String> {
    let mut natives = Vec::new();
    for module in modules {
        let mod_name = module.name();
        for spec in module.functions() {
            natives.push((mod_name, spec.name, spec.func));
        }
    }
    crate::vm::bind(program, &natives)
}
