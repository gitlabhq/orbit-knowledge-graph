pub mod call_table;
pub mod index;
pub mod machine;
pub mod pat;
pub mod phases;
pub mod view;

pub use machine::{Step, Vm, VmError};
pub use phases::{any_match, run_local_tree, run_phases, run_pipeline};
pub use view::{Args, BoundPlan, Native, OutcomeCounts, TextVal, View, Writes};

use rustc_hash::FxHashMap;

use crate::base::symbols::Sym;
use crate::base::val::Vals;
use crate::program::Program;

fn missing_native(_: &View<'_>, _: &mut Writes, _: &Args<'_>) -> Vals {
    Vals::new()
}

pub fn bind(mut program: Program, natives: &[(&'static str, &str, Native)]) -> BoundPlan {
    let mut map: FxHashMap<Sym, (&'static str, Native)> = FxHashMap::default();
    let mut hash_buf = Vec::with_capacity(16 + natives.len() * 16);
    hash_buf.extend_from_slice(&program.program_hash);
    for &(module, name, native) in natives {
        let sym = Sym::from_str(name);
        if !sym.is_inline() && !program.long_strings.iter().any(|(s, _)| *s == sym) {
            program.long_strings.push((sym, name.into()));
        }
        map.entry(sym).or_insert((module, native));
        hash_buf.extend_from_slice(name.as_bytes());
        hash_buf.push(0);
    }
    program.program_hash = twox_hash::XxHash3_128::oneshot(&hash_buf).to_le_bytes();
    let (mut bound_natives, mut native_modules) = (
        Vec::with_capacity(program.native_names.len()),
        Vec::with_capacity(program.native_names.len()),
    );
    for sym in &program.native_names {
        let (m, f) = map
            .get(sym)
            .copied()
            .unwrap_or(("missing", missing_native as Native));
        bound_natives.push(f);
        native_modules.push(m);
    }
    BoundPlan {
        program,
        natives: bound_natives,
        native_modules,
    }
}
