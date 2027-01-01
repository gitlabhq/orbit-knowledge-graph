pub mod call_table;
pub mod index;
pub mod machine;
pub mod pat;
pub mod phases;
pub mod view;

pub use machine::{Vm, VmError};
pub use phases::{any_match, prepare_tree, run_phases, run_pipeline};
pub use view::{Args, BoundPlan, Native, OutcomeCounts, TextVal, View, Writes};

use rustc_hash::FxHashMap;

use crate::base::symbols::Sym;
use crate::program::Program;

pub fn bind(
    mut program: Program,
    natives: &[(&'static str, &str, Native)],
) -> Result<BoundPlan, String> {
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
        let Some(&(m, f)) = map.get(sym) else {
            let name = sym.decode_inline().map_or_else(
                || {
                    program
                        .long_strings
                        .iter()
                        .find_map(|(s, text)| (*s == *sym).then(|| text.to_string()))
                        .unwrap_or_else(|| format!("{sym:?}"))
                },
                |inline| inline.as_str().to_owned(),
            );
            return Err(format!("unbound native function: {name}"));
        };
        bound_natives.push(f);
        native_modules.push(m);
    }
    Ok(BoundPlan {
        program,
        natives: bound_natives,
        native_modules,
    })
}
