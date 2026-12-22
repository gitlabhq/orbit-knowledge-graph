pub mod cx;
pub mod exec;
pub mod lookup;
pub mod pattern;
pub mod run;

pub use cx::{Args, BoundPlan, Cx, EvalStats, Native, OutcomeCounts, TextVal};
pub use lookup::{LookupKey, LookupSpec};

use rustc_hash::FxHashMap;

use crate::base::symbols::Sym;
use crate::base::val::Vals;
use crate::program::Program;

fn missing_native(_: &mut Cx<'_>, _: &Args<'_>) -> Vals {
    Vals::new()
}

pub fn bind(mut program: Program, natives: &[(&str, Native)]) -> BoundPlan {
    let mut map: FxHashMap<Sym, Native> = FxHashMap::default();
    let mut hash_buf = Vec::with_capacity(16 + natives.len() * 16);
    hash_buf.extend_from_slice(&program.program_hash);
    for &(name, native) in natives {
        let sym = Sym::from_str(name);
        if !sym.is_inline() && !program.long_strings.iter().any(|(s, _)| *s == sym) {
            program.long_strings.push((sym, name.into()));
        }
        map.entry(sym).or_insert(native);
        hash_buf.extend_from_slice(name.as_bytes());
        hash_buf.push(0);
    }
    program.program_hash = twox_hash::XxHash3_128::oneshot(&hash_buf).to_le_bytes();
    let bound_natives = program
        .native_names
        .iter()
        .map(|sym| map.get(sym).copied().unwrap_or(missing_native))
        .collect();
    BoundPlan {
        program,
        natives: bound_natives,
    }
}
