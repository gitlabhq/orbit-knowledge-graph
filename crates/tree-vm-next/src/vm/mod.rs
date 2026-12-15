pub mod cx;
pub mod eval;
pub mod lookup;
pub mod pattern;
pub mod run;

pub use cx::{BoundPlan, Cx, EvalStats, MountFn, Native, OutcomeCounts, TextVal, TreeRef};

use crate::base::symbols::Sym;
use crate::ir::PlanIr;

pub fn bind(mut plan: PlanIr, natives: &[(&str, Native)]) -> BoundPlan {
    let base = plan.defines.len() as u32;
    let mut bound_natives = Vec::with_capacity(natives.len());
    let mut hash_buf = Vec::with_capacity(16 + natives.len() * 16);
    hash_buf.extend_from_slice(&plan.program_hash);
    for &(name, native) in natives {
        let sym = Sym::from_str(name);
        if !sym.is_inline() && !plan.long_strings.iter().any(|(s, _)| *s == sym) {
            plan.long_strings.push((sym, name.into()));
        }
        let id = base + bound_natives.len() as u32;
        bound_natives.push(native);
        for scope in &mut plan.scopes {
            scope.names.entry(sym).or_insert(id);
        }
        hash_buf.extend_from_slice(name.as_bytes());
        hash_buf.push(0);
    }
    plan.program_hash = twox_hash::XxHash3_128::oneshot(&hash_buf).to_le_bytes();
    BoundPlan {
        ir: plan,
        natives: bound_natives,
    }
}
