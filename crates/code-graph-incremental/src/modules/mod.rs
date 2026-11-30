pub mod ssa;

use crate::engine::{Registration, register};

/// The default catalog: every module an `Engine` mounts unless told otherwise.
pub static ALL: &[Registration] = &[
    register::<crate::engine::core::Core>(),
    register::<ssa::Ssa>(),
    register::<crate::engine::text::Text>(),
    crate::engine::register::<crate::backend::tables::Rows>(),
];
