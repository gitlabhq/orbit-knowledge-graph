#![deny(unsafe_code)]

pub mod backend;
pub mod config;
pub mod error;
pub mod frontend;
pub mod language;
pub mod modules;
pub mod plan;
pub mod profile;
pub mod sync;

pub use backend::tables::{Envelope, Scalar, export};
pub use error::Error;
pub use language::Language;
pub use plan::{CompiledPlan, PhaseBudgets, classify_cut, plan, watch_cancel};
pub use tree_vm_next::vm::{run_phases, run_pipeline};
pub use tree_vm_next::{
    Config, Event, ExportStore, Fingerprint, MemoryBudget, Session, Signals, Store,
};
