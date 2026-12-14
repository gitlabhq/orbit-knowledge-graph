#![deny(unsafe_code)]

pub mod base;
pub mod ir;
pub mod modules;
pub mod session;
pub mod sink;
pub mod tree;
pub mod vm;

pub use base::symbols::SymbolTable;
pub use base::val::{Loc, TRUE, Val, Vals};
pub use ir::{PlanIr, QuerySpec};
pub use modules::Module;
pub use session::{Config, Fingerprint, Session};
pub use sink::{Event, Sink, SinkConfig, SinkReader};
pub use tree::{NAMED_FLAG, NONE, Node, NodeSpec, SYNTH, Tree};
pub use vm::{BoundPlan, Cx, MountFn, Native};
