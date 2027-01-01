use std::sync::Arc;

use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::Vals;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SetOp {
    Union,
    Extend,
    Intersect,
    Difference,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NavOp {
    Parent,
    Child(u32),
    Children,
    Root,
    Tag(u32),
    Scope,
    Edge { kind: u16, slot: u8, without: u8 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EmitOp {
    Edge { kind: u16, argc: u8 },
    Kv { keys_start: u32, count: u8 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BranchCond {
    Empty,
    NonEmpty,
    Multi,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    Const(u32),
    Load(u16),
    Store(u16),
    Append(u16),
    Dup,
    Pop,
    Jump(u32),
    Branch { cond: BranchCond, target: u32 },
    Iter { iter: u16, elem: u16, done: u32 },
    Call { func: u32, argc: u8 },
    Ret,
    Set(SetOp),
    Match { pat: u32, fail: u32 },
    Build(u32),
    Nav(NavOp),
    Query { index: u16, keyed: bool },
    Emit(EmitOp),
    Leaf { id: u16, argc: u8 },
}

const _: () = assert!(std::mem::size_of::<Op>() <= 12);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit = 0,
    Miss = 1,
    Cycle = 2,
    Gated = 3,
}

pub const FUNC_CYCLIC: u8 = 2;
pub const FUNC_MEMO: u8 = 4;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FuncMeta {
    pub name: Sym,
    pub entry: u32,
    pub len: u32,
    pub locals: u16,
    pub const_lit: Option<u32>,
    pub flags: u8,
}

impl FuncMeta {
    #[inline]
    pub fn is_cyclic(&self) -> bool {
        self.flags & FUNC_CYCLIC != 0
    }

    #[inline]
    pub fn is_memo(&self) -> bool {
        self.flags & FUNC_MEMO != 0
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Hole {
    pub func: u32,
    pub slots: SmallVec<[u16; 4]>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PatHead {
    Any,
    Kind(Sym),
    Slot(u16),
    Hole(Hole),
    Not(Vec<PatHead>),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PatText {
    Lit(Sym),
    Native(u16, Sym, Sym),
    Slot(u16),
    Hole(Hole),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Quant {
    One,
    Opt,
    Star,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PatItem {
    pub neg: bool,
    pub field: Option<Sym>,
    pub elem: PatElem,
    pub quant: Quant,
    pub has_root: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PatElem {
    Node(Vec<PatHead>, Vec<PatItem>),
    Alt(Vec<PatElem>),
    Any,
    Capture {
        slot: u16,
        test: Option<(bool, Box<PatElem>)>,
        rekind: Option<Sym>,
    },
    Slot(u16, Option<Sym>),
    Hole(Hole, Option<Sym>),
    Extend(u16, Vec<PatItem>),
    Tag(Sym, Option<PatText>),
    Text(PatText),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Pat {
    pub elem: PatElem,
    pub locals: u16,
    pub caps: u8,
    pub root_slot: u16,
    pub up_depth: u8,
    pub required_kinds: Box<[Sym]>,
    pub expected_kinds: Option<Box<[Sym]>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IndexSpec {
    pub set: Option<Sym>,
    pub scope: u32,
    pub pat: u32,
    pub by: Option<u32>,
    pub stop: Option<u32>,
    pub stop_kinds: SmallVec<[Sym; 2]>,
    pub keyed: bool,
    pub kind: u16,
    pub emit_scopes: Vec<u32>,
    pub read_scopes: Vec<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PassCase {
    pub pat: u32,
    pub body: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Pass {
    pub name: String,
    pub repeat: bool,
    pub mounted: bool,
    pub bottom_up: bool,
    pub stage: u8,
    pub groups: Vec<Vec<PassCase>>,
    pub by_kind: FxHashMap<Sym, Vec<(u16, u16)>>,
    pub any_kind: Vec<(u16, u16)>,
    pub kind_mask: u32,
}

pub fn edge_bit(kind: u16) -> u64 {
    if kind < 64 { 1u64 << kind } else { u64::MAX }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Phase {
    pub name: String,
    pub walks: Vec<Sym>,
    pub exclusive: bool,
    pub local: bool,
    pub max_stage: u8,
    pub fixpoint: bool,
    pub writes_edges: bool,
    #[serde(default)]
    pub self_edge_mask: u64,
    pub emit_indexes: Vec<u16>,
    #[serde(default)]
    pub tree_budget: String,
    #[serde(default)]
    pub scope_budget: String,
}

impl Default for Phase {
    fn default() -> Self {
        Self {
            name: String::new(),
            walks: Vec::new(),
            exclusive: false,
            local: false,
            max_stage: 0,
            fixpoint: true,
            writes_edges: true,
            self_edge_mask: u64::MAX,
            emit_indexes: Vec::new(),
            tree_budget: String::new(),
            scope_budget: String::new(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Program {
    pub code: Vec<Op>,
    pub funcs: Vec<FuncMeta>,
    pub pats: Vec<Pat>,
    pub consts: Vec<Vals>,
    pub syms: Vec<Sym>,
    pub native_names: Vec<Sym>,
    pub indexes: Vec<IndexSpec>,
    pub used_edge_slots: Vec<u16>,
    pub scope_kinds: Vec<Sym>,
    pub phases: Vec<Phase>,
    pub passes: Vec<Vec<Vec<Pass>>>,
    pub scope_sees: Vec<Vec<u32>>,
    pub scope_names: Vec<String>,
    pub long_strings: Vec<(Sym, Box<str>)>,
    pub bits: Arc<[Sym]>,
    pub root: Sym,
    pub program_hash: [u8; 16],
}

impl Program {
    pub fn program_hash_u64(&self) -> u64 {
        u64::from_le_bytes(self.program_hash[..8].try_into().expect("hash"))
    }

    #[inline]
    pub fn scope_group(&self, scope: u32) -> u32 {
        self.scope_sees
            .get(scope as usize)
            .filter(|_| scope != 0)
            .and_then(|sees| {
                if sees.len() == self.scope_sees.len() {
                    Some(scope)
                } else {
                    sees.iter().copied().filter(|&s| s != 0).min()
                }
            })
            .unwrap_or(scope)
    }
}
