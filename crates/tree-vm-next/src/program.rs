use std::sync::Arc;

use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::base::symbols::Sym;
use crate::base::val::Vals;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SetOp {
    Union,
    Intersect,
    Difference,
    Extend,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StepOp {
    Parent,
    Child(u32),
    File,
    Tag(u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    Const(u32),
    Load(u16),
    Store(u16),
    Dup,
    Pop,
    Live,
    Text,
    Set {
        op: SetOp,
        argc: u8,
    },
    Step(StepOp),
    IterPrep(u16),
    IterNext {
        iter: u16,
        elem: u16,
        done: u32,
    },
    Jump(u32),
    JumpIfEmpty(u32),
    JumpIfNonEmpty(u32),
    Call {
        func: u32,
        argc: u8,
    },
    Native {
        id: u16,
        pos: u8,
        named: u8,
        names: u32,
    },
    Closure {
        func: u32,
        caps: u8,
    },
    BindPat {
        pat: u32,
        caps: u8,
    },
    Match {
        pat: u32,
        fail: u32,
    },
    Build(u32),
    Ret,
}

const _: () = assert!(std::mem::size_of::<Op>() <= 12);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit = 0,
    Miss = 1,
    Cycle = 2,
    Gated = 3,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FuncMeta {
    pub name: Sym,
    pub entry: u32,
    pub arity: u8,
    pub locals: u16,
    pub const_lit: Option<u32>,
    pub memo: bool,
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
    Hole(Hole),
    Not(Vec<PatHead>),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PatText {
    Lit(Sym),
    Native(u16, Sym, Sym),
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
    pub expected_kinds: Option<Box<[Sym]>>,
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

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Phase {
    pub name: String,
    pub walks: Vec<Sym>,
    pub exclusive: bool,
    pub local: bool,
    pub max_stage: u8,
    #[serde(default)]
    pub budget_label: String,
    #[serde(default)]
    pub tree_budget: String,
    #[serde(default)]
    pub scope_budget: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Program {
    pub code: Vec<Op>,
    pub funcs: Vec<FuncMeta>,
    pub pats: Vec<Pat>,
    pub consts: Vec<Vals>,
    pub syms: Vec<Sym>,
    pub native_names: Vec<Sym>,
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
