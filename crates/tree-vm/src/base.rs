use std::borrow::Cow;
use std::fmt;
use std::sync::OnceLock;

use lasso::{Spur, ThreadedRodeo};
use smallvec::SmallVec;

fn rodeo() -> &'static ThreadedRodeo {
    static R: OnceLock<ThreadedRodeo> = OnceLock::new();
    R.get_or_init(|| {
        let r = ThreadedRodeo::new();
        r.get_or_intern("");
        r.get_or_intern("named");
        r.get_or_intern("labelled");
        r.get_or_intern("true");
        r
    })
}

pub const NAMED: u32 = 1;
pub const LABELLED: u32 = 2;
pub const TRUE: Val = Val::Sym(3);

pub fn intern(s: &str) -> u32 {
    lasso::Key::into_usize(rodeo().get_or_intern(s)) as u32
}

pub fn resolve(s: u32) -> &'static str {
    rodeo().resolve(&<Spur as lasso::Key>::try_from_usize(s as usize).expect("symbol"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub file: String,
    pub line: usize,
}

#[derive(Clone, Debug)]
pub struct Error {
    pub code: Cow<'static, str>,
    pub why: String,
    pub span: Option<Span>,
}

impl Error {
    pub fn new(code: impl Into<Cow<'static, str>>, why: impl Into<String>) -> Self {
        Error {
            code: code.into(),
            why: why.into(),
            span: None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.why)
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct Loc {
    pub tree: u32,
    pub node: u32,
}

impl Loc {
    pub fn new(tree: usize, node: u32) -> Self {
        Loc {
            tree: tree as u32,
            node,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Val {
    Node(Loc),
    Type(Loc),
    Sym(u32),
    Int(i64),
    Stop,
}

pub type Vals = SmallVec<[Val; 2]>;

impl Val {
    pub fn one(self) -> Vals {
        smallvec::smallvec![self]
    }
    pub fn loc(self) -> Option<Loc> {
        match self {
            Val::Node(l) | Val::Type(l) => Some(l),
            _ => None,
        }
    }
    pub fn sym(s: &str) -> Val {
        Val::Sym(intern(s))
    }
}

pub fn dedup(v: Vals) -> Vals {
    let mut out = Vals::new();
    for x in v {
        if !out.contains(&x) {
            out.push(x);
        }
    }
    out
}

pub fn preorder<T: Copy>(start: T, mut next: impl FnMut(T, &mut Vec<T>)) -> Vec<T> {
    let mut out = Vec::new();
    let mut stack = vec![start];
    while let Some(n) = stack.pop() {
        out.push(n);
        let at = stack.len();
        next(n, &mut stack);
        stack[at..].reverse();
    }
    out
}

pub fn live(v: &Vals) -> Vals {
    v.iter().copied().filter(|x| *x != Val::Stop).collect()
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Fingerprint(pub [u8; 20]);

impl Fingerprint {
    pub fn of(bytes: &[u8]) -> Self {
        let h = twox_hash::XxHash3_128::oneshot(bytes).to_le_bytes();
        let mut out = [0u8; 20];
        out[..16].copy_from_slice(&h);
        out[16..].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        Fingerprint(out)
    }
}
