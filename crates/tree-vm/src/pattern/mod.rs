mod build;
mod matching;
mod template;

#[cfg(test)]
mod tests;

use smallvec::SmallVec;

use crate::tree::NodeSpec;

pub use build::{Shape, Shapes, pattern, template};
pub use matching::{anchor, anchor_kinds, matches};
pub use template::build;

pub type Cap = SmallVec<[crate::tree::value::Loc; 1]>;

pub type Nodes = SmallVec<[crate::base::id::Id<crate::tree::NodeSpec>; 1]>;

#[derive(Debug, Clone)]
pub struct Slots {
    names: Vec<Box<str>>,
    filters: Vec<KindFilter>,
}

impl Default for Slots {
    fn default() -> Self {
        Self::new()
    }
}

impl Slots {
    pub fn new() -> Self {
        Self {
            names: vec!["ROOT".into()],
            filters: vec![KindFilter::any()],
        }
    }

    pub fn params(params: &[String]) -> Self {
        let mut slots = Self::new();
        if let Some((first, rest)) = params.split_first() {
            slots.names[0] = first.as_str().into();
            rest.iter().for_each(|p| {
                slots.slot(p);
            });
        }
        slots
    }

    pub fn slot(&mut self, name: &str) -> u16 {
        if let Some(slot) = self.get(name) {
            return slot;
        }
        self.names.push(name.into());
        self.filters.push(KindFilter::any());
        (self.names.len() - 1) as u16
    }

    pub fn get(&self, name: &str) -> Option<u16> {
        self.names
            .iter()
            .position(|n| &**n == name)
            .map(|i| i as u16)
    }

    pub fn len(&self) -> usize {
        self.names.len()
    }

    pub fn filter(&self, slot: u16) -> &KindFilter {
        &self.filters[slot as usize]
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KindFilter {
    pub kinds: Vec<u16>,
    pub data: Vec<u16>,
    pub negate: bool,
}

/// One rule set's value of a data name, as the kinds and symbols a pattern tests.
#[derive(Debug, Default)]
pub struct DataSet {
    pub kinds: Box<[u16]>,
    pub syms: Box<[u32]>,
}

impl KindFilter {
    pub fn any() -> Self {
        Self {
            kinds: Vec::new(),
            data: Vec::new(),
            negate: true,
        }
    }

    pub fn one(kind: u16) -> Self {
        Self {
            kinds: vec![kind],
            data: Vec::new(),
            negate: false,
        }
    }

    pub fn named<'a>(&'a self, data: &'a [DataSet]) -> impl Iterator<Item = u16> + 'a {
        let bound = self.data.iter().flat_map(|&d| &data[usize::from(d)].kinds);
        self.kinds.iter().chain(bound).copied()
    }

    pub fn admits(&self, kind: u16, data: &[DataSet]) -> bool {
        self.named(data).any(|k| k == kind) != self.negate
    }

    fn single(&self) -> Option<u16> {
        match (self.negate, self.kinds.as_slice()) {
            (false, &[kind]) if self.data.is_empty() => Some(kind),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Test {
    pub kinds: KindFilter,
    pub named: bool,
}

impl Test {
    fn any() -> Self {
        Self {
            kinds: KindFilter::any(),
            named: false,
        }
    }

    fn admits(&self, n: &NodeSpec, data: &[DataSet]) -> bool {
        self.kinds.admits(n.kind, data) && (n.named || !self.named)
    }
}

#[derive(Debug)]
pub enum Text {
    Any,
    Syms(Box<[u32]>),
    Data(u16, Box<[u32]>),
    Prefix(Box<str>),
    Regex(regex::Regex),
}

pub const FLAGS: [&str; 6] = ["lifted", "labelled", "named", "synth", "root", "mount_root"];

#[derive(Debug)]
pub enum Pat {
    NodeSpec {
        kind: KindFilter,
        param: Option<u16>,
        field: u16,
        text: Text,
        tags: Box<[(u32, bool)]>,
        flags: u8,
        unflags: u8,
        kids: Box<[Pat]>,
        optional: bool,
    },
    Cap {
        slot: u16,
        field: u16,
        test: Test,
        guard: Option<Box<Pat>>,
        optional: bool,
    },
    Var {
        slot: u16,
        field: u16,
        test: Test,
    },
    Not(Box<Pat>),
    Desc(Box<Pat>, KindFilter),
}

impl Pat {
    pub fn rooted(&self) -> bool {
        matches!(self, Pat::NodeSpec { flags, .. } if flags >> 4 != 0)
    }
}

#[derive(Debug)]
pub enum TplText<T> {
    None,
    Lit(u32),
    Expr { slot: u16, index: usize, expr: T },
}

#[derive(Debug)]
pub enum Tpl<T> {
    NodeSpec {
        kind: u16,
        field: u16,
        text: TplText<T>,
        kids: Box<[Tpl<T>]>,
        optional: bool,
        labelled: bool,
    },
    Cap {
        slot: u16,
        field: u16,
        rekind: Option<u16>,
    },
    Var {
        slot: u16,
        test: Test,
        rekind: Option<u16>,
        leaf: bool,
    },
    Spread {
        slot: u16,
        kids: Box<[Tpl<T>]>,
    },
}

impl<T> Tpl<T> {
    pub fn texts(&self) -> Vec<&T> {
        fn walk<'a, T>(tpl: &'a Tpl<T>, out: &mut Vec<(usize, &'a T)>) {
            match tpl {
                Tpl::NodeSpec { text, kids, .. } => {
                    if let TplText::Expr { index, expr, .. } = text {
                        out.push((*index, expr));
                    }
                    kids.iter().for_each(|kid| walk(kid, out));
                }
                Tpl::Spread { kids, .. } => kids.iter().for_each(|kid| walk(kid, out)),
                Tpl::Cap { .. } | Tpl::Var { .. } => {}
            }
        }
        let mut out = Vec::new();
        walk(self, &mut out);
        out.sort_unstable_by_key(|&(index, _)| index);
        out.into_iter().map(|(_, expr)| expr).collect()
    }
}
