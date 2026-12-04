use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};

use lasso::{Key, Spur, ThreadedRodeo};

use crate::base::id::Id;
use crate::program::TreeSets;
use crate::tree::edge::{EdgeAttribute, EdgeKind};

pub(crate) struct Interner<K> {
    rodeo: ThreadedRodeo,
    key: PhantomData<K>,
}

impl<K> Default for Interner<K> {
    fn default() -> Self {
        Self {
            rodeo: ThreadedRodeo::new(),
            key: PhantomData,
        }
    }
}

impl<K: Copy + Default + TryFrom<u32> + Into<u32>> Interner<K> {
    fn key(spur: Spur) -> K {
        K::try_from(spur.into_usize() as u32 + 1)
            .ok()
            .expect("the table outgrew its id type")
    }

    pub(crate) fn intern(&self, s: &str) -> K {
        Self::key(self.rodeo.get_or_intern(s))
    }

    pub(crate) fn get(&self, s: &str) -> K {
        self.rodeo.get(s).map_or_else(K::default, Self::key)
    }

    pub(crate) fn names(&self) -> Vec<String> {
        (1..=self.rodeo.len() as u32)
            .map(|i| {
                self.name(K::try_from(i).ok().expect("a held id"))
                    .to_string()
            })
            .collect()
    }

    /// Interns `names` at the ids they had when saved; false if this table already holds others there.
    pub(crate) fn extend(&self, names: &[String]) -> bool {
        (names.iter().enumerate()).all(|(i, name)| self.intern(name).into() == i as u32 + 1)
    }

    pub(crate) fn name(&self, id: K) -> &str {
        match id.into() {
            0 => "",
            i => self
                .rodeo
                .resolve(&Spur::try_from_usize(i as usize - 1).expect("invalid spur")),
        }
    }
}

pub(crate) struct Symbols {
    pub(crate) id: u64,
    pub(crate) kinds: Interner<u16>,
    pub(crate) fields: Interner<u16>,
    pub(crate) syms: Interner<u32>,
}

static NEXT_SYMBOLS: AtomicU64 = AtomicU64::new(1);

impl Default for Symbols {
    fn default() -> Self {
        let kinds = Interner::default();
        for kind in crate::syntax::yaml::KINDS {
            kinds.intern(kind);
        }
        Self {
            id: NEXT_SYMBOLS.fetch_add(1, Ordering::Relaxed),
            kinds,
            fields: Interner::default(),
            syms: Interner::default(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct TreeSet {
    pub name: String,
    pub per_input: bool,
    /// Built by the kit from the failures resource, one tree per input that ended without one.
    pub failures: bool,
    /// The declared whole set this one is a tree of, which a route's partitions read it as.
    pub of: Option<Id<TreeSet>>,
}

impl TreeSet {
    pub(crate) fn whole(&self) -> bool {
        !self.per_input && !self.failures
    }
}

#[derive(Default)]
pub(crate) struct Declared {
    pub(crate) edges: Interner<u16>,
    pub(crate) edge_attributes: Vec<EdgeAttribute>,
    pub(crate) tree_sets: Vec<TreeSet>,
    pub(crate) kinds: Vec<bool>,
}

impl Declared {
    pub(crate) fn is_kind(&self, kind: u16) -> bool {
        self.kinds.get(usize::from(kind)).copied().unwrap_or(false)
    }

    pub(crate) fn edge_kind(&self, name: &str) -> Option<EdgeKind> {
        Some(self.edges.get(name))
            .filter(|&id| id != 0)
            .map(EdgeKind)
    }

    pub(crate) fn edge_attribute(&self, name: &str) -> Option<usize> {
        self.edge_attributes.iter().position(|a| a.name == name)
    }

    /// A set and the whole sets that are its trees.
    pub(crate) fn with_instances(&self, set: Id<TreeSet>) -> TreeSets {
        (self.tree_sets.iter().enumerate())
            .filter(|(at, s)| *at == set.index() || s.of == Some(set))
            .fold(TreeSets::default(), |m, (at, _)| {
                TreeSets(m.0 | TreeSets::only(Id::new(at as u32)).0)
            })
    }

    pub(crate) fn tree_set(&self, name: &str) -> Option<Id<TreeSet>> {
        let set = self.tree_sets.iter().position(|s| s.name == name)?;
        Some(Id::new(set as u32))
    }

    pub(crate) fn input_set(&self) -> Id<TreeSet> {
        let set = self
            .tree_sets
            .iter()
            .position(|s| s.per_input)
            .expect("the pipeline declares a per-input tree set");
        Id::new(set as u32)
    }
}

#[derive(Clone, Copy)]
pub struct Vocab<'a> {
    pub(crate) symbols: &'a Symbols,
    pub(crate) declared: &'a Declared,
}

impl<'a> Vocab<'a> {
    pub fn id(self) -> u64 {
        self.symbols.id
    }

    pub fn sym(self, text: &str) -> u32 {
        self.symbols.syms.intern(text)
    }

    pub fn known_sym(self, text: &str) -> u32 {
        self.symbols.syms.get(text)
    }

    pub fn text(self, sym: u32) -> &'a str {
        self.symbols.syms.name(sym)
    }

    pub fn kind(self, name: &str) -> u16 {
        self.symbols.kinds.intern(name)
    }

    pub fn known_kind(self, name: &str) -> u16 {
        self.symbols.kinds.get(name)
    }

    pub fn kind_name(self, kind: u16) -> &'a str {
        self.symbols.kinds.name(kind)
    }

    pub fn field(self, name: &str) -> u16 {
        self.symbols.fields.intern(name)
    }

    pub fn in_vocabulary(self, kind: u16) -> bool {
        self.declared.is_kind(kind)
    }

    pub fn edge_kind(self, name: &str) -> Option<EdgeKind> {
        self.declared.edge_kind(name)
    }

    #[cfg(feature = "testkit")]
    pub fn edge_name(self, kind: EdgeKind) -> &'a str {
        self.declared.edges.name(kind.0)
    }

    pub fn edge_attributes(self) -> impl Iterator<Item = (&'a str, bool)> {
        self.declared
            .edge_attributes
            .iter()
            .map(|a| (a.name.as_str(), a.node))
    }
}

#[cfg(feature = "testkit")]
#[derive(Default)]
pub struct Vocabulary(Symbols, Declared);

#[cfg(feature = "testkit")]
impl Vocabulary {
    pub fn vocab(&self) -> Vocab<'_> {
        Vocab {
            symbols: &self.0,
            declared: &self.1,
        }
    }
}
