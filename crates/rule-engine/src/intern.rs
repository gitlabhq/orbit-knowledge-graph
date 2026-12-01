use lasso::{Key, Spur, ThreadedRodeo};

pub struct Interner {
    rodeo: ThreadedRodeo,
    id: u64,
}

static NEXT_INTERNER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

impl Default for Interner {
    fn default() -> Self {
        Self {
            rodeo: ThreadedRodeo::new(),
            id: NEXT_INTERNER.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        }
    }
}

impl Interner {
    /// Distinct per interner, so caches keyed on interned ids never mix two.
    pub fn id(&self) -> u64 {
        self.id
    }
}

impl Interner {
    pub fn intern(&self, s: &str) -> u32 {
        let spur = self.rodeo.get_or_intern(s);
        spur.into_usize() as u32 + 1
    }

    pub fn resolve(&self, i: u32) -> &str {
        if i == 0 {
            return "";
        }
        let spur = Spur::try_from_usize(i as usize - 1).expect("invalid spur");
        self.rodeo.resolve(&spur)
    }

    fn try_resolve(&self, i: u32) -> Option<&str> {
        let spur = Spur::try_from_usize((i as usize).checked_sub(1)?)?;
        self.rodeo.try_resolve(&spur)
    }

    /// Every interned string, in id order.
    pub fn names(&self) -> Vec<String> {
        let mut pairs: Vec<(usize, &str)> = self
            .rodeo
            .iter()
            .map(|(k, v)| (k.into_usize(), v))
            .collect();
        pairs.sort_by_key(|(k, _)| *k);
        pairs.into_iter().map(|(_, v)| v.to_string()).collect()
    }

    pub fn lookup(&self, s: &str) -> u32 {
        self.rodeo
            .get(s)
            .map(|spur| spur.into_usize() as u32 + 1)
            .unwrap_or(0)
    }
}

#[derive(Default)]
pub struct Symbols {
    pub kinds: Interner,
    pub fields: Interner,
    pub syms: Interner,
    pub edges: Interner,
    pub lists: Lists,
    /// The canonical kinds pipeline.yaml declares, by name.
    pub vocabulary: Interner,
    pub edge_attributes: std::sync::OnceLock<Vec<crate::edge::EdgeAttribute>>,
    pub tree_sets: std::sync::OnceLock<Vec<TreeSet>>,
}

/// Lists of values, each interned once, so a list value stays one word.
#[derive(Default)]
pub struct Lists(std::sync::Mutex<ListTable>);

type ListTable = (
    rustc_hash::FxHashMap<std::sync::Arc<[crate::Val]>, u32>,
    Vec<std::sync::Arc<[crate::Val]>>,
);

impl Lists {
    pub fn intern(&self, vals: &[crate::Val]) -> u32 {
        let mut table = self.0.lock().expect("the list table is never poisoned");
        if let Some(&id) = table.0.get(vals) {
            return id;
        }
        let list: std::sync::Arc<[crate::Val]> = vals.into();
        let id = table.1.len() as u32;
        table.1.push(list.clone());
        table.0.insert(list, id);
        id
    }

    pub fn get(&self, id: u32) -> std::sync::Arc<[crate::Val]> {
        self.0.lock().expect("the list table is never poisoned").1[id as usize].clone()
    }
}

/// A set of trees phases walk and read: one tree per input, or the
/// trees a set frontend builds from the whole input.
#[derive(Clone, Debug)]
pub struct TreeSet {
    pub name: String,
    pub per_input: bool,
}

impl Symbols {
    pub fn intern_kind(&self, s: &str) -> u16 {
        self.kinds.intern(s) as u16
    }

    pub fn lookup_kind(&self, s: &str) -> u16 {
        self.kinds.lookup(s) as u16
    }

    pub fn in_vocabulary(&self, kind: u16) -> bool {
        self.kinds
            .try_resolve(u32::from(kind))
            .is_some_and(|name| self.vocabulary.lookup(name) != 0)
    }

    pub fn intern_field(&self, s: &str) -> u16 {
        self.fields.intern(s) as u16
    }

    pub fn kind_name(&self, k: u16) -> &str {
        self.kinds.resolve(k as u32)
    }

    pub fn field_name(&self, f: u16) -> &str {
        self.fields.resolve(f as u32)
    }

    /// A declared edge kind by name.
    pub fn edge_kind(&self, name: &str) -> Option<crate::edge::EdgeKind> {
        match self.edges.lookup(name) {
            0 => None,
            id => Some(crate::edge::EdgeKind(id as u16)),
        }
    }

    pub fn edge_attributes(&self) -> &[crate::edge::EdgeAttribute] {
        self.edge_attributes
            .get()
            .expect("an engine's build declares the edge attributes")
    }

    pub fn tree_sets(&self) -> &[TreeSet] {
        self.tree_sets
            .get()
            .expect("an engine's build declares the tree sets")
    }

    pub fn tree_set(&self, name: &str) -> Option<crate::Id<TreeSet>> {
        self.tree_sets()
            .iter()
            .position(|s| s.name == name)
            .map(|set| crate::Id::new(set as u32))
    }

    /// The set inputs build into.
    pub fn input_set(&self) -> crate::Id<TreeSet> {
        let set = self
            .tree_sets()
            .iter()
            .position(|s| s.per_input)
            .expect("the pipeline declares a per-input tree set");
        crate::Id::new(set as u32)
    }

    pub fn edge_attribute(&self, name: &str) -> Option<usize> {
        self.edge_attributes().iter().position(|a| a.name == name)
    }
}
