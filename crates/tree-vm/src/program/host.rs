use crate::base::id::Id;

pub(crate) const SLOTS: usize = 64;

/// What a native reads beyond its arguments, or writes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Access {
    Tree,
    State,
    Out,
}

pub const SETS: u32 = 2;
pub const UNDER: u32 = 1;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Arg {
    One,
    Set,
    Edge,
    EdgeKey,
    Region,
    Pattern,
    Shape,
    Regex,
    Rest,
}

pub(crate) struct Registration {
    pub(crate) name: &'static str,
    pub(crate) functions: Vec<Entry>,
    pub(crate) kinds: &'static [&'static str],
    pub(crate) tags: &'static [&'static str],
    pub(crate) defs: &'static [&'static str],
}

pub struct Entry {
    pub(crate) slot: u8,
    pub(crate) index: u16,
    pub name: &'static str,
    pub sig: &'static [Arg],
    pub reads: &'static [Access],
    pub writes: &'static [Access],
    /// Whether a call keeps its result for the same arguments; false where a call costs less than the lookup.
    pub cache: bool,
}

impl Entry {
    pub fn reads_state(&self) -> bool {
        self.reads.contains(&Access::State)
    }

    pub fn arg(&self, at: usize) -> Arg {
        self.sig[at.min(self.sig.len().saturating_sub(1))]
    }
}

#[derive(Default)]
pub(crate) struct Registry {
    pub(crate) modules: Vec<Registration>,
    pub(crate) table: Vec<Entry>,
}

impl Registry {
    pub fn new(mut modules: Vec<Registration>) -> Self {
        assert!(modules.len() <= SLOTS);
        let mut table = Vec::new();
        for (slot, m) in modules.iter_mut().enumerate() {
            let functions = std::mem::take(&mut m.functions);
            table.extend(functions.into_iter().map(|f| Entry {
                slot: slot as u8,
                ..f
            }));
        }
        Self { modules, table }
    }

    pub fn lookup(&self, module: &str, name: &str) -> Option<Id<Entry>> {
        let at = self
            .table
            .iter()
            .position(|e| self.modules[usize::from(e.slot)].name == module && e.name == name)?;
        Some(Id::new(at as u32))
    }

    pub fn function(&self, id: Id<Entry>) -> &Entry {
        &self.table[id.index()]
    }

    pub fn module_of(&self, id: Id<Entry>) -> &'static str {
        self.modules[usize::from(self.function(id).slot)].name
    }

    pub(crate) fn def_id(&self, def: u16) -> Id<Entry> {
        Id::new(self.table.len() as u32 + u32::from(def))
    }

    pub(crate) fn def_of(&self, id: Id<Entry>) -> Option<usize> {
        id.index().checked_sub(self.table.len())
    }
}
