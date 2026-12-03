pub(crate) mod dump;
pub(crate) mod emit;

use std::collections::HashMap;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::program::expr::Expr;
use crate::program::host::Entry;
use crate::program::{BudgetSpec, Cache, Match, Template, TreeSets};
use crate::tree::symbols::TreeSet;

pub type At = u32;

pub(crate) const ROUNDS: u32 = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Seq,
    Scan,
    Op,
    Def,
    Native,
    Module,
    Resource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Link {
    Then,
    LoopBack,
    Reads,
    Writes,
    Derives,
    Calls,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Resource {
    Tree,
    Index { set: Option<u32>, ix: u32 },
    Memo(Id<Entry>),
    State(u8),
    Out(Stream),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Stream {
    Edges,
    Rows,
}

#[derive(Debug)]
pub(crate) struct Phase {
    pub(crate) name: String,
    pub(crate) label: &'static str,
    pub(crate) budget: BudgetSpec,
    pub(crate) walks: TreeSets,
    pub(crate) reads: TreeSets,
    pub(crate) input: Id<TreeSet>,
    pub(crate) builds: bool,
    pub(crate) writes: bool,
    pub(crate) parses: bool,
    pub(crate) shadows: Vec<HashMap<Id<Entry>, Id<Entry>>>,
}

impl Phase {
    pub(crate) fn shared(&self) -> bool {
        self.walks.0 & self.reads.0 != 0
    }

    pub(crate) fn per_tree(&self) -> bool {
        self.walks == TreeSets::only(self.input) && self.reads == TreeSets::default()
    }

    pub(crate) fn shadow(&self, rules: usize, id: Id<Entry>) -> Id<Entry> {
        self.shadows[rules].get(&id).copied().unwrap_or(id)
    }
}

#[derive(Debug)]
pub(crate) enum Seq {
    Pipeline,
    Group { name: String, max_passes: usize },
    Phase(Box<Phase>),
    Rules(usize),
    Mounted(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Again {
    Repeat,
    UntilStable,
    EdgesChanged(usize),
}

#[derive(Debug, Default)]
pub(crate) struct Cases {
    pub(crate) slots: usize,
    pub(crate) width: usize,
    pub(crate) binds_kinds: bool,
}

#[derive(Debug)]
pub(crate) struct Scan {
    pub(crate) cases: Cases,
    pub(crate) post: bool,
    pub(crate) templates: Vec<(Template, Option<Arc<Match>>)>,
}

#[derive(Debug)]
pub(crate) struct Def {
    pub(crate) name: Box<str>,
    pub(crate) cases: Cases,
    pub(crate) cache: Cache,
}

#[derive(Debug)]
pub(crate) struct IndexRule {
    pub(crate) at: Match,
    pub(crate) key: Expr,
}

#[derive(Debug)]
pub(crate) enum Op {
    Switch {
        table: FxHashMap<u16, At>,
        any: At,
    },
    SkipIfFired {
        group: u16,
        to: At,
    },
    Match {
        at: Option<Arc<Match>>,
        miss: At,
    },
    Guard {
        guard: Arc<Expr>,
        miss: At,
    },
    Fire {
        value: Arc<Expr>,
        rule: bool,
        group: u16,
        stops: bool,
        end: At,
    },
    End,
    MemoEnter {
        cycle: At,
    },
    MemoGet {
        hit: At,
    },
    Open,
    Body,
    Settled {
        head: At,
    },
    Close,
    Put,
    Ret,
}

#[derive(Debug)]
pub(crate) enum Body {
    Seq(Seq),
    Scan(Box<Scan>),
    Op(Op),
    Def(Box<Def>),
    Native(Id<Entry>),
    Module(u8),
    Resource(Resource, Vec<IndexRule>),
}

#[derive(Debug)]
pub(crate) struct Node {
    pub(crate) body: Body,
    pub(crate) name: String,
    pub(crate) children: Vec<At>,
    pub(crate) again: Option<Again>,
    pub(crate) ops: std::ops::Range<At>,
}

impl Node {
    pub(crate) fn kind(&self) -> Kind {
        match self.body {
            Body::Seq(_) => Kind::Seq,
            Body::Scan(_) => Kind::Scan,
            Body::Op(_) => Kind::Op,
            Body::Def(_) => Kind::Def,
            Body::Native(_) => Kind::Native,
            Body::Module(_) => Kind::Module,
            Body::Resource(..) => Kind::Resource,
        }
    }
}

#[derive(Debug, Default)]
pub struct Plan {
    pub(crate) nodes: Vec<Node>,
    pub(crate) edges: Vec<(At, Link, At)>,
    seen: FxHashSet<(At, Link, At)>,
    pub(crate) root: At,
    pub(crate) callee: FxHashMap<Id<Entry>, At>,
    pub(crate) resources: FxHashMap<Resource, At>,
    derived: FxHashMap<At, Vec<At>>,
    calls: Vec<(At, Vec<Id<Entry>>)>,
}

impl Plan {
    pub(crate) fn node(&self, at: At) -> &Node {
        &self.nodes[at as usize]
    }

    pub(crate) fn op(&self, at: At) -> &Op {
        match &self.node(at).body {
            Body::Op(op) => op,
            body => unreachable!("{at} is {body:?}, not an op"),
        }
    }

    pub(crate) fn resource(&self, r: Resource) -> At {
        self.resources[&r]
    }

    pub(crate) fn derived_from(&self, at: At) -> &[At] {
        self.derived.get(&at).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn seq(&self, at: At) -> &Seq {
        match &self.node(at).body {
            Body::Seq(seq) => seq,
            body => unreachable!("{at} is {body:?}, not a seq"),
        }
    }

    pub(crate) fn phase(&self, at: At) -> &Phase {
        match self.seq(at) {
            Seq::Phase(phase) => phase,
            seq => unreachable!("{at} is {seq:?}, not a phase"),
        }
    }

    pub(crate) fn scan(&self, at: At) -> &Scan {
        match &self.node(at).body {
            Body::Scan(scan) => scan,
            body => unreachable!("{at} is {body:?}, not a scan"),
        }
    }

    pub(crate) fn index_rules(&self, ix: u32) -> &[IndexRule] {
        let at = self.resource(Resource::Index { set: None, ix });
        match &self.node(at).body {
            Body::Resource(_, rules) => rules,
            _ => &[],
        }
    }

    pub(crate) fn rules(&self, phase: At, rules: usize, mounted: bool) -> Option<At> {
        self.node(phase).children.iter().copied().find(|&c| {
            matches!(
                (self.seq(c), mounted),
                (Seq::Rules(r), false) | (Seq::Mounted(r), true) if *r == rules
            )
        })
    }

    pub(crate) fn add(&mut self, parent: Option<At>, body: Body, name: String) -> At {
        let at = self.nodes.len() as At;
        self.nodes.push(Node {
            body,
            name,
            children: Vec::new(),
            again: None,
            ops: 0..0,
        });
        if let Some(parent) = parent {
            self.adopt(parent, at);
        }
        at
    }

    pub(crate) fn adopt(&mut self, parent: At, child: At) {
        self.nodes[parent as usize].children.push(child);
    }

    pub(crate) fn link(&mut self, from: At, link: Link, to: At) {
        if !self.seen.insert((from, link, to)) {
            return;
        }
        self.edges.push((from, link, to));
        if link == Link::Derives {
            self.derived.entry(to).or_default().push(from);
        }
    }
}
