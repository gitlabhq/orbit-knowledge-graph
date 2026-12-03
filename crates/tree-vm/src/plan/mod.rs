pub(crate) mod dump;
pub(crate) mod emit;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::id::Id;
use crate::program::Cache;
use crate::program::expr::Expr;
use crate::program::host::{Entry, Registry};
use crate::program::{DataSpec, Match, Reasons, Roles, RowShape, Template, TreeSets};
use crate::tree::symbols::{Declared, TreeSet};

pub type At = u32;

pub(crate) const ROUNDS: u32 = 64;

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

/// The condition of a `loop_back`: a walk repeats while it replaced nodes, a seq or scan until its edges hold still.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Again {
    Repeat,
    UntilStable(usize),
}

/// A scan over the trees of `walks`; each tree runs the rules child its route and guards pick.
#[derive(Debug)]
pub(crate) struct Scan {
    pub(crate) name: String,
    pub(crate) walks: TreeSets,
    pub(crate) reads: TreeSets,
    pub(crate) builds: bool,
    pub(crate) writes: bool,
    pub(crate) parses: bool,
    pub(crate) shadows: Vec<HashMap<Id<Entry>, Id<Entry>>>,
}

impl Scan {
    pub(crate) fn shared(&self) -> bool {
        self.walks.0 & self.reads.0 != 0
    }

    pub(crate) fn per_tree(&self, input: Id<TreeSet>) -> bool {
        self.walks == TreeSets::only(input) && self.reads == TreeSets::default()
    }

    pub(crate) fn shadow(&self, rules: usize, id: Id<Entry>) -> Id<Entry> {
        self.shadows[rules].get(&id).copied().unwrap_or(id)
    }
}

#[derive(Debug, Default)]
pub(crate) struct Cases {
    pub(crate) slots: usize,
    pub(crate) width: usize,
    pub(crate) binds_kinds: bool,
}

/// A walk over one tree's nodes in `post` or pre order, running its cases at each.
#[derive(Debug)]
pub(crate) struct Walk {
    pub(crate) cases: Cases,
    pub(crate) post: bool,
    pub(crate) templates: Vec<(Template, Option<Arc<Match>>)>,
}

#[derive(Debug)]
pub(crate) struct Def {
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
    Seq,
    /// Fetches content through the source: the parse inputs', or the whole sets' members'.
    Read {
        sets: bool,
    },
    Parse,
    Barrier,
    Scan(Box<Scan>),
    Rules {
        rules: usize,
        mounted: bool,
    },
    Walk(Box<Walk>),
    Op(Op),
    Def(Box<Def>),
    Native,
    Module,
    Resource(Resource, Vec<IndexRule>),
}

/// A limit over plan nodes: while one of them runs, the executor charges this meter.
#[derive(Debug)]
pub(crate) struct Region {
    pub(crate) nodes: Vec<At>,
    pub(crate) label: &'static str,
    /// Millisecond limits of each tree's run and of the whole node.
    pub(crate) tree: Option<u64>,
    pub(crate) scope: Option<u64>,
    /// The failure reason a failed input records when this region's own meter ran out.
    pub(crate) reason: Option<String>,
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
    pub(crate) fn kind(&self) -> &'static str {
        match self.body {
            Body::Seq => "seq",
            Body::Read { .. } => "read",
            Body::Parse => "parse",
            Body::Barrier => "barrier",
            Body::Scan(_) => "scan",
            Body::Rules { .. } => "rules",
            Body::Walk(_) => "walk",
            Body::Op(_) => "op",
            Body::Def(_) => "def",
            Body::Native => "native",
            Body::Module => "module",
            Body::Resource(..) => "resource",
        }
    }
}

/// The compiled program: the node graph, and the tables its nodes read at run time.
#[derive(Default)]
pub struct Plan {
    pub(crate) nodes: Vec<Node>,
    pub(crate) edges: Vec<(At, Link, At)>,
    seen: FxHashSet<(At, Link, At)>,
    pub(crate) root: At,
    pub(crate) callee: FxHashMap<Id<Entry>, At>,
    pub(crate) resources: FxHashMap<Resource, At>,
    pub(crate) regions: Vec<Region>,
    derived: FxHashMap<At, Vec<At>>,
    calls: Vec<(At, Vec<Id<Entry>>)>,
    /// Def nodes by def index.
    pub(crate) defs: Vec<At>,
    pub(crate) registry: Registry,
    pub(crate) declared: Declared,
    pub(crate) data: Vec<Vec<crate::tree::value::Vals>>,
    pub(crate) enclosing: Vec<u16>,
    pub(crate) roles: Vec<Roles>,
    pub(crate) index_count: usize,
    pub(crate) rows: Vec<RowShape>,
    pub(crate) hooks: Vec<Vec<Id<Entry>>>,
    pub(crate) mount: u16,
    pub(crate) failures: Reasons,
    pub(crate) guards: Vec<Vec<Match>>,
    pub(crate) guard_set: Option<Id<TreeSet>>,
    /// Natives then defs, by entry id.
    pub(crate) functions: Box<[Box<str>]>,
    pub(crate) whole_rules: usize,
    /// The whole rules' settings, which the frontend's load reads.
    pub(crate) setting: BTreeMap<String, DataSpec>,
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

    pub(crate) fn scan(&self, at: At) -> &Scan {
        match &self.node(at).body {
            Body::Scan(scan) => scan,
            body => unreachable!("{at} is {body:?}, not a scan"),
        }
    }

    pub(crate) fn walk(&self, at: At) -> &Walk {
        match &self.node(at).body {
            Body::Walk(walk) => walk,
            body => unreachable!("{at} is {body:?}, not a walk"),
        }
    }

    pub(crate) fn region(&self, at: At) -> Option<&Region> {
        self.regions.iter().find(|r| r.nodes.contains(&at))
    }

    pub(crate) fn resource(&self, r: Resource) -> At {
        self.resources[&r]
    }

    pub(crate) fn derived_from(&self, at: At) -> &[At] {
        self.derived.get(&at).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn index_rules(&self, ix: u32) -> &[IndexRule] {
        let at = self.resource(Resource::Index { set: None, ix });
        match &self.node(at).body {
            Body::Resource(_, rules) => rules,
            _ => &[],
        }
    }

    /// The walks a tree with these rules runs in a scan, mounted or its own.
    pub(crate) fn rules(&self, scan: At, rules: usize, mounted: bool) -> &[At] {
        let found = self.node(scan).children.iter().find(|&&c| {
            matches!(self.node(c).body, Body::Rules { rules: r, mounted: m } if r == rules && m == mounted)
        });
        found.map_or(&[], |&c| &self.node(c).children)
    }

    /// Each def's callees, by def index.
    pub(crate) fn def_calls(&self) -> Vec<Vec<Id<Entry>>> {
        let by: FxHashMap<At, &Vec<Id<Entry>>> = self.calls.iter().map(|(o, c)| (*o, c)).collect();
        (self.defs.iter())
            .map(|d| by.get(d).map_or_else(Vec::new, |c| c.to_vec()))
            .collect()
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
