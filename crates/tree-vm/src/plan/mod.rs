pub(crate) mod dump;
pub(crate) mod lower;

use rustc_hash::FxHashMap;

use crate::base::id::Id;
use crate::program::host::Entry;

pub type At = u32;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Seq {
    Pipeline,
    Group(usize),
    Phase(usize),
    Rules(usize),
    Mounted(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Again {
    Repeat,
    UntilStable,
    EdgesChanged(usize),
    Unsettled,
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
        case: u16,
        miss: At,
    },
    Guard {
        case: u16,
        miss: At,
    },
    Fire {
        case: u16,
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
    Scan { phase: usize, pass: usize },
    Op(Op),
    Def(usize),
    Native(Id<Entry>),
    Module(u8),
    Resource(Resource),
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
            Body::Scan { .. } => Kind::Scan,
            Body::Op(_) => Kind::Op,
            Body::Def(_) => Kind::Def,
            Body::Native(_) => Kind::Native,
            Body::Module(_) => Kind::Module,
            Body::Resource(_) => Kind::Resource,
        }
    }
}

#[derive(Debug, Default)]
pub struct Plan {
    pub(crate) nodes: Vec<Node>,
    pub(crate) edges: Vec<(At, Link, At)>,
    pub(crate) root: At,
    pub(crate) callee: FxHashMap<Id<Entry>, At>,
    pub(crate) resources: FxHashMap<Resource, At>,
    derived: FxHashMap<At, Vec<At>>,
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

    pub(crate) fn name(&self, at: At) -> &str {
        &self.node(at).name
    }

    pub(crate) fn resource(&self, r: Resource) -> At {
        self.resources[&r]
    }

    pub(crate) fn derived_from(&self, at: At) -> &[At] {
        self.derived.get(&at).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn seq(&self, at: At) -> Seq {
        match self.node(at).body {
            Body::Seq(seq) => seq,
            ref body => unreachable!("{at} is {body:?}, not a seq"),
        }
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
            self.nodes[parent as usize].children.push(at);
        }
        at
    }

    pub(crate) fn link(&mut self, from: At, link: Link, to: At) {
        if self.edges.contains(&(from, link, to)) {
            return;
        }
        self.edges.push((from, link, to));
        if link == Link::Derives {
            self.derived.entry(to).or_default().push(from);
        }
    }
}
